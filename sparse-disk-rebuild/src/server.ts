/**
 * HTTP 服务入口。
 *
 * 接口：
 *   GET  /health                         存活探测
 *   GET  /stats                          计数器与进程峰值 RSS（KiB）
 *   GET  /range?offset=&length=&metadata=0|1
 *                                        任意范围查询，二进制 RDR1 响应
 *   POST /archive                        流式上传一个 SAX1 归档
 *
 * RDR1 响应布局（小端序）：
 *   0..3   'RDR1'
 *   4..7   manifest 的字节长度（u32 LE）
 *   8..    UTF-8 JSON manifest：
 *            { diskSize, offset, length, dataIncluded, frames: [
 *              {type:'hole'|'corrupt'|'data', offset, length, segmentId?} ] }
 *   manifest 之后：dataIncluded=true 时，按 frames 中 data 帧的顺序依次
 *   拼接各帧的实际字节；hole / corrupt 帧不占字节。metadata=1 时
 *   dataIncluded=false，整个响应不含任何数据字节。
 */

import { createServer, ServerResponse } from 'node:http';
import { createReadStream } from 'node:fs';
import { mkdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { BLOCK_SIZE, ProtocolError } from './format.js';
import { SaxReader } from './sax-reader.js';
import { Storage, IngestSummary } from './storage.js';

interface CliArgs {
  port: number;
  dataDir: string;
  diskSize: number;
}

function parseSize(text: string): number {
  const m = /^(\d+)([kmg]?i?b?)?$/i.exec(text.trim());
  if (!m) {
    throw new Error(`无法解析大小: ${text}`);
  }
  const n = Number(m[1]);
  const unit = m[2]?.toLowerCase() ?? '';
  const mult = unit.startsWith('g')
    ? 1024 ** 3
    : unit.startsWith('m')
      ? 1024 ** 2
      : unit.startsWith('k')
        ? 1024
        : 1;
  return n * mult;
}

function parseArgs(argv: string[]): CliArgs {
  const args: CliArgs = {
    port: Number(process.env.PORT ?? 8080),
    dataDir: process.env.DATA_DIR ?? './data',
    diskSize: 512 * 1024 * 1024,
  };
  for (let i = 2; i < argv.length; i++) {
    const key = argv[i];
    const value = argv[i + 1];
    if (key === '--port') {
      args.port = Number(value);
      i++;
    } else if (key === '--data-dir') {
      args.dataDir = value!;
      i++;
    } else if (key === '--disk-size') {
      args.diskSize = parseSize(value!);
      i++;
    } else {
      throw new Error(`未知参数: ${key}`);
    }
  }
  if (!Number.isSafeInteger(args.port) || args.port < 0) {
    throw new Error('非法端口');
  }
  if (!Number.isSafeInteger(args.diskSize) || args.diskSize % BLOCK_SIZE !== 0) {
    throw new Error('磁盘容量必须是 4 KiB 的整数倍');
  }
  return args;
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const buf = Buffer.from(JSON.stringify(body));
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': buf.length,
  });
  res.end(buf);
}

function sendError(res: ServerResponse, err: unknown): void {
  if (res.headersSent || res.writableEnded) {
    res.destroy();
    return;
  }
  const status = err instanceof ProtocolError ? 400 : 500;
  sendJson(res, status, {
    error: err instanceof Error ? err.message : String(err),
  });
}

async function writeWithBackpressure(res: ServerResponse, buf: Buffer): Promise<void> {
  if (!res.write(buf)) {
    await new Promise<void>((resolve) => res.once('drain', () => resolve()));
  }
}

/**
 * 发送 RCP1 流式上传回执：
 *
 *   0..3  'RCP1'
 *   4..7  回执头 JSON 字节长度（u32 LE）
 *   8..   UTF-8 JSON 回执头（ok / outcomes / manifest 描述符）
 *   随后  原始 HEAD 清单的全部字节（从不可变清单文件定长流式切片）
 *
 * 清单字节不经过任何整段缓冲：224 MiB 清单也只以 128 KiB 小块穿过响应。
 */
async function sendRcp1Receipt(res: ServerResponse, summary: IngestSummary): Promise<void> {
  const artifact = summary.headArtifact;
  if (!artifact) {
    throw new Error('缺少 HEAD 清单产物，无法生成 RCP1 回执');
  }
  const header = Buffer.from(
    JSON.stringify({
      protocol: 'RCP1',
      ok: true,
      eofReceived: summary.eofReceived,
      outcomes: summary.outcomes,
      manifest: {
        length: artifact.length,
        sha256: artifact.sha256,
        contentType: 'application/json; charset=utf-8',
        ...(artifact.diskSize !== undefined ? { diskSize: artifact.diskSize } : {}),
      },
    }),
    'utf8',
  );
  const prefix = Buffer.alloc(8);
  prefix.write('RCP1', 0, 'ascii');
  prefix.writeUInt32LE(header.length, 4);

  res.writeHead(200, {
    'content-type': 'application/x-rcp1',
    'cache-control': 'no-store',
  });
  await writeWithBackpressure(res, prefix);
  await writeWithBackpressure(res, header);

  const stream = createReadStream(artifact.path, { highWaterMark: 128 * 1024 });
  for await (const chunk of stream) {
    await writeWithBackpressure(res, chunk as Buffer);
  }
  res.end();
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv);
  await rm(args.dataDir, { recursive: true, force: true });
  await mkdir(args.dataDir, { recursive: true });
  const storage = new Storage(args.dataDir, args.diskSize);

  const server = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://localhost');

    if (req.method === 'GET' && url.pathname === '/health') {
      sendJson(res, 200, { ok: true });
      return;
    }

    if (req.method === 'GET' && url.pathname === '/stats') {
      sendJson(res, 200, storage.stats());
      return;
    }

    if (req.method === 'GET' && url.pathname === '/range') {
      void (async () => {
        try {
          const offset = Number(url.searchParams.get('offset'));
          const length = Number(url.searchParams.get('length'));
          const metadataOnly = url.searchParams.get('metadata') === '1';
          if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)) {
            throw new ProtocolError('查询需要整数参数 offset 与 length');
          }
          const manifestFrames: Array<Record<string, number | string>> = [];
          const dataStreams: Array<AsyncIterable<Buffer>> = [];
          for await (const frame of storage.readRange(offset, length, !metadataOnly)) {
            const meta: Record<string, number | string> = {
              type: frame.type,
              offset: frame.offset,
              length: frame.length,
            };
            if (frame.type === 'data') {
              meta.segmentId = frame.segmentId;
              if (frame.chunks) {
                dataStreams.push(frame.chunks);
              }
            }
            manifestFrames.push(meta);
          }
          const manifest = Buffer.from(
            JSON.stringify({
              diskSize: storage.diskSize,
              offset,
              length,
              dataIncluded: !metadataOnly,
              frames: manifestFrames,
            }),
            'utf8',
          );
          const prefix = Buffer.alloc(8);
          prefix.write('RDR1', 0, 'ascii');
          prefix.writeUInt32LE(manifest.length, 4);
          res.writeHead(200, {
            'content-type': 'application/x-rdr1',
            'cache-control': 'no-store',
          });
          await writeWithBackpressure(res, prefix);
          await writeWithBackpressure(res, manifest);
          for (const stream of dataStreams) {
            for await (const chunk of stream) {
              await writeWithBackpressure(res, chunk);
            }
          }
          res.end();
        } catch (err) {
          sendError(res, err);
        }
      })();
      return;
    }

    if (req.method === 'POST' && url.pathname === '/archive') {
      void (async () => {
        try {
          const receiptMode =
            url.searchParams.get('receipt') === '1' ||
            url.searchParams.get('receipt') === 'rcp1' ||
            (req.headers.accept ?? '').includes('application/x-rcp1');
          const reader = new SaxReader(req);
          const summary = await storage.ingest(reader);
          if (receiptMode) {
            await sendRcp1Receipt(res, summary);
          } else {
            sendJson(res, 200, summary);
          }
        } catch (err) {
          sendError(res, err);
          // HEAD 在帧首校验失败时请求体可能尚有未读尾部；响应落盘后销毁
          // 该连接，避免悬挂的 keep-alive 套接字（验收客户端会取消上传流）。
          res.once('finish', () => {
            try {
              req.destroy();
            } catch {
              /* 忽略销毁竞态 */
            }
          });
        }
      })();
      return;
    }

    sendJson(res, 404, { error: `无此路由: ${req.method ?? '?'} ${url.pathname}` });
  });

  // 大文件慢上传，禁用默认的请求超时
  server.requestTimeout = 0;
  server.headersTimeout = 60_000;
  server.keepAliveTimeout = 60_000;

  await new Promise<void>((resolve) => server.listen(args.port, '127.0.0.1', resolve));
  const address = server.address();
  const realPort = typeof address === 'object' && address ? address.port : args.port;
  console.log(
    JSON.stringify({
      event: 'listening',
      port: realPort,
      dataDir: args.dataDir,
      diskSize: args.diskSize,
    }),
  );

  const shutdown = (): void => {
    console.log(JSON.stringify({ event: 'shutdown', stats: storage.stats() }));
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref();
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
