/**
 * HTTP 服务入口。
 *
 * 接口：
 *   GET  /health                         存活探测
 *   GET  /stats                          计数器与进程峰值 RSS（KiB）
 *   GET  /range?offset=&length=&metadata=0|1
 *                                        任意范围查询，二进制 RDR1 响应
 *   GET  /metadata                       回读最近一次成功接收的 HEAD 元数据原字节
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
 * 发送归档回执。元数据可能高达数百 MiB，因此不是 `JSON.stringify` 整个
 * 摘要，而是把 `meta`、`outcomes`、`eofReceived` 以及 HEAD 原始 JSON 对象
 * （从 head.json 流式拷贝，逐字节保留，不再解析）拼成一个 JSON 文档：
 *
 *   {"meta":{...},"metadata":<HEAD 原字节>,"outcomes":[...],"eofReceived":true}
 *
 * 这样“成功回执中能读到完整元数据”无需在内存中构建巨型字符串/对象，
 * RSS 与元数据大小无关。
 */
async function sendIngestSummary(res: ServerResponse, summary: IngestSummary): Promise<void> {
  const { headPath, meta, outcomes, eofReceived } = summary;
  const headLen = meta.length;
  // 回执形状固定为：
  //   {"meta":{...},"metadata":<HEAD 原字节>,"outcomes":[...],"eofReceived":true}
  // 其中 metadata 原样嵌入，其余段都很小，可安全 JSON.stringify。
  const prefix = Buffer.from(
    `{"meta":${JSON.stringify(meta)},"metadata":`,
    'utf8',
  );
  const suffix = Buffer.from(
    `,"outcomes":${JSON.stringify(outcomes)},"eofReceived":${JSON.stringify(eofReceived)}}`,
    'utf8',
  );
  const contentLength = prefix.length + (headPath ? headLen : 4) + suffix.length;
  res.writeHead(200, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': contentLength,
    'x-metadata-length': headLen,
    'x-metadata-sha256': meta.sha256,
    'cache-control': 'no-store',
  });
  await writeWithBackpressure(res, prefix);
  if (headPath) {
    const stream = createReadStream(headPath, { highWaterMark: 128 * 1024 });
    for await (const chunk of stream) {
      await writeWithBackpressure(res, chunk as Buffer);
    }
  } else {
    await writeWithBackpressure(res, Buffer.from('null', 'utf8'));
  }
  await writeWithBackpressure(res, suffix);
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

    if (req.method === 'GET' && url.pathname === '/metadata') {
      void (async () => {
        try {
          const meta = storage.headMetadata();
          if (meta === null) {
            throw new ProtocolError('尚未接收到合法的 HEAD 元数据');
          }
          res.writeHead(200, {
            'content-type': 'application/json; charset=utf-8',
            'content-length': meta.length,
            'x-metadata-sha256': meta.sha256,
            'cache-control': 'no-store',
          });
          const stream = createReadStream(meta.path, { highWaterMark: 128 * 1024 });
          for await (const chunk of stream) {
            if (!res.write(chunk)) {
              await new Promise<void>((resolve) => res.once('drain', () => resolve()));
            }
          }
          res.end();
        } catch (err) {
          sendError(res, err);
        }
      })();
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
          const reader = new SaxReader(req);
          const summary = await storage.ingest(reader);
          await sendIngestSummary(res, summary);
        } catch (err) {
          sendError(res, err);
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
