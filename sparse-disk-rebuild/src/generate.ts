/**
 * 本地归档生成器：流式生成 SAX1 文件，全程不持有完整明文/密文。
 *
 * 用法：
 *   generate.js --out FILE --disk-size N [--seg offset:length:kind[:fill]]...
 *               [--bad flip|truncate] [--gzip-level 1]
 *
 *   kind=pattern  明文为 format.ts 中可逐块验证的确定性模式
 *   kind=fill     明文为 --fill 指定的单个字节重复
 *   --bad flip     在 gzip 流末尾翻转若干字节 -> gzip CRC/ISIZE 校验失败
 *   --bad truncate 丢掉归档末尾 256 字节      -> 压缩内容提前结束
 */

import { createReadStream, createWriteStream } from 'node:fs';
import { open, rm } from 'node:fs/promises';
import { Readable } from 'node:stream';
import { createGzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import { dirname, join } from 'node:path';
import {
  BLOCK_SIZE,
  FRAME_EOFA,
  FRAME_HEAD,
  FRAME_SEGM,
  assertAligned,
  buildHeader,
  fillPatternBlock,
} from './format.js';

interface SegSpec {
  offset: number;
  length: number;
  kind: 'pattern' | 'fill';
  fill: number;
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

function parseSeg(text: string): SegSpec {
  const parts = text.split(':');
  const [offsetText, lengthText, kind = 'pattern', fillText] = parts;
  if (!offsetText || !lengthText || (kind !== 'pattern' && kind !== 'fill')) {
    throw new Error(`非法 --seg 规格: ${text}`);
  }
  const offset = parseSize(offsetText);
  const length = parseSize(lengthText);
  assertAligned(offset, length);
  const fill = kind === 'fill' ? Number(fillText ?? '0xab') & 0xff : 0;
  return { offset, length, kind, fill };
}

/** 按块产出区段明文，内存占用固定为一个块。 */
function plaintextStream(spec: SegSpec): Readable {
  const blockCount = spec.length / BLOCK_SIZE;
  let block = 0;
  return new Readable({
    highWaterMark: 4,
    read() {
      while (block < blockCount) {
        const buf = Buffer.allocUnsafe(BLOCK_SIZE);
        if (spec.kind === 'pattern') {
          fillPatternBlock(buf, spec.offset / BLOCK_SIZE + block);
        } else {
          buf.fill(spec.fill);
        }
        block++;
        if (!this.push(buf)) {
          return;
        }
      }
      this.push(null);
    },
  });
}

async function compressSegment(
  spec: SegSpec,
  gzipPath: string,
  level: number,
): Promise<void> {
  const gzip = createGzip({ level });
  const out = createWriteStream(gzipPath);
  await pipeline(plaintextStream(spec), gzip, out);
}

async function writeAll(stream: ReturnType<typeof createWriteStream>, buf: Buffer): Promise<void> {
  if (!stream.write(buf)) {
    await new Promise<void>((resolve) => stream.once('drain', resolve));
  }
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  let out = '';
  let diskSize = 0;
  let bad: 'flip' | 'truncate' | null = null;
  let gzipLevel = 1;
  const specs: SegSpec[] = [];

  for (let i = 0; i < argv.length; i++) {
    const key = argv[i];
    const next = (): string => {
      const v = argv[++i];
      if (v === undefined) {
        throw new Error(`${key} 缺少参数`);
      }
      return v;
    };
    if (key === '--out') {
      out = next();
    } else if (key === '--disk-size') {
      diskSize = parseSize(next());
    } else if (key === '--seg') {
      specs.push(parseSeg(next()));
    } else if (key === '--bad') {
      const v = next();
      if (v !== 'flip' && v !== 'truncate') {
        throw new Error('--bad 仅支持 flip 或 truncate');
      }
      bad = v;
    } else if (key === '--gzip-level') {
      gzipLevel = Number(next());
    } else {
      throw new Error(`未知参数: ${key}`);
    }
  }
  if (!out || diskSize <= 0 || specs.length === 0) {
    throw new Error('必须提供 --out、--disk-size 与至少一个 --seg');
  }

  const workDir = dirname(out);
  const archive = createWriteStream(out);
  const headPayload = Buffer.from(
    JSON.stringify({
      format: 'SAX1',
      diskSize,
      blockSize: BLOCK_SIZE,
      createdAt: new Date().toISOString(),
      segments: specs.map((s) => ({
        offset: s.offset,
        expandedLength: s.length,
        kind: s.kind,
      })),
    }),
    'utf8',
  );
  await writeAll(archive, buildHeader(FRAME_HEAD, 0, 0, headPayload.length));
  await writeAll(archive, headPayload);

  for (let i = 0; i < specs.length; i++) {
    const spec = specs[i]!;
    const gzipPath = join(workDir, `.${process.pid}-seg-${i}.gz`);
    await compressSegment(spec, gzipPath, gzipLevel);

    const handle = await open(gzipPath, 'r');
    const stat = await handle.stat();
    await writeAll(
      archive,
      buildHeader(FRAME_SEGM, spec.offset, spec.length, stat.size),
    );
    // 直接把 gzip 文件拼进归档，不经过大缓冲
    await new Promise<void>((resolve, reject) => {
      const rs = createReadStream(gzipPath, { highWaterMark: 256 * 1024 });
      rs.on('error', reject);
      rs.on('end', () => {
        void handle.close();
        resolve();
      });
      rs.pipe(archive, { end: false });
    });
    await rm(gzipPath, { force: true });
  }

  await writeAll(archive, buildHeader(FRAME_EOFA, 0, 0, 0));
  await new Promise<void>((resolve, reject) => {
    archive.end(resolve);
    archive.on('error', reject);
  });

  if (bad === 'flip') {
    // 翻转 gzip 尾流中的 8 个字节：必然破坏 CRC32 或 ISIZE 校验
    const handle = await open(out, 'r+');
    const stat = await handle.stat();
    const flipAt = stat.size - 64 - 17; // 跳过 EOFA 帧头，落在 gzip 尾部
    const buf = Buffer.alloc(8);
    await handle.read(buf, 0, 8, flipAt);
    for (let i = 0; i < buf.length; i++) {
      buf[i] = buf[i]! ^ 0xff;
    }
    await handle.write(buf, 0, 8, flipAt);
    await handle.close();
  } else if (bad === 'truncate') {
    const handle = await open(out, 'r+');
    const stat = await handle.stat();
    await handle.truncate(stat.size - 256);
    await handle.close();
  }

  console.log(
    JSON.stringify({
      event: 'archive-generated',
      out,
      diskSize,
      segments: specs,
      bad,
    }),
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
