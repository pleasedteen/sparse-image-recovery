/**
 * 本地归档生成器：流式生成 SAX1 文件，全程不持有完整明文/密文。
 *
 * 用法：
 *   generate.js --out FILE --disk-size N [--seg offset:length:kind[:fill]]...
 *               [--bad flip|truncate] [--gzip-level 1]
 *
 *   kind=pattern  明文为 format.ts 中可逐块验证的确定性模式
 *   kind=fill     明文为 --fill 指定的单个字节重复
 *   --head-size N 把 HEAD 元数据填充到恰好 N 字节（UTF-8 JSON，含多字节字符样例）
 *   --bad flip     在 gzip 流末尾翻转若干字节 -> gzip CRC/ISIZE 校验失败
 *   --bad truncate 丢掉归档末尾 256 字节      -> 压缩内容提前结束
 *   --bad meta-tail 仅破坏 HEAD 元数据末尾若干字节（其余帧原样保留）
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

interface HeadSpec {
  totalBytes: number;
  prefix: Buffer;
  suffix: Buffer;
}

/**
 * 构造恰好 totalBytes 字节的 UTF-8 JSON 对象（HEAD 元数据载荷）的生成参数。
 *
 * 载荷 = prefix + 若干 “填充片段” + suffix；填充片段含 ASCII 与多字节
 * UTF-8 字符，确保服务端的增量 UTF-8/JSON 校验真正跨块工作。生成端按块
 * 写入，绝不持有整份元数据；接收端同样流式校验，元数据大小不影响 RSS。
 */
function buildHeadSpec(
  totalBytes: number,
  fields: { format: string; diskSize: number; blockSize: number; segments: unknown[] },
  nowIso: string,
): HeadSpec {
  const prefix = Buffer.from(
    JSON.stringify({ ...fields, createdAt: nowIso }).slice(0, -1) + ',"padding":"',
    'utf8',
  );
  const suffix = Buffer.from('"}', 'utf8');
  const fillBytes = totalBytes - prefix.length - suffix.length;
  if (fillBytes < 0) {
    throw new Error(`--head-size 过小，至少需要 ${prefix.length + suffix.length} 字节`);
  }
  return { totalBytes, prefix, suffix };
}

/** 逐块写入 HEAD 载荷，内存占用固定为 1 MiB 填充块。 */
async function writeHeadPayload(
  archive: ReturnType<typeof createWriteStream>,
  spec: HeadSpec,
): Promise<void> {
  const unit = Buffer.from(
    'SAX1-元数据-填充-abcdefghijklmnopqrstuvwxyz-0123456789-片段;',
    'utf8',
  );
  const tile = Buffer.alloc(1024 * 1024);
  for (let i = 0; i < tile.length; i += unit.length) {
    unit.copy(tile, i, 0, Math.min(unit.length, tile.length - i));
  }
  await writeAll(archive, spec.prefix);
  let remaining = spec.totalBytes - spec.prefix.length - spec.suffix.length;
  while (remaining >= tile.length) {
    await writeAll(archive, tile);
    remaining -= tile.length;
  }
  if (remaining > 0) {
    await writeAll(archive, Buffer.alloc(remaining, 0x61));
  }
  await writeAll(archive, spec.suffix);
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  let out = '';
  let diskSize = 0;
  let bad: 'flip' | 'truncate' | 'meta-tail' | null = null;
  let gzipLevel = 1;
  let headSize = 0;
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
      if (v !== 'flip' && v !== 'truncate' && v !== 'meta-tail') {
        throw new Error('--bad 仅支持 flip、truncate 或 meta-tail');
      }
      bad = v;
    } else if (key === '--head-size') {
      headSize = parseSize(next());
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
  const fields = {
    format: 'SAX1',
    diskSize,
    blockSize: BLOCK_SIZE,
    segments: specs.map((s) => ({
      offset: s.offset,
      expandedLength: s.length,
      kind: s.kind,
    })),
  };
  const headSpec =
    headSize > 0
      ? buildHeadSpec(headSize, fields, new Date().toISOString())
      : {
          totalBytes: 0,
          prefix: Buffer.from(
            JSON.stringify({ ...fields, createdAt: new Date().toISOString() }),
            'utf8',
          ),
          suffix: Buffer.alloc(0),
        };
  if (headSize === 0) {
    headSpec.totalBytes = headSpec.prefix.length;
  }
  await writeAll(archive, buildHeader(FRAME_HEAD, 0, 0, headSpec.totalBytes));
  if (headSize === 0) {
    await writeAll(archive, headSpec.prefix);
  } else {
    await writeHeadPayload(archive, headSpec);
  }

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
  } else if (bad === 'meta-tail') {
    // 仅破坏 HEAD 元数据“内容末尾”的若干字节，帧头与其余帧保持原样：
    // 把 HEAD 载荷最后 16 字节（suffix 的 `"}` 及其前一字符）写成非法字节。
    const handle = await open(out, 'r+');
    const hurtAt = 64 + headSpec.totalBytes - 16;
    const buf = Buffer.alloc(16, 0xff);
    await handle.write(buf, 0, buf.length, hurtAt);
    await handle.close();
  }

  console.log(
    JSON.stringify({
      event: 'archive-generated',
      out,
      diskSize,
      headBytes: headSpec.totalBytes,
      segments: specs,
      bad,
    }),
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
