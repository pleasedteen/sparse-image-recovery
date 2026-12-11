/**
 * 本地归档生成器：流式生成 SAX1 文件，全程不持有完整明文/密文。
 *
 * 用法：
 *   generate.js --out FILE --disk-size N [--seg offset:length:kind[:fill]]...
 *               [--head-detail MiB] [--bad flip|truncate|head-last] [--gzip-level 1]
 *
 *   kind=pattern  明文为 format.ts 中可逐块验证的确定性模式
 *   kind=fill     明文为 --fill 指定的单个字节重复
 *   --head-detail MiB
 *                 HEAD 载荷写成恰好 MiB*1024*1024 字节的合法 JSON
 *                 “采集明细”（定宽记录数组 + 精确长度填充串），用于
 *                 224 MiB 超大清单对照
 *   --bad flip     在 gzip 流末尾翻转若干字节 -> gzip CRC/ISIZE 校验失败
 *   --bad truncate 丢掉归档末尾 256 字节      -> 压缩内容提前结束
 *   --bad head-last 翻转 HEAD 清单的最后一个字节 -> HEAD JSON 格式错误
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
  HEADER_SIZE,
  assertAligned,
  buildHeader,
  fillPatternBlock,
} from './format.js';

const MiB = 1024 * 1024;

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

/**
 * 产出恰好 totalBytes 字节的大型 HEAD JSON（确定性“采集明细”）。
 *
 * 布局：固定前缀（含 diskSize / segments）+ 定宽明细记录数组（每条等长，
 * 字段定宽）+ `"padding":"` + 精确余数长度的确定性填充串 + `"}`。
 * 记录按批拼接、填充按 1 MiB 切块产出，不缓存整份清单。
 */
async function* largeHeadChunks(
  totalBytes: number,
  diskSize: number,
  specs: SegSpec[],
): AsyncGenerator<Buffer> {
  const prefix = Buffer.from(
    '{"format":"SAX1","kind":"collection-details","diskSize":' +
      diskSize +
      ',"blockSize":' +
      BLOCK_SIZE +
      ',"segments":' +
      JSON.stringify(
        specs.map((s) => ({
          offset: s.offset,
          expandedLength: s.length,
          kind: s.kind,
        })),
      ) +
      ',"records":[',
    'utf8',
  );

  // 定宽字段用 JSON 字符串承载零填充（数字不允许前导零），保证每条记录等长。
  const recordText = (i: number): string =>
    '{"id":"' +
    String(i).padStart(10, '0') +
    '","op":"collect","offset":"' +
    String((i * BLOCK_SIZE) % diskSize).padStart(12, '0') +
    '","length":' +
    String(BLOCK_SIZE) +
    ',"tag":"0123456789abcdef0123456789abcdef"}';
  const recordLen = Buffer.byteLength(recordText(0), 'utf8');

  const tailOpen = Buffer.from('],"padding":"', 'utf8');
  const tailClose = Buffer.from('"}', 'utf8');
  const fixed = prefix.length + tailOpen.length + tailClose.length;

  // K 条记录占 K*L 字节加 K-1 个逗号；余数全部归入 padding 字符串。
  const recordCount = Math.max(
    0,
    Math.floor((totalBytes - fixed + 1) / (recordLen + 1)),
  );
  const recordsBytes = recordCount * recordLen + Math.max(0, recordCount - 1);
  const paddingLen = totalBytes - fixed - recordsBytes;
  if (paddingLen < 0) {
    throw new Error('head-detail 尺寸过小，无法容纳清单 JSON 结构');
  }

  yield prefix;

  const BATCH = 2048;
  for (let base = 0; base < recordCount; base += BATCH) {
    const n = Math.min(BATCH, recordCount - base);
    const parts: string[] = [];
    for (let j = 0; j < n; j++) {
      parts.push(recordText(base + j));
    }
    const batch = Buffer.from(parts.join(','), 'utf8');
    yield base === 0 ? batch : Buffer.concat([Buffer.from(','), batch]);
  }

  yield tailOpen;

  const fillPattern = Buffer.alloc(1 << 20);
  fillPattern.fill('0123456789ABCDEF', 'ascii');
  let remaining = paddingLen;
  while (remaining > 0) {
    const n = Math.min(fillPattern.length, remaining);
    yield Buffer.from(fillPattern.subarray(0, n));
    remaining -= n;
  }

  yield tailClose;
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
  let bad: 'flip' | 'truncate' | 'head-last' | null = null;
  let gzipLevel = 1;
  let headDetailMiB = 0;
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
    } else if (key === '--head-detail') {
      headDetailMiB = Number(next());
      if (!Number.isSafeInteger(headDetailMiB) || headDetailMiB <= 0) {
        throw new Error('--head-detail 需要正整数 MiB');
      }
    } else if (key === '--bad') {
      const v = next();
      if (v !== 'flip' && v !== 'truncate' && v !== 'head-last') {
        throw new Error('--bad 仅支持 flip / truncate / head-last');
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

  // 写 HEAD 帧：默认是小型 JSON；--head-detail 时写成精确 N 字节的大清单。
  let headPayloadLength: number;
  if (headDetailMiB > 0) {
    headPayloadLength = headDetailMiB * MiB;
    await writeAll(
      archive,
      buildHeader(FRAME_HEAD, 0, 0, headPayloadLength),
    );
    for await (const chunk of largeHeadChunks(headPayloadLength, diskSize, specs)) {
      await writeAll(archive, chunk);
    }
  } else {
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
    headPayloadLength = headPayload.length;
    await writeAll(archive, buildHeader(FRAME_HEAD, 0, 0, headPayloadLength));
    await writeAll(archive, headPayload);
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
  } else if (bad === 'head-last') {
    // 只翻转 HEAD 清单的最后一个字节（HEAD 帧头之后、载荷末尾），
    // 其余字节与合法归档完全一致 -> 服务端必须返回 HEAD JSON 格式错误。
    const handle = await open(out, 'r+');
    const patchAt = HEADER_SIZE + headPayloadLength - 1;
    const buf = Buffer.alloc(1);
    await handle.read(buf, 0, 1, patchAt);
    buf[0] = buf[0]! ^ 0xff;
    await handle.write(buf, 0, 1, patchAt);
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
