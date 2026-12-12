/**
 * 本地归档生成器：流式生成 SAX1 文件，全程不持有完整明文/密文。
 *
 * 用法：
 *   generate.js --out FILE --disk-size N [--seg offset:length:kind[:fill]]...
 *               [--bad flip|truncate] [--gzip-level 1]
 *               [--head-bytes SIZE] [--head-bad-last]
 *
 *   kind=pattern  明文为 format.ts 中可逐块验证的确定性模式
 *   kind=fill     明文为 --fill 指定的单个字节重复
 *   --bad flip     在 gzip 流末尾翻转若干字节 -> gzip CRC/ISIZE 校验失败
 *   --bad truncate 丢掉归档末尾 256 字节      -> 压缩内容提前结束
 *   --head-bytes N  构造恰好 N 字节的 HEAD JSON（含 224MiB 级 xBig 扩展串）
 *   --head-bad-last 把 HEAD 清单最后一个字节（根 '}'）替换为 'x'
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
  manifestBigByte,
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

interface HeadBuildResult {
  payload: Buffer;
  /** 大清单中 xBig 扩展串的字节数（普通小清单为 0） */
  bigLength: number;
  /** xBig 全部字节的 uint32 累加和，供验收器核对完整性 */
  bigSum: number;
}

/**
 * 构造 HEAD 帧的 UTF-8 JSON 清单。
 *
 * 默认生成紧凑的小型元数据（另带两个扩展字段）。传入 headBytes 时，
 * 构造恰好 headBytes 字节的大清单：扩展字段 extensions.xBig 是一段
 * 确定性 ASCII 模式串，长度通过“固定前缀 + 填充区 + 3 字节后缀
 * （闭合引号与两层对象）”精确补齐；`--head-bad-last` 会把清单最后
 * 一个字节（根对象的 '}'）替换成 'x'，使格式错误直到最后一个字符
 * 才被流式解析器发现。
 */
function buildHeadPayload(options: {
  diskSize: number;
  specs: SegSpec[];
  headBytes: number | null;
  badLast: boolean;
}): HeadBuildResult {
  const { diskSize, specs, headBytes, badLast } = options;
  const createdAt = new Date().toISOString();

  if (headBytes === null) {
    const meta = {
      format: 'SAX1',
      diskSize,
      blockSize: BLOCK_SIZE,
      createdAt,
      segments: specs.map((s) => ({
        offset: s.offset,
        expandedLength: s.length,
        kind: s.kind,
      })),
      extensions: {
        batchId: 'default-batch',
        note: 'standard manifest extension fields',
      },
    };
    const payload = Buffer.from(JSON.stringify(meta), 'utf8');
    if (badLast) {
      payload[payload.length - 1] = 0x78; // 'x' 替换根对象最后的 '}'
    }
    return { payload, bigLength: 0, bigSum: 0 };
  }

  const segmentJson = specs
    .map(
      (s) =>
        `{"offset":${s.offset},"expandedLength":${s.length},"kind":${JSON.stringify(s.kind)}}`,
    )
    .join(',');
  // 前缀结束于 xBig 的开引号；之后直接写入模式字节（均为安全 ASCII）。
  const prefix = Buffer.from(
    `{"format":"SAX1","diskSize":${diskSize},"blockSize":${BLOCK_SIZE},` +
      `"createdAt":${JSON.stringify(createdAt)},` +
      `"segments":[${segmentJson}],` +
      `"extensions":{"batchId":"batch-rymporlckoq","owner":"ops-platform",` +
      `"tags":["large-manifest","extension-fields","sax1","224m"],` +
      `"xMeta":{"schema":1,"headBytes":${headBytes},"regions":[{"name":"head","bytes":${headBytes}}],"enabled":true},` +
      `"xBig":"`,
    'utf8',
  );
  // 后缀 = 闭 xBig 引号 + 闭 extensions + 闭根对象
  const suffix = Buffer.from('"}}', 'utf8');
  const bigLength = headBytes - prefix.length - suffix.length;
  if (bigLength <= 0) {
    throw new Error(`--head-bytes=${headBytes} 过小，固定前缀已占 ${prefix.length} 字节`);
  }

  const payload = Buffer.alloc(headBytes);
  prefix.copy(payload, 0);
  let bigSum = 0;
  for (let i = 0; i < bigLength; i++) {
    const b = manifestBigByte(i);
    payload[prefix.length + i] = b;
    bigSum = (bigSum + b) >>> 0;
  }
  suffix.copy(payload, prefix.length + bigLength);
  if (badLast) {
    payload[payload.length - 1] = 0x78; // 最后一个字符：根 '}' -> 'x'
  }
  return { payload, bigLength, bigSum };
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
  let headBytes: number | null = null;
  let headBadLast = false;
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
    } else if (key === '--head-bytes') {
      headBytes = parseSize(next());
    } else if (key === '--head-bad-last') {
      headBadLast = true;
    } else {
      throw new Error(`未知参数: ${key}`);
    }
  }
  if (!out || diskSize <= 0 || specs.length === 0) {
    throw new Error('必须提供 --out、--disk-size 与至少一个 --seg');
  }
  if (headBytes !== null && headBytes < 64) {
    throw new Error('--head-bytes 至少为 64 字节');
  }

  const workDir = dirname(out);
  const archive = createWriteStream(out);
  const head = buildHeadPayload({ diskSize, specs, headBytes, badLast: headBadLast });
  await writeAll(archive, buildHeader(FRAME_HEAD, 0, 0, head.payload.length));
  await writeAll(archive, head.payload);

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
      headBytes: head.payload.length,
      headBigLength: head.bigLength,
      headBigSum: head.bigSum,
      headBadLast,
    }),
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
