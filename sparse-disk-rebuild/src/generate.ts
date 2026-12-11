/**
 * 本地归档生成器：流式生成 SAX1 文件，全程不持有完整明文/密文。
 *
 * 用法：
 *   generate.js --out FILE --disk-size N [--seg offset:length:kind[:fill]]...
 *               [--head-file PATH] [--bad flip|truncate] [--gzip-level 1]
 *
 *   kind=pattern  明文为 format.ts 中可逐块验证的确定性模式
 *   kind=fill     明文为 --fill 指定的单个字节重复
 *   --head-file   HEAD 载荷直接取该文件的原始字节（用于超大/畸形清单）
 *   --manifest list|string --head-out PATH [--manifest-bytes N]
 *                 [--malformed-tail]
 *                 只生成确定性清单后退出，不写归档；--malformed-tail 只把
 *                 末尾的 '}' 换成 ']'，构造“括号不配对”版本
 *   --bad flip     在 gzip 流末尾翻转若干字节 -> gzip CRC/ISIZE 校验失败
 *   --bad truncate 丢掉归档末尾 256 字节      -> 压缩内容提前结束
 */

import { createReadStream, createWriteStream } from 'node:fs';
import { open, mkdir, rm } from 'node:fs/promises';
import { Readable } from 'node:stream';
import { createGzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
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

/** 生成清单的形状。 */
export type ManifestShape = 'list' | 'string';

/**
 * 把序号 record 编码进 buf[at, at+128)，返回下一条序号。
 * 记录定长 128 字节，尾部用空格补齐（JSON 空白）；id 为 7 位补零十进制
 * 数字（不能用前导零，那不是合法 JSON 数字），name 与 id 同步。
 */
function encodeRecord(buf: Buffer, at: number, record: number): number {
  const id = String(record);
  const name = String(record).padStart(7, '0');
  const text =
    `,{"id":${id},"name":"disk-${name}","state":"collected","bytes":4096,` +
    `"tags":["a","b","c"],"ok":true}`;
  const len = buf.write(text, at, 'utf8');
  buf.fill(0x20, at + len, at + 128);
  return record + 1;
}

/**
 * 写出 256 MiB 级的确定性清单。内存占用固定为若干 256 KiB chunk：
 *  - list   大量小对象组成的采集清单（体现数组/键顺序与 JSON 语法压力）
 *  - string 单个超大字符串（用于秒级完成的轻量轮次）
 *
 * targetBytes 只是载荷大小的下限；文件会按完整记录对齐结束。
 */
export async function writeManifest(
  outPath: string,
  shape: ManifestShape,
  targetBytes: number,
  diskSize: number,
  opts: { malformedTail?: boolean } = {},
): Promise<number> {
  await mkdir(dirname(outPath), { recursive: true });
  const out = createWriteStream(outPath);
  const CHUNK = 256 * 1024;

  // 有意包含：重复键（dup 出现两次）、超出 2^53 的整数（bigId）、
  // 固定键顺序的前缀数组——这些正是“原样回执”必须逐字节保留的形态。
  const head = Buffer.from(
    `{"schema":"sax1-manifest/v1","diskSize":${diskSize},"collector":"ops-export",` +
      `"bigId":9007199254740993,"dup":1,"alpha":[1,2,3],"dup":2,"items":[`,
    'utf8',
  );
  const tailGood = Buffer.from(
    `],"omega":{"note":"tail","list":[{"k":1},{"k":2}]}}`,
    'utf8',
  );
  // 仅清单末尾的括号不配对：把最外层对象的 '}' 改写成 ']'。
  const tailBad = Buffer.from(
    `],"omega":{"note":"tail","list":[{"k":1},{"k":2}]}]`,
    'utf8',
  );
  const tail = opts.malformedTail ? tailBad : tailGood;

  let written = 0;
  const write = async (buf: Buffer): Promise<void> => {
    written += buf.length;
    if (!out.write(buf)) {
      await new Promise<void>((resolve) => out.once('drain', resolve));
    }
  };

  await write(head);

  if (shape === 'string') {
    await write(Buffer.from('"', 'utf8'));
    const unit = Buffer.from('abcdefghijklmnopqrstuvwxyz0123456789', 'ascii');
    const fill = Buffer.alloc(CHUNK);
    for (let i = 0; i < fill.length; i++) {
      fill[i] = unit[i % unit.length]!;
    }
    while (written < targetBytes) {
      await write(fill);
    }
    await write(Buffer.from('"', 'utf8'));
  } else {
    // 采集清单：每个数组元素是一台磁盘的采集记录，键顺序固定、id 递增。
    // 每条记录补齐为定长，整块拼接后仍是合法的 JSON。
    const RECORD = 128;
    const per = Math.floor(CHUNK / RECORD);
    const fill = Buffer.alloc(per * RECORD);
    // 数组以占位元素开头，后续每条记录都以逗号开头，整体保持合法。
    await write(Buffer.from('{"id":0,"name":"disk-0000000","state":"seed"}', 'utf8'));
    let record = 1;
    while (written < targetBytes) {
      for (let i = 0; i < per; i++) {
        record = encodeRecord(fill, i * RECORD, record);
      }
      await write(fill);
    }
  }

  await write(tail);
  await new Promise<void>((resolve, reject) => {
    out.end(resolve);
    out.on('error', reject);
  });
  return written;
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  let out = '';
  let diskSize = 0;
  let bad: 'flip' | 'truncate' | null = null;
  let gzipLevel = 1;
  let headFile: string | null = null;
  let headOut: string | null = null;
  let manifestShape: ManifestShape | null = null;
  let manifestTarget = 256 * 1024 * 1024;
  let malformedTail = false;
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
    } else if (key === '--head-file') {
      headFile = next();
    } else if (key === '--manifest') {
      const v = next();
      if (v !== 'list' && v !== 'string') {
        throw new Error('--manifest 仅支持 list 或 string');
      }
      manifestShape = v;
    } else if (key === '--manifest-bytes') {
      manifestTarget = parseSize(next());
    } else if (key === '--head-out') {
      headOut = next();
    } else if (key === '--malformed-tail') {
      malformedTail = true;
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
  if (manifestShape !== null) {
    if (!headOut) {
      throw new Error('--manifest 需要配合 --head-out');
    }
    if (diskSize <= 0) {
      throw new Error('--manifest 需要有效的 --disk-size');
    }
    const bytes = await writeManifest(headOut, manifestShape, manifestTarget, diskSize, {
      malformedTail,
    });
    console.log(
      JSON.stringify({ event: 'manifest-generated', out: headOut, shape: manifestShape, bytes, malformedTail }),
    );
    return;
  }

  if (!out || diskSize <= 0 || (specs.length === 0 && !headFile)) {
    throw new Error('必须提供 --out、--disk-size 与至少一个 --seg（或 --head-file）');
  }

  const workDir = dirname(out);
  const archive = createWriteStream(out);

  if (headFile) {
    const handle = await open(headFile, 'r');
    const stat = await handle.stat();
    await writeAll(archive, buildHeader(FRAME_HEAD, 0, 0, stat.size));
    await new Promise<void>((resolve, reject) => {
      const rs = handle.createReadStream({ highWaterMark: 256 * 1024 });
      rs.on('error', reject);
      rs.on('end', () => {
        void handle.close();
        resolve();
      });
      rs.pipe(archive, { end: false });
    });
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
    await writeAll(archive, buildHeader(FRAME_HEAD, 0, 0, headPayload.length));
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

// 仅在作为脚本直接运行时执行 CLI；被 replay-manifest 等模块 import 时不触发。
if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
