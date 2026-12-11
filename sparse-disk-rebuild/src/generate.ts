/**
 * 本地归档生成器：流式生成 SAX1 文件，全程不持有完整明文/密文。
 *
 * 用法：
 *   generate.js --out FILE --disk-size N [--seg offset:length:kind[:fill]]...
 *               [--group groupId:trusted[:from[:to]]]... [--group-id N]
 *               [--bad-manifest N] [--trunc-seg I]
 *               [--bad flip|truncate] [--gzip-level 1]
 *
 *   kind=pattern  明文为 format.ts 中可逐块验证的确定性模式
 *   kind=fill     明文为 --fill 指定的单个字节重复
 *
 * 成组交付（GRP1）：
 *   --group 1:1:0:2      把第 [from,to) 个 --seg 编入 1 号组（目录可信）
 *   --group 2:0          2 号组，目录损坏（trusted=0），整组应被服务端跳过
 *   不带 --group 的 --seg 仍按 SAX1 旧格式逐帧输出（无 GRP1 帧）
 *   --bad-manifest N     翻转 N 号组 GRP1 目录载荷字节（保持载荷长度，
 *                        帧边界不受影响），模拟目录损坏
 *   --trunc-seg I        截断第 I 个片段 gzip 流的中间部分（帧头声明的
 *                        载荷长度不变、以 0 填充），帧边界保持、后续组
 *                        仍可解析，用于验证“只坏自身声明范围”
 *
 * 旧式整体损坏（无组归档）：
 *   --bad flip     在末尾 gzip 流翻转若干字节 -> gzip CRC/ISIZE 校验失败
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
  FRAME_GRP,
  FRAME_HEAD,
  FRAME_SEGM,
  assertAligned,
  buildHeader,
  fillPatternBlock,
} from './format.js';

interface SegSpec {
  index: number;
  offset: number;
  length: number;
  kind: 'pattern' | 'fill';
  fill: number;
  groupId: number; // 0 = 无组（SAX1 旧路径）
}

interface GroupSpec {
  groupId: number;
  trusted: boolean;
  from: number;
  to: number;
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

function parseSeg(text: string, index: number): SegSpec {
  const parts = text.split(':');
  const [offsetText, lengthText, kind = 'pattern', fillText] = parts;
  if (!offsetText || !lengthText || (kind !== 'pattern' && kind !== 'fill')) {
    throw new Error(`非法 --seg 规格: ${text}`);
  }
  const offset = parseSize(offsetText);
  const length = parseSize(lengthText);
  assertAligned(offset, length);
  const fill = kind === 'fill' ? Number(fillText ?? '0xab') & 0xff : 0;
  return { index, offset, length, kind, fill, groupId: 0 };
}

function parseGroup(text: string, segCount: number): GroupSpec {
  const parts = text.split(':');
  const groupId = Number(parts[0]);
  const trusted = parts[1] !== '0';
  const from = parts[2] === undefined || parts[2] === '' ? 0 : Number(parts[2]);
  const to = parts[3] === undefined || parts[3] === '' ? segCount : Number(parts[3]);
  if (
    !Number.isSafeInteger(groupId) ||
    groupId <= 0 ||
    !Number.isSafeInteger(from) ||
    !Number.isSafeInteger(to) ||
    from < 0 ||
    to <= from ||
    to > segCount
  ) {
    throw new Error(`非法 --group 规格: ${text}`);
  }
  return { groupId, trusted, from, to };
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

async function compressSegment(spec: SegSpec, gzipPath: string, level: number): Promise<void> {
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
  let defaultGroupId = 0;
  const badManifestGroups = new Set<number>();
  const truncatedSegs = new Set<number>();
  const segSpecs: SegSpec[] = [];
  const groupArgs: string[] = [];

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
      segSpecs.push(parseSeg(next(), segSpecs.length));
    } else if (key === '--group') {
      groupArgs.push(next());
    } else if (key === '--group-id') {
      defaultGroupId = Number(next());
    } else if (key === '--bad-manifest') {
      badManifestGroups.add(Number(next()));
    } else if (key === '--trunc-seg') {
      truncatedSegs.add(Number(next()));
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
  if (!out || diskSize <= 0 || segSpecs.length === 0) {
    throw new Error('必须提供 --out、--disk-size 与至少一个 --seg');
  }

  // 所有 --seg 收齐后再解析分组，允许 --group 出现在任意位置
  const groups: GroupSpec[] = groupArgs.map((arg) => parseGroup(arg, segSpecs.length));
  for (const g of groups) {
    for (let k = g.from; k < g.to; k++) {
      if (segSpecs[k]!.groupId !== 0) {
        throw new Error(`片段 ${k} 被重复编入多个组`);
      }
      segSpecs[k]!.groupId = g.groupId;
    }
  }
  if (defaultGroupId > 0) {
    for (const spec of segSpecs) {
      if (spec.groupId === 0) {
        spec.groupId = defaultGroupId;
      }
    }
  }

  const workDir = dirname(out);
  const archive = createWriteStream(out);
  const headPayload = Buffer.from(
    JSON.stringify({
      format: 'SAX1',
      diskSize,
      blockSize: BLOCK_SIZE,
      createdAt: new Date().toISOString(),
      segments: segSpecs.map((s) => ({
        offset: s.offset,
        expandedLength: s.length,
        kind: s.kind,
        groupId: s.groupId,
      })),
    }),
    'utf8',
  );
  await writeAll(archive, buildHeader(FRAME_HEAD, 0, 0, headPayload.length));
  await writeAll(archive, headPayload);

  // 按输出顺序遍历：无组片段直接输出；同组片段先输出一次 GRP1 帧
  let lastGroupId = 0;
  for (const spec of segSpecs) {
    if (spec.groupId !== 0 && spec.groupId !== lastGroupId) {
      const group = groups.find((g) => g.groupId === spec.groupId);
      const members = segSpecs.filter((s) => s.groupId === spec.groupId);
      const manifest = Buffer.from(
        JSON.stringify({
          groupId: spec.groupId,
          trusted: group?.trusted ?? true,
          segments: members.map((m) => ({
            offset: m.offset,
            expandedLength: m.length,
          })),
        }),
        'utf8',
      );
      if (badManifestGroups.has(spec.groupId)) {
        // 翻转目录载荷首字节：JSON 必然失效，但帧头声明的载荷长度不变，
        // 服务端仍能凭帧头准确定位后续 SEGM 帧边界 -> 整组跳过
        manifest[0] = manifest[0]! ^ 0xff;
      }
      await writeAll(
        archive,
        buildHeader(FRAME_GRP, spec.groupId, 0, manifest.length),
      );
      await writeAll(archive, manifest);
      lastGroupId = spec.groupId;
    }
    if (spec.groupId === 0) {
      lastGroupId = 0;
    }

    const gzipPath = join(workDir, `.${process.pid}-seg-${spec.index}.gz`);
    await compressSegment(spec, gzipPath, gzipLevel);
    const handle = await open(gzipPath, 'r');
    const stat = await handle.stat();

    if (truncatedSegs.has(spec.index)) {
      // 帧头仍声明完整 payloadLength：只把 gzip 流截短并以 0 填充，
      // 帧边界不变，gzip CRC/ISIZE 必然失败 -> 只坏该片段声明范围
      const keep = Math.max(0, stat.size - 256);
      await writeAll(archive, buildHeader(FRAME_SEGM, spec.offset, spec.length, stat.size));
      await new Promise<void>((resolve, reject) => {
        const rs = createReadStream(gzipPath, { end: keep - 1, highWaterMark: 256 * 1024 });
        rs.on('error', reject);
        rs.on('end', resolve);
        rs.pipe(archive, { end: false });
      });
      const padding = Buffer.alloc(stat.size - keep);
      await writeAll(archive, padding);
      await handle.close();
    } else {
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
    }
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
    const fstat = await handle.stat();
    const flipAt = fstat.size - 64 - 17; // 跳过 EOFA 帧头，落在 gzip 尾部
    const buf = Buffer.alloc(8);
    await handle.read(buf, 0, 8, flipAt);
    for (let i = 0; i < buf.length; i++) {
      buf[i] = buf[i]! ^ 0xff;
    }
    await handle.write(buf, 0, 8, flipAt);
    await handle.close();
  } else if (bad === 'truncate') {
    const handle = await open(out, 'r+');
    const fstat = await handle.stat();
    await handle.truncate(fstat.size - 256);
    await handle.close();
  }

  console.log(
    JSON.stringify({
      event: 'archive-generated',
      out,
      diskSize,
      segments: segSpecs,
      groups,
      badManifestGroups: [...badManifestGroups],
      truncatedSegs: [...truncatedSegs],
      bad,
    }),
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
