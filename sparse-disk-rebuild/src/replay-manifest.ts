/**
 * 清单对照重放：一条命令验证“带 256 MiB 采集清单的 SAX1 归档”场景。
 *
 * 两轮对照共用**同一个**服务进程（B 轮特意验证失败归档不破坏后续导入）：
 *
 *   A. 合法大清单 + 有效区段
 *      - 清单 256 MiB（大量小对象，id 递增，体现列表顺序），另附一个
 *        超出 2^53 的整数与重复键，专门检验“原样保留”而非 parse/stringify。
 *      - 清单逐块送达期间，旧镜像仍可查询（发布前单帧 hole）。
 *      - 清单与区段都合法：上传回执 200，回执中的 head 必须与上传的原始
 *        清单逐字节一致，因此全部 JSON 字段、重复键、数值与列表顺序都完整
 *        保留；再在独立子进程里用 JSON.parse 复核回执结构。
 *      - 发布后按字节回读区段。
 *
 *   B. 仅清单末尾括号不配对
 *      - 除最后一字节把 '}' 换成 ']' 外，清单与 A 完全一致，随附同样有效
 *        的区段。
 *      - 上传必须返回 400 格式错误；此后整盘元数据指纹与抽样数据字节必须
 *        与上传前完全一致（A 发布的数据仍在、统计不变），即随附区段没有
 *        改动镜像。
 *      - 同一进程再导入一份完全合法的归档（含新清单），必须成功，
 *        证明失败的归档没有破坏后续导入。
 *
 * 全程只有一个 Node.js 服务进程，峰值 RSS 取自它 shutdown 时打印的
 * process.resourceUsage().maxRSS，阈值 192 MiB。
 */

import { spawn, ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { open, mkdir, rm, stat, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createWriteStream } from 'node:fs';
import { Readable } from 'node:stream';
import { createGzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import {
  BLOCK_SIZE,
  FRAME_EOFA,
  FRAME_HEAD,
  FRAME_SEGM,
  buildHeader,
} from './format.js';
import { writeManifest } from './generate.js';

const MiB = 1024 * 1024;
const DISK_SIZE = 512 * MiB;
const SEG_OFFSET = 128 * MiB;
const SEG_LENGTH = 64 * MiB;
const MANIFEST_BYTES = 256 * MiB;
const RSS_LIMIT_KIB = 192 * 1024;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

class Failures extends Error {}

const phaseStart = Date.now();
let lastPhase = phaseStart;
function phase(label: string): void {
  const now = Date.now();
  console.log(`  · ${label}: ${((now - lastPhase) / 1000).toFixed(1)}s`);
  lastPhase = now;
}

function nodeBin(): string {
  return process.execPath;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** 给任意 Promise 加超时，防止慢查询把对照重放拖死。 */
function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
  return Promise.race([
    p,
    new Promise<T>((_, reject) =>
      setTimeout(() => reject(new Failures(`${label} 超时（${ms}ms）`)), ms).unref(),
    ),
  ]);
}

/** 把一个区段明文流式压缩成独立的 gzip 文件（纯 gzip 载荷，非 SAX1）。 */
async function compressSegment(
  gzPath: string,
  seg: { offset: number; length: number; fill: number },
): Promise<number> {
  const blockCount = seg.length / BLOCK_SIZE;
  let block = 0;
  const plain = new Readable({
    highWaterMark: 4,
    read() {
      while (block < blockCount) {
        const buf = Buffer.allocUnsafe(BLOCK_SIZE);
        buf.fill(seg.fill);
        block++;
        if (!this.push(buf)) {
          return;
        }
      }
      this.push(null);
    },
  });
  const gzip = createGzip({ level: 1 });
  const out = createWriteStream(gzPath);
  await pipeline(plain, gzip, out);
  return (await stat(gzPath)).size;
}

/** 复制清单文件，并把最后 1 字节的 '}' 换成 ']'，得到“仅末尾括号不配对”的版本。 */
async function makeMalformedTail(srcPath: string, dstPath: string): Promise<void> {
  const src = await open(srcPath, 'r');
  const size = (await src.stat()).size;
  const last = Buffer.alloc(1);
  await src.read(last, 0, 1, size - 1);
  await src.close();
  if (last[0] !== 0x7d /* } */) {
    throw new Failures('合法清单最后 1 字节不是 }，无法构造括号不配对版本');
  }
  const dst = await open(dstPath, 'w');
  try {
    const stream = (await open(srcPath, 'r')).createReadStream({ highWaterMark: 1024 * 1024 });
    for await (const chunk of stream) {
      await dst.write(chunk as Buffer);
    }
    await dst.write(Buffer.from(']'), 0, 1, size - 1);
  } finally {
    await dst.close();
  }
}

/** 归档部件：HEAD 帧头 + 清单文件 + 可选 SEGM（帧头 + 已压缩载荷）+ EOFA。 */
interface ArchiveParts {
  parts: Part[];
}

async function buildArchiveParts(
  workDir: string,
  tag: string,
  manifestPath: string,
  seg: { offset: number; length: number; fill: number } | null,
): Promise<ArchiveParts> {
  const manifestSize = await fileSize(manifestPath);
  const headHeaderPath = join(workDir, `${tag}-head.bin`);
  await writeFile(headHeaderPath, buildHeader(FRAME_HEAD, 0, 0, manifestSize));
  const parts: Part[] = [
    { path: headHeaderPath, start: 0, length: 64 },
    { path: manifestPath, start: 0, length: manifestSize },
  ];

  if (seg !== null) {
    const gzPath = join(workDir, `${tag}.gz`);
    const gzSize = await compressSegment(gzPath, seg);
    const segHeaderPath = join(workDir, `${tag}-seg.bin`);
    await writeFile(segHeaderPath, buildHeader(FRAME_SEGM, seg.offset, seg.length, gzSize));
    parts.push({ path: segHeaderPath, start: 0, length: 64 });
    parts.push({ path: gzPath, start: 0, length: gzSize });
  }

  const eofaPath = join(workDir, `${tag}-eofa.bin`);
  await writeFile(eofaPath, buildHeader(FRAME_EOFA, 0, 0, 0));
  parts.push({ path: eofaPath, start: 0, length: 64 });
  return { parts };
}

async function fileSize(path: string): Promise<number> {
  return (await stat(path)).size;
}

async function hashFile(path: string): Promise<string> {
  const fh = await open(path, 'r');
  try {
    const h = createHash('sha256');
    const stream = fh.createReadStream({ highWaterMark: 1024 * 1024 });
    for await (const chunk of stream) {
      h.update(chunk as Buffer);
    }
    return h.digest('hex');
  } finally {
    await fh.close();
  }
}

/** 直接扫描清单文件尾部，得到最后一条采集记录的 id（仅读末尾 1 MiB）。 */
async function lastRecordInFile(path: string): Promise<number> {
  const fh = await open(path, 'r');
  try {
    const size = (await fh.stat()).size;
    const take = Math.min(size, 1024 * 1024);
    const buf = Buffer.alloc(take);
    await fh.read(buf, 0, take, size - take);
    const id = lastRecordId(buf);
    if (id === null) {
      throw new Failures('清单尾部没有找到采集记录');
    }
    return id;
  } finally {
    await fh.close();
  }
}

/** 在独立子进程里用完整 JSON 解析器读一遍清单，确认它是合法对象。 */
async function parsesAsObject(path: string): Promise<{ ok: boolean; detail: string }> {
  const script =
    "const fs=require('fs');" +
    "const o=JSON.parse(fs.readFileSync(process.argv[1],'utf8'));" +
    "if(o===null||Array.isArray(o)||typeof o!=='object')process.exit(3);" +
    "process.stdout.write(JSON.stringify({items:Array.isArray(o.items)?o.items.length:-1,diskSize:o.diskSize}));";
  return new Promise((resolve) => {
    const child = spawn(nodeBin(), ['-e', script, path], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    let err = '';
    child.stdout.on('data', (d) => (out += d.toString()));
    child.stderr.on('data', (d) => (err += d.toString()));
    child.on('error', (e) => resolve({ ok: false, detail: e.message }));
    child.on('exit', (code) => {
      if (code !== 0) {
        resolve({ ok: false, detail: `JSON.parse 失败 code=${code}: ${err.slice(0, 200)}` });
        return;
      }
      try {
        const info = JSON.parse(out) as { items: number; diskSize: number };
        if (info.diskSize !== DISK_SIZE || info.items < 1) {
          resolve({ ok: false, detail: `对象字段异常: ${out}` });
          return;
        }
        resolve({ ok: true, detail: `items=${info.items}` });
      } catch (e) {
        resolve({ ok: false, detail: `输出不是 JSON: ${out.slice(0, 120)}` });
      }
    });
  });
}

interface QueryFrame {
  type: 'hole' | 'corrupt' | 'data';
  offset: number;
  length: number;
  segmentId?: number;
}

interface QueryResult {
  frames: QueryFrame[];
  payloads: Buffer[];
}

function parseRdr1(buf: Buffer): QueryResult {
  if (buf.subarray(0, 4).toString('ascii') !== 'RDR1') {
    throw new Error('响应不是 RDR1 格式');
  }
  const manifestLen = buf.readUInt32LE(4);
  const manifest = JSON.parse(buf.subarray(8, 8 + manifestLen).toString('utf8')) as {
    frames: QueryFrame[];
    dataIncluded?: boolean;
  };
  const payloads: Buffer[] = [];
  let cursor = 8 + manifestLen;
  if (manifest.dataIncluded !== false) {
    for (const frame of manifest.frames) {
      if (frame.type === 'data') {
        payloads.push(buf.subarray(cursor, cursor + frame.length));
        cursor += frame.length;
      }
    }
  }
  if (cursor !== buf.length) {
    throw new Error('RDR1 响应字节数与清单不一致');
  }
  return { frames: manifest.frames, payloads };
}

async function query(
  baseUrl: string,
  offset: number,
  length: number,
  metadataOnly = false,
): Promise<QueryResult> {
  const suffix = metadataOnly ? '&metadata=1' : '';
  const label = `查询 [${offset}, +${length})${metadataOnly ? ' metadata' : ''}`;
  const res = await withTimeout(
    fetch(`${baseUrl}/range?offset=${offset}&length=${length}${suffix}`, { agent: false } as RequestInit),
    20_000,
    label,
  );
  if (!res.ok) {
    throw new Error(`查询失败 HTTP ${res.status}: ${await res.text()}`);
  }
  const buf = await withTimeout(res.arrayBuffer(), 20_000, `${label} 读取响应`);
  return parseRdr1(Buffer.from(buf));
}

async function getStats(baseUrl: string): Promise<{
  publishedSegments: number;
  corruptSegments: number;
  queries: number;
  bytesServed: number;
  peakRssKiB: number;
}> {
  return (await (await fetch(`${baseUrl}/stats`, { agent: false } as RequestInit)).json()) as never;
}

interface ReceiptInspection {
  status: number;
  /** 成功回执里 head 值之后的尾巴（"headByteLength":n 与最终的 }） */
  tailText: string | null;
  /** 原始清单内容的 sha256 */
  headHash: string | null;
  headBytes: number;
  headByteLength: number | null;
  /** 失败响应的完整 JSON 文本 */
  errorText: string | null;
  /** 头部若干关键字的出现次数（检验 parse/stringify 会丢失的信息） */
  markerCounts: Record<string, number>;
  /** head 末尾 1 KiB 原始字节（用于抽查最后几条记录的 id 顺序） */
  headTail: Buffer;
}

/**
 * 这些形态是 JSON.parse -> JSON.stringify 会改写或丢掉的：
 * 重复键只保留最后一个、超出 2^53 的整数失真、空白与键顺序被重排。
 */
const RECEIPT_MARKERS = ['"dup":1', '"dup":2', '"bigId":9007199254740993'];

/** 从 head 末尾原始字节里取出最后一条采集记录的 id。 */
function lastRecordId(headTail: Buffer): number | null {
  const text = headTail.toString('utf8');
  const matches = [...text.matchAll(/,{"id":(\d+),"name":"disk-/g)];
  const last = matches[matches.length - 1];
  return last ? Number(last[1]) : null;
}

/**
 * 采集镜像指纹：对整盘每个 4 KiB 块了解其状态（hole/corrupt/所属区段 id），
 * 再对若干区域抽样实际字节。用来证明“随附区段没有改变镜像”。
 * 全部查询都带超时，且总数据量很小（几百 KiB），不影响总用时。
 */
async function fingerprint(baseUrl: string): Promise<{
  manifestHash: string;
  dataHash: string;
  bytesServedDelta: number;
}> {
  const metaHash = createHash('sha256');
  const regionSize = 4 * MiB;
  for (let off = 0; off < DISK_SIZE; off += regionSize) {
    const meta = await query(baseUrl, off, regionSize, true);
    metaHash.update(JSON.stringify(meta.frames));
  }

  const sampleRegions: Array<readonly [number, number]> = [
    [SEG_OFFSET - 4 * BLOCK_SIZE, 4 * BLOCK_SIZE],
    [SEG_OFFSET, 16 * BLOCK_SIZE],
    [SEG_OFFSET + SEG_LENGTH - 4 * BLOCK_SIZE, 4 * BLOCK_SIZE],
    [SEG_OFFSET + SEG_LENGTH, 4 * BLOCK_SIZE],
  ];
  const dataHasher = createHash('sha256');
  let served = 0;
  for (const [offset, length] of sampleRegions) {
    const data = await query(baseUrl, offset, length, false);
    for (const payload of data.payloads) {
      dataHasher.update(payload);
      served += payload.length;
    }
  }
  return {
    manifestHash: metaHash.digest('hex'),
    dataHash: dataHasher.digest('hex'),
    bytesServedDelta: served,
  };
}

/**
 * 流式读取回执：服务端在 "head": 之前给出 "headByteLength":N，
 * 因此无需解析清单内容，直接按 N 取原始字节即可逐字节核对。
 */
async function inspectReceipt(
  res: Response,
  capturePath?: string,
): Promise<ReceiptInspection> {
  if (!res.ok) {
    return {
      status: res.status,
      tailText: null,
      headHash: null,
      headBytes: 0,
      headByteLength: null,
      errorText: await res.text(),
      markerCounts: {},
      headTail: Buffer.alloc(0),
    };
  }

  const reader = res.body!.getReader();
  const MARKER = Buffer.from('"head":');
  const capture = capturePath ? await open(capturePath, 'w') : null;
  const hasher = createHash('sha256');
  const headTail: Buffer[] = [];
  const headPrefix: Buffer[] = [];
  const tailChunks: Buffer[] = [];
  let prefix = Buffer.alloc(0);
  let headByteLength = -1;
  let headBytes = 0;
  let pending: Buffer | null = null; // 已从流里取出、尚未归属的字节
  let done = false;
  let phase: 'seek' | 'head' | 'tail' = 'seek';

  /** 从流中取下一块；结束时返回 null 并置 done。 */
  const pull = async (): Promise<Buffer | null> => {
    if (pending !== null) {
      const p = pending;
      pending = null;
      return p;
    }
    if (done) {
      return null;
    }
    const r = await reader.read();
    if (r.done) {
      done = true;
      return null;
    }
    return Buffer.from(r.value);
  };

  // 1) 找到 "head": 标记，并解析出它前面的 headByteLength。
  for (;;) {
    const chunk = await pull();
    if (chunk === null) {
      throw new Failures('回执不完整：缺少 head 字段');
    }
    prefix = Buffer.concat([prefix, chunk]);
    const idx = prefix.indexOf(MARKER);
    if (idx >= 0) {
      const prefixText = prefix.subarray(0, idx).toString('utf8');
      const m = /"headByteLength":(\d+)/.exec(prefixText);
      if (!m) {
        throw new Failures('回执缺少 headByteLength');
      }
      headByteLength = Number(m[1]);
      pending = prefix.subarray(idx + MARKER.length);
      prefix = Buffer.alloc(0);
      phase = 'head';
      break;
    }
    if (prefix.length > 64 * 1024) {
      throw new Failures('回执中找不到 head 字段');
    }
  }

  // 2) 精确读取 headByteLength 字节的原始清单。
  while (headBytes < headByteLength) {
    const chunk = await pull();
    if (chunk === null) {
      throw new Failures(`回执在清单中途结束（${headBytes}/${headByteLength}）`);
    }
    const need = headByteLength - headBytes;
    const slice = chunk.length <= need ? chunk : chunk.subarray(0, need);
    hasher.update(slice);
    headBytes += slice.length;
    if (capture !== null) {
      await capture.write(slice, 0, slice.length);
    }
    headTail.push(slice);
    if (headTail.length > 8) {
      headTail.shift();
    }
    if (headBytes - slice.length < 4096) {
      headPrefix.push(slice);
    }
    if (chunk.length > need) {
      pending = chunk.subarray(need);
    }
  }
  phase = 'tail';

  // 3) 其余字节是回执尾巴。
  if (pending !== null && pending.length > 0) {
    tailChunks.push(pending);
    pending = null;
  }
  for (;;) {
    const chunk = await pull();
    if (chunk === null) {
      break;
    }
    tailChunks.push(chunk);
  }
  void phase;
  if (capture !== null) {
    await capture.close();
  }

  const lastChunk = Buffer.concat(headTail);
  const tailSlice = lastChunk.subarray(Math.max(0, lastChunk.length - 4096)) as Buffer;
  const prefixSlice = Buffer.concat(headPrefix) as Buffer;
  return {
    status: res.status,
    tailText: Buffer.concat(tailChunks).toString('utf8'),
    headHash: hasher.digest('hex'),
    headBytes,
    headByteLength,
    errorText: null,
    markerCounts: countMarkers(Buffer.concat([prefixSlice, tailSlice]) as Buffer),
    headTail: tailSlice,
  };
}

/** 统计现代 JSON 解析会丢失的形态（重复键/大整数）在原始文本里的出现次数。 */
function countMarkers(buf: Buffer): Record<string, number> {
  const text = buf.toString('utf8');
  const counts: Record<string, number> = {};
  for (const m of RECEIPT_MARKERS) {
    counts[m] = text.split(m).length - 1;
  }
  return counts;
}

async function startServer(
  dataDir: string,
): Promise<{ child: ChildProcess; baseUrl: string; peakRss: () => number | null }> {
  return new Promise((resolve, reject) => {
    const oldSpaceMb = Number(process.env.SERVER_OLD_SPACE_MB ?? 96);
    const child = spawn(
      nodeBin(),
      [
        `--max-old-space-size=${oldSpaceMb}`,
        join(process.cwd(), 'dist', 'server.js'),
        '--port',
        '0',
        '--data-dir',
        dataDir,
        '--disk-size',
        String(DISK_SIZE),
      ],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stdout = '';
    let peak: number | null = null;
    const timer = setTimeout(() => reject(new Error('服务启动超时')), 15_000);
    child.stdout!.on('data', (d) => {
      stdout += d.toString();
      for (const line of stdout.split('\n')) {
        if (!line.trim()) {
          continue;
        }
        try {
          const evt = JSON.parse(line);
          if (evt.event === 'listening') {
            clearTimeout(timer);
            resolve({
              child,
              baseUrl: `http://127.0.0.1:${evt.port}`,
              peakRss: () => peak,
            });
          }
          if (evt.event === 'shutdown' && evt.stats) {
            peak = evt.stats.peakRssKiB as number;
          }
        } catch {
          /* 非 JSON 行忽略 */
        }
      }
    });
    child.stderr!.on('data', (d) => process.stderr.write(`[server] ${d}`));
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on('exit', (code) => {
      if (code !== 0) {
        clearTimeout(timer);
        reject(new Error(`服务异常退出 code=${code}`));
      }
    });
  });
}

async function stopServer(handle: { child: ChildProcess }): Promise<void> {
  handle.child.kill('SIGTERM');
  await new Promise((resolve) => handle.child.on('exit', resolve));
}

/** 归档的一个片段来源：文件路径 + 起始偏移 + 长度。 */
interface Part {
  path: string;
  start: number;
  length: number;
}

/** 顺序读取若干片段，作为一个上传请求体（每次调用都从头开始）。 */
function partsToWebStream(parts: Part[]): ReadableStream<Uint8Array> {
  let idx = 0;
  let fh: import('node:fs/promises').FileHandle | null = null;
  let partPos = 0;
  let partIdx = -1;
  const close = async (): Promise<void> => {
    if (fh !== null) {
      const h = fh;
      fh = null;
      await h.close();
    }
  };
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      while (idx < parts.length) {
        const part = parts[idx]!;
        if (fh === null || partIdx !== idx) {
          await close();
          fh = await open(part.path, 'r');
          partIdx = idx;
          partPos = part.start;
        }
        const remainingInPart = part.start + part.length - partPos;
        if (remainingInPart <= 0) {
          idx++;
          continue;
        }
        const size = Math.min(256 * 1024, remainingInPart);
        const buf = Buffer.allocUnsafe(size);
        const { bytesRead } = await fh.read(buf, 0, size, partPos);
        if (bytesRead <= 0) {
          await close();
          controller.error(new Error(`读取片段失败: ${part.path}`));
          return;
        }
        partPos += bytesRead;
        controller.enqueue(buf.subarray(0, bytesRead));
        return;
      }
      await close();
      controller.close();
    },
    async cancel() {
      await close();
    },
  });
}

/** 上传归档（由若干片段顺序构成），期间并发探测镜像可见性。 */
async function upload(
  baseUrl: string,
  parts: Part[],
  opts: {
    probe?: { offset: number; length: number; expectBefore: 'hole' | 'data' };
    captureHeadPath?: string;
  } = {},
): Promise<{
  receipt: Awaited<ReturnType<typeof inspectReceipt>>;
  queriesBefore: number;
  observedBefore: boolean;
  observedAfter: boolean;
}> {
  let uploadDone = false;
  const body = partsToWebStream(parts);

  let queriesBefore = 0;
  let observedBefore = false;
  let observedAfter = false;
  const probe = opts.probe;
  const probeLoop = probe
    ? (async () => {
        while (!uploadDone) {
          const q = await query(baseUrl, probe.offset, probe.length, true).catch(() => null);
          if (q === null) {
            return;
          }
          const single = q.frames.length === 1;
          if (single && q.frames[0]!.type === probe.expectBefore) {
            observedBefore = true;
            queriesBefore++;
          } else if (single) {
            // 观察到了发布后的状态：本轮镜像可见性对照结束
            observedAfter = true;
            return;
          }
          await sleep(15);
        }
      })()
    : Promise.resolve();

  const tStart = Date.now();
  const res = await fetch(`${baseUrl}/archive`, {
    method: 'POST',
    body,
    headers: { 'content-type': 'application/x-sax1' },
    duplex: 'half',
    agent: false,
  } as RequestInit);
  if (process.env.REPLAY_VERBOSE) {
    console.log(`    · 收到响应头 ${Date.now() - tStart}ms`);
  }
  const receipt = await inspectReceipt(res, opts.captureHeadPath);
  if (process.env.REPLAY_VERBOSE) {
    console.log(`    · 回执读完 ${Date.now() - tStart}ms`);
  }
  uploadDone = true;
  await probeLoop;
  return { receipt, queriesBefore, observedBefore, observedAfter };
}

function record(
  checks: CheckResult[],
  name: string,
  fn: () => void | Promise<void>,
): Promise<void> {
  return (async () => {
    try {
      await fn();
      checks.push({ name, ok: true, detail: '通过' });
    } catch (err) {
      checks.push({ name, ok: false, detail: err instanceof Error ? err.message : String(err) });
    }
  })();
}

async function main(): Promise<void> {
  const projectDir = process.cwd();
  const workDir = join(projectDir, 'replay-manifest-work');
  await rm(workDir, { recursive: true, force: true });
  await mkdir(workDir, { recursive: true });

  const t0 = Date.now();
  console.log('生成清单与测试归档（流式，256 MiB 清单不进内存）...');

  const goodHead = join(workDir, 'head-good.json');
  const badHead = join(workDir, 'head-bad-tail.json');
  const smallHead = join(workDir, 'head-small.json');

  await writeManifest(goodHead, 'list', MANIFEST_BYTES, DISK_SIZE);
  await writeManifest(smallHead, 'list', 64 * 1024, DISK_SIZE);
  // 坏清单只改最后一字节，其余 256 MiB 与合法清单完全一致。
  await makeMalformedTail(goodHead, badHead);
  const [goodHeadSize, badHeadSize, smallHeadSize] = await Promise.all([
    fileSize(goodHead),
    fileSize(badHead),
    fileSize(smallHead),
  ]);
  const goodHeadHash = await hashFile(goodHead);
  const goodLastRecordId = await lastRecordInFile(goodHead);
  phase('清单生成与哈希完毕');

  const seg = { offset: SEG_OFFSET, length: SEG_LENGTH, fill: 0xab };
  const goodArchive = await buildArchiveParts(workDir, 'good', goodHead, seg);
  const badArchive = await buildArchiveParts(workDir, 'bad', badHead, seg);
  const smallArchive = await buildArchiveParts(workDir, 'small', smallHead, {
    offset: SEG_OFFSET + SEG_LENGTH,
    length: 4 * BLOCK_SIZE,
    fill: 0xcd,
  });
  phase('归档部件准备完毕');
  const checks: CheckResult[] = [];
  const dataDir = join(workDir, 'data');
  const server = await startServer(dataDir);
  const baseUrl = server.baseUrl;

  try {
    // ---------- A. 合法大清单 ----------
    const before = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);
    await record(checks, 'A1 上传前声明范围为空洞', () => {
      if (before.frames.length !== 1 || before.frames[0]!.type !== 'hole') {
        throw new Failures(`实际帧: ${JSON.stringify(before.frames)}`);
      }
    });

    const receivedHead = join(workDir, 'head-received.json');
    const a = await upload(baseUrl, goodArchive.parts, {
      probe: { offset: SEG_OFFSET, length: SEG_LENGTH, expectBefore: 'hole' },
      captureHeadPath: receivedHead,
    });
    await record(checks, 'A2 上传回执 200 且无格式错误', () => {
      if (a.receipt.status !== 200) {
        throw new Failures(`状态码 ${a.receipt.status}: ${a.receipt.errorText ?? ''}`);
      }
    });
    await record(checks, 'A3 清单送达期间旧镜像仍可查询（至少 3 次发布前查询）', () => {
      if (a.queriesBefore < 3 || !a.observedBefore) {
        throw new Failures(`发布前完成查询 ${a.queriesBefore} 次`);
      }
    });
    await record(
      checks,
      `A4 回执 head 与上传清单逐字节一致（sha256 ${goodHeadHash.slice(0, 16)}…）`,
      () => {
        if (a.receipt.headHash !== goodHeadHash) {
          throw new Failures('回执 head 哈希与原始清单不一致');
        }
        if (a.receipt.headBytes !== goodHeadSize) {
          throw new Failures(`回执 head 长度 ${a.receipt.headBytes} ≠ ${goodHeadSize}`);
        }
        if (a.receipt.headByteLength !== goodHeadSize) {
          throw new Failures(`回执 headByteLength=${a.receipt.headByteLength} ≠ ${goodHeadSize}`);
        }
      },
    );

    const after = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);
    await record(checks, 'A5 区段原子发布为单帧 data', () => {
      if (after.frames.length !== 1 || after.frames[0]!.type !== 'data') {
        throw new Failures(`实际帧: ${JSON.stringify(after.frames)}`);
      }
    });
    const data = await query(baseUrl, SEG_OFFSET, 4 * BLOCK_SIZE);
    await record(checks, 'A6 区段字节回读正确（fill=0xAB）', () => {
      const payload = data.payloads[0]!;
      if (payload.length !== 4 * BLOCK_SIZE) {
        throw new Failures(`数据长度异常: ${payload.length}`);
      }
      for (let i = 0; i < payload.length; i += BLOCK_SIZE) {
        if (payload[i] !== 0xab) {
          throw new Failures(`偏移 ${SEG_OFFSET + i} 期望 0xab，实际 ${payload[i]}`);
        }
      }
    });

    await record(checks, 'A7 回执以合法 JSON 收尾且字段齐全', () => {
      if (a.receipt.tailText?.trim() !== '}') {
        throw new Failures(`回执尾部异常: ${JSON.stringify(a.receipt.tailText)}`);
      }
    });
    await record(checks, 'A8 回执保留重复键与超 2^53 大整数（parse/stringify 会丢失）', () => {
      const want: Record<string, number> = {
        '"dup":1': 1,
        '"dup":2': 1,
        '"bigId":9007199254740993': 1,
      };
      for (const [k, n] of Object.entries(want)) {
        if (a.receipt.markerCounts[k] !== n) {
          throw new Failures(`${k} 出现 ${a.receipt.markerCounts[k] ?? 0} 次，期望 ${n}`);
        }
      }
    });
    await record(checks, 'A9 回执保留列表顺序（末尾记录 id 恰为总条数）', () => {
      const last = lastRecordId(a.receipt.headTail);
      if (last === null) {
        throw new Failures('未能在回执 head 尾部找到最后一条记录');
      }
      const expected = goodLastRecordId;
      if (last !== expected) {
        throw new Failures(`最后一条记录 id=${last}，期望 ${expected}`);
      }
    });

    await record(checks, 'A10 回执中的清单是第三方 JSON 解析器可接受的对象', async () => {
      const ok = await parsesAsObject(receivedHead);
      if (!ok.ok) {
        throw new Failures(ok.detail);
      }
    });

    phase('A 轮上传与回执校验完毕');
    const statsBeforeBad = await getStats(baseUrl);

    // ---------- B. 末尾括号不配对 ----------
    const fpBefore = await fingerprint(baseUrl);
    phase('B 轮上传完毕');
    const b = await upload(baseUrl, badArchive.parts, {
      probe: { offset: SEG_OFFSET, length: SEG_LENGTH, expectBefore: 'data' },
    });
    await record(checks, 'B1 清单末尾括号不配对时上传返回 400 格式错误', () => {
      if (b.receipt.status !== 400) {
        throw new Failures(`期望 400，实际 ${b.receipt.status}`);
      }
      const text = b.receipt.errorText ?? '';
      if (!/格式错误|括号不配对|HEAD/.test(text)) {
        throw new Failures(`错误信息未指明格式错误: ${text}`);
      }
    });
    await record(checks, 'B2 清单送达期间旧镜像数据持续可查询', () => {
      if (b.queriesBefore < 1 || !b.observedBefore) {
        throw new Failures(`发布前完成查询 ${b.queriesBefore} 次`);
      }
    });
    await record(checks, 'B3 随附区段未改变镜像（指纹完全一致）', async () => {
      const after2 = await fingerprint(baseUrl);
      if (after2.manifestHash !== fpBefore.manifestHash) {
        throw new Failures('镜像清单（帧结构/区段 id）被改动');
      }
      if (after2.dataHash !== fpBefore.dataHash) {
        throw new Failures('镜像数据字节被改动');
      }
      if (after2.bytesServedDelta !== fpBefore.bytesServedDelta) {
        throw new Failures('字节计数出现异常增量');
      }
    });
    await record(checks, 'B4 失败归档未产生新发布/损坏区段', async () => {
      const s = await getStats(baseUrl);
      if (s.publishedSegments !== statsBeforeBad.publishedSegments) {
        throw new Failures(
          `publishedSegments ${statsBeforeBad.publishedSegments} -> ${s.publishedSegments}`,
        );
      }
      if (s.corruptSegments !== statsBeforeBad.corruptSegments) {
        throw new Failures(
          `corruptSegments ${statsBeforeBad.corruptSegments} -> ${s.corruptSegments}`,
        );
      }
    });

    // ---------- B 之后：下一份归档仍可正常导入（同一进程） ----------
    const c = await upload(baseUrl, smallArchive.parts);
    await record(checks, 'B5 同一进程随后导入下一份合法归档成功', async () => {
      if (c.receipt.status !== 200) {
        throw new Failures(`状态码 ${c.receipt.status}: ${c.receipt.errorText ?? ''}`);
      }
      const q = await query(baseUrl, SEG_OFFSET + SEG_LENGTH, 4 * BLOCK_SIZE);
      if (q.frames.length !== 1 || q.frames[0]!.type !== 'data') {
        throw new Failures(`新归档未发布: ${JSON.stringify(q.frames)}`);
      }
      if (q.payloads[0]![0] !== 0xcd) {
        throw new Failures('新归档字节不正确');
      }
    });


  } finally {
    await stopServer(server);
  }
  const peakKiB = server.peakRss();

  console.log(
    `\n服务进程峰值 RSS：${peakKiB === null ? '未知' : `${(peakKiB / 1024).toFixed(1)} MiB`}`,
  );
  if (peakKiB !== null) {
    checks.push({
      name: 'RSS 峰值 ≤ 192 MiB',
      ok: peakKiB <= RSS_LIMIT_KIB,
      detail: `${peakKiB} KiB`,
    });
  } else {
    checks.push({ name: 'RSS 峰值 ≤ 192 MiB', ok: false, detail: '未能读取 shutdown 统计' });
  }

  let allOk = true;
  console.log(`\n=== 清单对照重放 ===`);
  for (const c of checks) {
    console.log(`${c.ok ? '  ✔' : '  ✘'} ${c.name} —— ${c.detail}`);
    allOk &&= c.ok;
  }
  console.log(`\n用时：${((Date.now() - t0) / 1000).toFixed(1)}s`);
  if (!allOk) {
    process.exit(1);
  }
  console.log('清单对照全部通过。');
}

main().catch((err) => {
  console.error('清单对照重放失败：', err);
  process.exit(1);
});
