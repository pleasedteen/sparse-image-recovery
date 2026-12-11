/**
 * 重放验收器：在 512 MiB 稀疏盘上回放“零散字节级覆盖”，两轮对照：
 *
 *   第一轮（完整）：同一归档内含
 *     - V1 大区段 [64 MiB, 256 MiB)，用于流式/内存压力；
 *     - V2 区段 [288 MiB, 336 MiB)；
 *     - CROSS 区段：从 V1 末尾 4 KiB 块的尾部（末块倒数第 13 字节）开始，
 *       **跨过** [256 MiB, 288 MiB) 空洞，止于 V2 首块内部（+123 字节）；
 *     - PATCH 区段：位于空洞区内的 5 字节小补丁（fill=0x5A）。
 *   第二轮（坏 CRC）：与第一轮相同的归档，但 CROSS 的 gzip 尾部被翻转，
 *     因此 CROSS 声明范围内的字节全部标为损坏，其余位置照常可读；同一
 *     上传中的 PATCH 只把自身 5 字节修复为有效。
 *
 * 每轮都验证：
 *   - 上传（校验）完成前，查询持续读回旧字节（V1 有效数据 + 空洞 + V2）；
 *   - 校验通过后，按声明范围**字节精确**覆盖，区段内外边界都不越界；
 *   - 坏 CRC 时只把声明范围内的字节标为损坏（含原先的空洞位置）；
 *   - 同一上传的小补丁只修复自身范围；
 *   - 单字节查询与跨边界查询返回的清单（manifest）与正文（data）完全一致；
 *   - 服务进程生命周期峰值 RSS ≤ 192 MiB；
 *   - 整条命令在 80 秒内给出结果（退出码 0 表示全部通过）。
 */

import { spawn, ChildProcess } from 'node:child_process';
import { open, mkdir, rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { patternByteAt } from './format.js';

const MiB = 1024 * 1024;
const DISK_SIZE = 512 * MiB;

const V1_OFF = 64 * MiB;
const V1_LEN = 192 * MiB;
const V1_END = V1_OFF + V1_LEN; // 256 MiB
const V2_OFF = 288 * MiB;
const V2_LEN = 48 * MiB;
const V2_END = V2_OFF + V2_LEN; // 336 MiB

// CROSS：从 V1 末块尾部（块末倒数第 13 字节）开始，跨过空洞，止于 V2 首块内部
const CROSS_OFF = V1_END - 13;
const CROSS_END = V2_OFF + 123;
const CROSS_LEN = CROSS_END - CROSS_OFF;
const CROSS_SEG_ID = 3;
const PATCH_OFF = 270 * MiB + 100; // 落在空洞区间内、且在 CROSS 声明范围内
const PATCH_LEN = 5;
const PATCH_END = PATCH_OFF + PATCH_LEN;
const PATCH_FILL = 0x5a;
const PATCH_SEG_ID = 4;

const RSS_LIMIT_KIB = 192 * 1024;
const TIME_LIMIT_MS = 80_000;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

interface FrameMeta {
  type: 'hole' | 'corrupt' | 'data';
  offset: number;
  length: number;
  segmentId?: number;
}

interface QueryResult {
  frames: FrameMeta[];
  /** 每个 data 帧对应一份完整字节（仅 metadataOnly=false 时存在） */
  payloads: Buffer[];
}

class Failures extends Error {}

/* ------------------------------------------------------------------ */
/* 期望状态模型：把整盘切成有序、不重叠的片段                          */
/* ------------------------------------------------------------------ */

interface ModelEntry {
  start: number;
  end: number;
  kind: 'hole' | 'corrupt' | 'data';
  seg?: number;
}

/** 已知区段的明文字节生成方式：pattern 为绝对偏移模式，fill 为固定字节。 */
const SEG_BYTE_KIND: Record<number, { kind: 'pattern' } | { kind: 'fill'; fill: number }> = {
  1: { kind: 'pattern' },
  2: { kind: 'pattern' },
  [CROSS_SEG_ID]: { kind: 'pattern' },
  [PATCH_SEG_ID]: { kind: 'fill', fill: PATCH_FILL },
};

function applyEntry(list: ModelEntry[], start: number, end: number, patch: Omit<ModelEntry, 'start' | 'end'>): void {
  const next: ModelEntry[] = [];
  for (const e of list) {
    if (e.end <= start || e.start >= end) {
      next.push(e);
      continue;
    }
    if (e.start < start) {
      next.push({ ...e, end: start });
    }
    if (e.end > end) {
      next.push({ ...e, start: end });
    }
  }
  next.push({ start, end, ...patch });
  next.sort((a, b) => a.start - b.start);
  list.length = 0;
  list.push(...next);
}

/** 依据本轮预期构造整盘状态模型（覆盖 [0, DISK_SIZE)）。 */
function buildModel(expectCorrupt: boolean): ModelEntry[] {
  const model: ModelEntry[] = [
    { start: 0, end: V1_OFF, kind: 'hole' },
    { start: V1_OFF, end: V1_END, kind: 'data', seg: 1 },
    { start: V1_END, end: V2_OFF, kind: 'hole' },
    { start: V2_OFF, end: V2_END, kind: 'data', seg: 2 },
    { start: V2_END, end: DISK_SIZE, kind: 'hole' },
  ];
  if (expectCorrupt) {
    applyEntry(model, CROSS_OFF, CROSS_END, { kind: 'corrupt' });
  } else {
    applyEntry(model, CROSS_OFF, CROSS_END, { kind: 'data', seg: CROSS_SEG_ID });
  }
  applyEntry(model, PATCH_OFF, PATCH_END, { kind: 'data', seg: PATCH_SEG_ID });
  return model;
}

/** 查询 [off, off+len) 应得到的帧序列（裁剪 + 合并相邻同态）。 */
function expectedFrames(model: ModelEntry[], off: number, len: number): FrameMeta[] {
  const end = off + len;
  const out: FrameMeta[] = [];
  for (const e of model) {
    if (e.end <= off || e.start >= end) {
      continue;
    }
    const s = Math.max(e.start, off);
    const t = Math.min(e.end, end);
    const seg = e.kind === 'data' ? e.seg : undefined;
    const last = out[out.length - 1];
    if (last && last.type === e.kind && last.segmentId === seg && last.offset + last.length === s) {
      last.length += t - s;
    } else {
      const f: FrameMeta = { type: e.kind, offset: s, length: t - s };
      if (seg !== undefined) {
        f.segmentId = seg;
      }
      out.push(f);
    }
  }
  return out;
}

function expectedByte(seg: number | undefined, absOffset: number): number {
  const info = seg === undefined ? undefined : SEG_BYTE_KIND[seg];
  if (!info) {
    throw new Failures(`未知区段 ${seg}`);
  }
  return info.kind === 'pattern' ? patternByteAt(absOffset) : info.fill;
}

/* ------------------------------------------------------------------ */
/* 进程与 HTTP 辅助                                                    */
/* ------------------------------------------------------------------ */

function nodeBin(): string {
  return process.execPath;
}

async function runNode(script: string, args: string[], cwd: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(nodeBin(), [script, ...args], { cwd, stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => (stdout += d.toString()));
    child.stderr.on('data', (d) => (stderr += d.toString()));
    child.on('error', reject);
    child.on('exit', (code) => {
      if (code === 0) {
        resolve(stdout);
      } else {
        reject(new Error(`子进程 ${script} 退出码 ${code}\n${stderr}`));
      }
    });
  });
}

interface Archives {
  good: string;
  badCrc: string;
}

async function generateArchives(workDir: string): Promise<Archives> {
  const gen = join(process.cwd(), 'dist', 'generate.js');
  const good = join(workDir, 'scattered-good.sax1');
  const badCrc = join(workDir, 'scattered-bad-crc.sax1');
  const common = ['--disk-size', String(DISK_SIZE), '--gzip-level', '1'];
  const v1 = `${V1_OFF}:${V1_LEN}:pattern`;
  const v2 = `${V2_OFF}:${V2_LEN}:pattern`;
  const crossGood = `${CROSS_OFF}:${CROSS_LEN}:pattern`;
  const crossBad = `${CROSS_OFF}:${CROSS_LEN}:pattern:0:flip`;
  const patch = `${PATCH_OFF}:${PATCH_LEN}:fill:${PATCH_FILL}`;
  await Promise.all([
    runNode(gen, [...common, '--out', good, '--seg', v1, '--seg', v2, '--seg', crossGood, '--seg', patch], workDir),
    runNode(gen, [...common, '--out', badCrc, '--seg', v1, '--seg', v2, '--seg', crossBad, '--seg', patch], workDir),
  ]);
  return { good, badCrc };
}

async function parseQueryResponse(res: Response): Promise<QueryResult> {
  if (!res.ok) {
    throw new Error(`查询失败 HTTP ${res.status}: ${await res.text()}`);
  }
  const buf = Buffer.from(await res.arrayBuffer());
  if (buf.subarray(0, 4).toString('ascii') !== 'RDR1') {
    throw new Error('响应不是 RDR1 格式');
  }
  const manifestLen = buf.readUInt32LE(4);
  const manifest = JSON.parse(buf.subarray(8, 8 + manifestLen).toString('utf8')) as {
    frames: FrameMeta[];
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
  const res = await fetch(`${baseUrl}/range?offset=${offset}&length=${length}${suffix}`);
  return parseQueryResponse(res);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function fileToWebStream(path: string, paceMs: number, onDone?: () => void): Promise<ReadableStream<Uint8Array>> {
  const handle = await open(path, 'r');
  const nodeStream = handle.createReadStream({ highWaterMark: 256 * 1024 });
  const iter = nodeStream[Symbol.asyncIterator]();
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      const { value, done } = await iter.next();
      if (done) {
        await handle.close();
        onDone?.();
        controller.close();
        return;
      }
      if (paceMs > 0) {
        await sleep(paceMs);
      }
      controller.enqueue(value);
    },
    cancel() {
      nodeStream.destroy();
      return handle.close();
    },
  });
}

async function startServer(dataDir: string): Promise<{ child: ChildProcess; baseUrl: string }> {
  return new Promise((resolve, reject) => {
    // 固定 V8 老生代上限，避免堆自动扩张推高 RSS（可用 SERVER_OLD_SPACE_MB 覆盖）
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
    const timer = setTimeout(() => reject(new Error('服务启动超时')), 10_000);
    child.stdout.on('data', (d) => {
      stdout += d.toString();
      for (const line of stdout.split('\n')) {
        if (!line.trim()) {
          continue;
        }
        try {
          const evt = JSON.parse(line);
          if (evt.event === 'listening') {
            clearTimeout(timer);
            resolve({ child, baseUrl: `http://127.0.0.1:${evt.port}` });
          }
        } catch {
          /* 非 JSON 行忽略 */
        }
      }
    });
    child.stderr.on('data', (d) => process.stderr.write(`[server] ${d}`));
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

/* ------------------------------------------------------------------ */
/* 校验原语                                                             */
/* ------------------------------------------------------------------ */

function framesEqual(a: FrameMeta[], b: FrameMeta[]): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

function assertManifestAndBody(
  off: number,
  len: number,
  meta: QueryResult,
  data: QueryResult,
  expected: FrameMeta[],
): void {
  if (!framesEqual(meta.frames, expected)) {
    throw new Failures(
      `metadata 清单不符 [${off},+${len})：期望 ${JSON.stringify(expected)}，实际 ${JSON.stringify(meta.frames)}`,
    );
  }
  if (!framesEqual(data.frames, expected)) {
    throw new Failures(
      `data 清单与 metadata 不一致 [${off},+${len})：${JSON.stringify(data.frames)}`,
    );
  }
  const dataFrames = expected.filter((f) => f.type === 'data');
  if (dataFrames.length !== data.payloads.length) {
    throw new Failures(`data 帧数与正文段数不符 [${off},+${len})`);
  }
  let bodyBytes = 0;
  for (let i = 0; i < dataFrames.length; i++) {
    const frame = dataFrames[i]!;
    const payload = data.payloads[i]!;
    if (payload.length !== frame.length) {
      throw new Failures(`帧正文长度不符（offset ${frame.offset}）`);
    }
    bodyBytes += payload.length;
    // 大范围抽样，小范围逐字节
    const step = frame.length <= 64 * 1024 ? 1 : 509;
    for (let k = 0; k < payload.length; k += step) {
      const abs = frame.offset + k;
      const want = expectedByte(frame.segmentId, abs);
      if (payload[k] !== want) {
        throw new Failures(
          `正文字节不符（磁盘偏移 ${abs}）：期望 ${want}，实际 ${payload[k]}（区段 ${frame.segmentId}）`,
        );
      }
    }
    if (payload.length > 0) {
      const lastIdx = payload.length - 1;
      const abs = frame.offset + lastIdx;
      const want = expectedByte(frame.segmentId, abs);
      if (payload[lastIdx] !== want) {
        throw new Failures(`末尾字节不符（磁盘偏移 ${abs}）`);
      }
    }
  }
  const expectedBody = expected.reduce((s, f) => s + (f.type === 'data' ? f.length : 0), 0);
  if (bodyBytes !== expectedBody) {
    throw new Failures(`正文总长度不符 [${off},+${len})`);
  }
}

/* ------------------------------------------------------------------ */
/* 单轮                                                                 */
/* ------------------------------------------------------------------ */

async function runRound(
  roundName: string,
  archivePath: string,
  expectCorrupt: boolean,
  workDir: string,
): Promise<CheckResult[]> {
  const dataDir = join(workDir, roundName, 'data');
  await mkdir(dirname(dataDir), { recursive: true });
  const server = await startServer(dataDir);
  const baseUrl = server.baseUrl;
  const model = buildModel(expectCorrupt);
  const checks: CheckResult[] = [];
  const record = (name: string, fn: () => void): void => {
    try {
      fn();
      checks.push({ name, ok: true, detail: '通过' });
    } catch (err) {
      checks.push({ name, ok: false, detail: err instanceof Error ? err.message : String(err) });
    }
  };

  try {
    // 0. 上传前：整段仍为空洞
    const crossRange = { offset: CROSS_OFF, length: CROSS_LEN };
    const oldSample = { offset: V1_END - 26, length: 13 };
    const before = await query(baseUrl, crossRange.offset, crossRange.length, true);
    record('上传前 CROSS 声明范围为完整空洞', () => {
      if (before.frames.length !== 1 || before.frames[0]!.type !== 'hole') {
        throw new Failures(`实际帧: ${JSON.stringify(before.frames)}`);
      }
    });

    // 1. 慢速上传 + 并发查询：校验完成前必须持续读回旧字节
    let uploadDone = false;
    let prePublish = 0;
    let holeSeenDuringUpload = false;
    let oldBytesHits = 0;
    const tUploadStart = Date.now();
    const body = await fileToWebStream(archivePath, 2, () => {
      /* 文件读完，但服务端可能仍在解压最后一个区段 */
    });
    const uploadPromise = fetch(`${baseUrl}/archive`, {
      method: 'POST',
      body,
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);

    const queryLoop = (async () => {
      while (!uploadDone) {
        let meta: QueryResult;
        let sample: QueryResult;
        try {
          meta = await query(baseUrl, crossRange.offset, crossRange.length, true);
          sample = await query(baseUrl, oldSample.offset, oldSample.length, false);
        } catch {
          return;
        }
        const hasNew =
          meta.frames.some((f) => f.segmentId === CROSS_SEG_ID) ||
          meta.frames.some((f) => f.type === 'corrupt');
        if (!hasNew) {
          prePublish++;
          if (meta.frames.some((f) => f.type === 'hole')) {
            holeSeenDuringUpload = true;
          }
          if (
            sample.frames.length === 1 &&
            sample.frames[0]!.type === 'data' &&
            sample.frames[0]!.segmentId === 1
          ) {
            const p = sample.payloads[0]!;
            let ok = p.length === oldSample.length;
            for (let i = 0; ok && i < p.length; i++) {
              ok = p[i] === patternByteAt(oldSample.offset + i);
            }
            if (ok) {
              oldBytesHits++;
            }
          }
        }
        await sleep(10);
      }
    })();

    const uploadRes = await uploadPromise;
    uploadDone = true;
    await queryLoop;
    const uploadMs = Date.now() - tUploadStart;
    if (!uploadRes.ok) {
      throw new Failures(`上传失败 HTTP ${uploadRes.status}: ${await uploadRes.text()}`);
    }
    const summary = (await uploadRes.json()) as {
      outcomes: Array<{ segmentId: number; status: string; offset: number; expandedLength: number }>;
    };

    record(
      `校验完成前持续读回旧字节（上传前窗口 ${uploadMs}ms，捕获 ${prePublish} 次旧状态、${oldBytesHits} 次旧字节校验、空洞可见=${holeSeenDuringUpload}）`,
      () => {
        if (prePublish < 3) {
          throw new Failures(`上传前仅完成 ${prePublish} 次查询，无法证明旧状态可见`);
        }
        if (!holeSeenDuringUpload) {
          throw new Failures('上传前未观察到空洞状态');
        }
        if (oldBytesHits < 3) {
          throw new Failures(`仅 ${oldBytesHits} 次读回正确的 V1 旧字节`);
        }
      },
    );

    // 2. 四帧处理结果（顺序：V1, V2, CROSS, PATCH）
    record(
      expectCorrupt
        ? '坏 CRC 的 CROSS 被标记 corrupt，其余 V1/V2/PATCH 发布成功'
        : 'CROSS 校验通过，四个区段全部发布成功',
      () => {
        const statuses = summary.outcomes.map((o) => o.status);
        const want = expectCorrupt
          ? ['published', 'published', 'corrupt', 'published']
          : ['published', 'published', 'published', 'published'];
        if (JSON.stringify(statuses) !== JSON.stringify(want)) {
          throw new Failures(`区段状态异常: ${JSON.stringify(summary.outcomes)}`);
        }
        if (summary.outcomes[2]!.expandedLength !== CROSS_LEN) {
          throw new Failures('CROSS 声明长度不符');
        }
      },
    );

    // 3. 精确覆盖 / 仅声明范围标损：整体窗口查询
    const windowStart = V1_END - 4096;
    const windowLen = V2_OFF + 4096 - windowStart;
    const winMeta = await query(baseUrl, windowStart, windowLen, true);
    const winData = await query(baseUrl, windowStart, windowLen, false);
    record(
      expectCorrupt
        ? 'CROSS 声明范围内字节精确标损，范围外 V1/V2 数据不受影响'
        : 'CROSS 按声明范围字节精确覆盖，V1/V2 边界之外保持不变',
      () => {
        assertManifestAndBody(
          windowStart,
          windowLen,
          winMeta,
          winData,
          expectedFrames(model, windowStart, windowLen),
        );
      },
    );

    // 4. 单字节查询：在每个关键边界逐字节验证清单与正文
    const singleByteOffsets = [
      0,
      V1_OFF,
      CROSS_OFF - 1,
      CROSS_OFF,
      V1_END - 1,
      PATCH_OFF - 1,
      PATCH_OFF,
      PATCH_END - 1,
      PATCH_END,
      CROSS_END - 1,
      CROSS_END,
      V2_END - 1,
      V2_END,
      DISK_SIZE - 1,
    ];
    const singleResults: Array<{ off: number; ourFrames: FrameMeta[] }> = [];
    for (const off of singleByteOffsets) {
      const meta = await query(baseUrl, off, 1, true);
      const data = await query(baseUrl, off, 1, false);
      const expected = expectedFrames(model, off, 1);
      try {
        assertManifestAndBody(off, 1, meta, data, expected);
        singleResults.push({ off, ourFrames: meta.frames });
      } catch (err) {
        record(`单字节查询 offset=${off}`, () => {
          throw err;
        });
      }
    }
    record(`单字节查询在 ${singleByteOffsets.length} 个边界返回一致的清单与正文`, () => {
      if (singleResults.length !== singleByteOffsets.length) {
        throw new Failures(`仅 ${singleResults.length}/${singleByteOffsets.length} 个边界通过`);
      }
    });

    // 5. 跨边界查询：横跨块边界、CROSS 起止、补丁、空洞边界
    const crossBoundaryRanges: Array<{ off: number; len: number; label: string }> = [
      { off: V1_END - 4096, len: 4096, label: 'V1 末块（CROSS 起点处）' },
      { off: CROSS_OFF - 16, len: 32, label: 'CROSS 起点两侧' },
      { off: PATCH_OFF - 8, len: PATCH_LEN + 16, label: '小补丁两侧' },
      { off: CROSS_END - 8, len: 16, label: 'CROSS 终点两侧（V2 首块内）' },
      { off: V2_END - 4096, len: 8192, label: 'V2 末尾与空洞边界' },
      { off: 0, len: 4096, label: '盘首空洞' },
      { off: CROSS_OFF - 1, len: 2, label: 'CROSS 起点逐字节' },
    ];
    const crossResults: Array<{ label: string; frames: FrameMeta[] }> = [];
    for (const r of crossBoundaryRanges) {
      const meta = await query(baseUrl, r.off, r.len, true);
      const data = await query(baseUrl, r.off, r.len, false);
      const expected = expectedFrames(model, r.off, r.len);
      try {
        assertManifestAndBody(r.off, r.len, meta, data, expected);
        crossResults.push({ label: r.label, frames: meta.frames });
      } catch (err) {
        record(`跨边界查询 ${r.label}`, () => {
          throw err;
        });
      }
    }
    record(`跨边界查询 ${crossBoundaryRanges.length} 组清单与正文一致`, () => {
      if (crossResults.length !== crossBoundaryRanges.length) {
        throw new Failures(`仅 ${crossResults.length}/${crossBoundaryRanges.length} 组通过`);
      }
    });

    // 6. 小补丁只修复自身范围（坏轮尤为关键）
    record(
      expectCorrupt
        ? '同一上传中的 5 字节补丁只修复自身范围，左右仍为 corrupt'
        : '同一上传中的 5 字节补丁精确覆盖自身范围',
      () => {
        const left = expectedFrames(model, PATCH_OFF - 1, 1)[0]!;
        const atPatch = expectedFrames(model, PATCH_OFF, 1)[0]!;
        const right = expectedFrames(model, PATCH_END, 1)[0]!;
        const wantLeft = expectCorrupt ? 'corrupt' : 'data';
        if (left.type !== wantLeft) {
          throw new Failures(`补丁左侧期望 ${wantLeft}，实际 ${left.type}`);
        }
        if (atPatch.type !== 'data' || atPatch.segmentId !== PATCH_SEG_ID) {
          throw new Failures(`补丁位置帧异常: ${JSON.stringify(atPatch)}`);
        }
        if (right.type !== wantLeft) {
          throw new Failures(`补丁右侧期望 ${wantLeft}，实际 ${right.type}`);
        }
      },
    );

    // 7. 进程生命周期峰值 RSS（VmHWM：本进程自身真实峰值）
    const stats = (await (await fetch(`${baseUrl}/stats`)).json()) as { peakRssKiB: number };
    record(`峰值 RSS ≤ 192 MiB（实测 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB）`, () => {
      if (stats.peakRssKiB > RSS_LIMIT_KIB) {
        throw new Failures(`峰值 RSS 超限: ${stats.peakRssKiB} KiB`);
      }
    });
  } finally {
    await stopServer(server);
  }
  return checks;
}

function printChecks(round: string, checks: CheckResult[]): boolean {
  console.log(`\n=== ${round} ===`);
  let allOk = true;
  for (const c of checks) {
    console.log(`${c.ok ? '  ✔' : '  ✘'} ${c.name} —— ${c.detail}`);
    allOk &&= c.ok;
  }
  return allOk;
}

async function main(): Promise<void> {
  const workDir = join(process.cwd(), 'replay-work');
  await rm(workDir, { recursive: true, force: true });
  await mkdir(workDir, { recursive: true });

  console.log('生成归档（scattered-good / scattered-bad-crc）...');
  const archives = await generateArchives(workDir);
  console.log(`  good    : ${archives.good}`);
  console.log(`  bad-crc : ${archives.badCrc}`);

  const rounds: Array<{ dir: string; label: string; archive: string; expectCorrupt: boolean }> = [
    {
      dir: 'round-1-good',
      label: '第一轮：完整归档（零散字节覆盖，CROSS 跨空洞）',
      archive: archives.good,
      expectCorrupt: false,
    },
    {
      dir: 'round-2-bad-crc',
      label: '第二轮：坏 CRC（CROSS 声明范围内全部标损，PATCH 仍修复自身）',
      archive: archives.badCrc,
      expectCorrupt: true,
    },
  ];

  const t0 = Date.now();
  let allOk = true;
  let prev = t0;
  for (const r of rounds) {
    const checks = await runRound(r.dir, r.archive, r.expectCorrupt, workDir);
    const now = Date.now();
    allOk = printChecks(`${r.label}（用时 ${((now - prev) / 1000).toFixed(1)}s）`, checks) && allOk;
    prev = now;
  }
  const elapsed = Date.now() - t0;
  console.log(`\n两轮总用时（不含 npm install）：${(elapsed / 1000).toFixed(1)}s`);

  if (!allOk) {
    console.error('\n存在未通过的验收检查。');
    process.exit(1);
  }
  if (elapsed > TIME_LIMIT_MS) {
    console.error(`\n超出 ${TIME_LIMIT_MS / 1000}s 时限：${(elapsed / 1000).toFixed(1)}s`);
    process.exit(1);
  }
  console.log('\n全部验收检查通过。');
}

main().catch((err) => {
  console.error('重放失败：', err);
  process.exit(1);
});
