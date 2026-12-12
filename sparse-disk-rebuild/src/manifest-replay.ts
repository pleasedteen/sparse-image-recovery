/**
 * 大清单验收器：针对“512 MiB 稀疏盘 + 224 MiB JSON 清单”的两种输入，
 * 各启动一个全新的服务进程（共两个），从启动到退出核对峰值 RSS ≤ 192 MiB。
 *
 * 进程 A（合法大清单）：
 *   - 224 MiB HEAD 清单含完整扩展字段（batchId / tags / xMeta / xBig 模式串）；
 *   - POST /archive 的回执必须仍是 {head, outcomes, eofReceived}，且
 *     head 中全部扩展字段逐字节完整（长度 + uint32 累加和 + 逐字节模式）；
 *   - 清单之后的 8 MiB fill 区段正常发布，元数据/数据/跨界/尾部查询正确。
 *
 * 进程 B（末字符格式错误）：
 *   - 同样 224 MiB 清单，但最后一个字符（根 '}'）被换成 'x'，服务端必须
 *     在解析到最后一个字符时返回 400 格式错误（错误偏移恰为清单字节数）；
 *   - 清单之后的区段不得改变镜像（声明范围仍是单帧 hole，且计数为 0）；
 *   - 同一进程随后上传一个小批次，必须 200 并正确发布、回读。
 *
 * 退出码 0 表示全部检查通过。
 */

import { spawn, ChildProcess } from 'node:child_process';
import http from 'node:http';
import { open, mkdir, rm } from 'node:fs/promises';
import type { ReadStream } from 'node:fs';
import { dirname, join } from 'node:path';
import { BLOCK_SIZE, manifestBigByte } from './format.js';

const MiB = 1024 * 1024;
const DISK_SIZE = 512 * MiB;
const HEAD_BYTES = 224 * MiB;
const RSS_LIMIT_KIB = 192 * 1024;
const SEG_OFFSET = 96 * MiB;
const SEG_LENGTH = 8 * MiB;
const SEG_FILL = 0xab;
const NEXT_OFFSET = 160 * MiB;
const NEXT_LENGTH = 4 * MiB;
const NEXT_FILL = 0x33;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

interface GeneratedArchive {
  path: string;
  headBytes: number;
  headBigLength: number;
  headBigSum: number;
}

interface DataFrameMeta {
  type: 'hole' | 'corrupt' | 'data';
  offset: number;
  length: number;
  segmentId?: number;
}

interface QueryResult {
  frames: DataFrameMeta[];
  payloads: Buffer[];
}

interface ReceiptOutcome {
  segmentId: number;
  offset: number;
  expandedLength: number;
  status: 'published' | 'corrupt';
  reason?: string;
}

interface ReceiptHeadExtension {
  batchId?: string;
  tags?: unknown;
  xMeta?: { enabled?: boolean };
  xBig?: string;
}

interface Receipt {
  head: { diskSize?: number; extensions?: ReceiptHeadExtension } | null;
  outcomes: ReceiptOutcome[];
  eofReceived: boolean;
}

interface StatsLike {
  peakRssKiB: number;
  publishedSegments: number;
  corruptSegments: number;
}

interface ServerHandle {
  child: ChildProcess;
  baseUrl: string;
  shutdownPeakRssKiB: number | null;
}

class Failures extends Error {}

function nodeBin(): string {
  return process.execPath;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function runGenerator(
  workDir: string,
  outName: string,
  extraArgs: string[],
): Promise<GeneratedArchive> {
  const gen = join(process.cwd(), 'dist', 'generate.js');
  const outPath = join(workDir, outName);
  const stdout = await new Promise<string>((resolve, reject) => {
    const child = spawn(
      nodeBin(),
      [gen, '--out', outPath, '--disk-size', String(DISK_SIZE), '--gzip-level', '1', ...extraArgs],
      { cwd: workDir, stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let out = '';
    let err = '';
    child.stdout.on('data', (d) => (out += d.toString()));
    child.stderr.on('data', (d) => (err += d.toString()));
    child.on('error', reject);
    child.on('exit', (code) => {
      if (code === 0) {
        resolve(out);
      } else {
        reject(new Error(`生成器 ${outName} 退出码 ${code}\n${err}`));
      }
    });
  });
  let meta: Record<string, unknown> = {};
  for (const line of stdout.split('\n')) {
    const t = line.trim();
    if (!t) continue;
    try {
      const evt = JSON.parse(t) as Record<string, unknown>;
      if (evt.event === 'archive-generated') meta = evt;
    } catch {
      /* 忽略非 JSON 行 */
    }
  }
  return {
    path: outPath,
    headBytes: Number(meta.headBytes ?? 0),
    headBigLength: Number(meta.headBigLength ?? 0),
    headBigSum: Number(meta.headBigSum ?? 0),
  };
}

/**
 * 以原始 HTTP 上传文件并完整收集响应体。使用 content-length + 文件流管道；
 * 服务端在 HEAD 格式错误时可能读完 224 MiB 清单后立即返回 400，客户端在
 * 响应读完后销毁上传流，响应已收口后的上传侧连接错误一律忽略。
 */
async function uploadFile(
  baseUrl: string,
  filePath: string,
): Promise<{ status: number; body: Buffer }> {
  const handle = await open(filePath, 'r');
  const stat = await handle.stat();
  const input: ReadStream = handle.createReadStream({ highWaterMark: 256 * 1024 });
  try {
    return await new Promise<{ status: number; body: Buffer }>((resolve, reject) => {
      let settled = false;
      const req = http.request(
        `${baseUrl}/archive`,
        {
          method: 'POST',
          headers: {
            'content-type': 'application/x-sax1',
            'content-length': stat.size,
          },
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on('data', (d: Buffer) => chunks.push(d));
          res.on('error', (err) => {
            if (!settled) {
              settled = true;
              reject(err);
            }
          });
          res.on('end', () => {
            if (settled) return;
            settled = true;
            input.destroy();
            resolve({ status: res.statusCode ?? 0, body: Buffer.concat(chunks) });
          });
        },
      );
      req.on('error', (err) => {
        if (!settled) {
          settled = true;
          reject(err);
        }
      });
      input.on('error', (err) => {
        if (!settled) {
          settled = true;
          reject(err);
        }
      });
      input.pipe(req);
    });
  } finally {
    input.destroy();
    await handle.close().catch(() => undefined);
  }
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
    frames: DataFrameMeta[];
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

async function queryRange(
  baseUrl: string,
  offset: number,
  length: number,
  metadataOnly = false,
): Promise<QueryResult> {
  const suffix = metadataOnly ? '&metadata=1' : '';
  const res = await fetch(`${baseUrl}/range?offset=${offset}&length=${length}${suffix}`);
  return parseQueryResponse(res);
}

async function getStats(baseUrl: string): Promise<StatsLike> {
  const res = await fetch(`${baseUrl}/stats`);
  if (!res.ok) throw new Error(`GET /stats 失败 HTTP ${res.status}`);
  return (await res.json()) as StatsLike;
}

async function startServer(projectDir: string, dataDir: string): Promise<ServerHandle> {
  // 默认以最朴素的 `node dist/server.js` 启动（不附加老生代上限），
  // 这是内存约束最直接的验证；可用 MANIFEST_OLD_SPACE_MB 覆盖。
  const oldSpace = process.env.MANIFEST_OLD_SPACE_MB;
  const args = [
    join(projectDir, 'dist', 'server.js'),
    '--port',
    '0',
    '--data-dir',
    dataDir,
    '--disk-size',
    String(DISK_SIZE),
  ];
  if (oldSpace && oldSpace !== '0') {
    args.unshift(`--max-old-space-size=${oldSpace}`);
  }
  const child = spawn(nodeBin(), args, { stdio: ['ignore', 'pipe', 'pipe'] });
  const handle: ServerHandle = { child, baseUrl: '', shutdownPeakRssKiB: null };

  return await new Promise<ServerHandle>((resolve, reject) => {
    let stdout = '';
    const timer = setTimeout(() => reject(new Error('服务启动超时')), 15_000);
    child.stdout.on('data', (d) => {
      stdout += d.toString();
      for (const line of stdout.split('\n')) {
        if (!line.trim()) continue;
        try {
          const evt = JSON.parse(line) as {
            event?: string;
            port?: number;
            stats?: { peakRssKiB?: number };
          };
          if (evt.event === 'listening' && typeof evt.port === 'number') {
            clearTimeout(timer);
            handle.baseUrl = `http://127.0.0.1:${evt.port}`;
            resolve(handle);
          }
          if (evt.event === 'shutdown' && evt.stats) {
            handle.shutdownPeakRssKiB = evt.stats.peakRssKiB as number;
          }
        } catch {
          /* 非 JSON 行忽略 */
        }
      }
    });
    child.stderr.on('data', (d) => process.stderr.write(`[manifest-server] ${d}`));
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on('exit', (code) => {
      if (code !== 0 && code !== null) {
        clearTimeout(timer);
        reject(new Error(`服务异常退出 code=${code}`));
      }
    });
  });
}

async function stopServer(handle: ServerHandle): Promise<void> {
  handle.child.kill('SIGTERM');
  await new Promise<void>((resolve) => handle.child.on('exit', () => resolve()));
  // 给 shutdown 日志的 stdout 数据事件留出冲刷窗口
  await sleep(150);
}

function record(checks: CheckResult[], name: string, fn: () => void): void {
  try {
    fn();
    checks.push({ name, ok: true, detail: '通过' });
  } catch (err) {
    checks.push({ name, ok: false, detail: err instanceof Error ? err.message : String(err) });
  }
}

function assertSingleHole(q: QueryResult, offset: number, length: number): void {
  if (q.frames.length !== 1 || q.frames[0]!.type !== 'hole') {
    throw new Failures(`期望单帧 hole，实际 ${JSON.stringify(q.frames)}`);
  }
  if (q.frames[0]!.offset !== offset || q.frames[0]!.length !== length) {
    throw new Failures(`hole 帧范围不符: ${JSON.stringify(q.frames[0])}`);
  }
}

function printChecks(title: string, checks: CheckResult[]): boolean {
  console.log(`\n=== ${title} ===`);
  let allOk = true;
  for (const c of checks) {
    console.log(`${c.ok ? '  ✔' : '  ✘'} ${c.name} —— ${c.detail}`);
    allOk &&= c.ok;
  }
  return allOk;
}

/** 进程 A：合法 224 MiB 清单，扩展字段完整进回执，后续区段可读。 */
async function runValidProcess(
  projectDir: string,
  workDir: string,
  good: GeneratedArchive,
): Promise<CheckResult[]> {
  const dataDir = join(workDir, 'process-a-valid', 'data');
  await mkdir(dirname(dataDir), { recursive: true });
  const server = await startServer(projectDir, dataDir);
  const checks: CheckResult[] = [];
  try {
    const base = server.baseUrl;

    const before = await queryRange(base, SEG_OFFSET, SEG_LENGTH, true);
    record(checks, 'A0 上传前后续区段范围为完整空洞', () => assertSingleHole(before, SEG_OFFSET, SEG_LENGTH));

    const t0 = Date.now();
    const up = await uploadFile(base, good.path);
    const uploadMs = Date.now() - t0;
    record(checks, 'A1 大清单上传返回 HTTP 200 回执', () => {
      if (up.status !== 200) {
        throw new Failures(`状态码 ${up.status}: ${up.body.subarray(0, 300).toString('utf8')}`);
      }
      if (up.body.length < HEAD_BYTES) {
        throw new Failures(`回执仅 ${up.body.length} 字节，小于清单 ${HEAD_BYTES}`);
      }
    });

    let receipt: Receipt | null = null;
    let receiptParseError: string | null = null;
    try {
      receipt = JSON.parse(up.body.toString('utf8')) as Receipt;
    } catch (err) {
      receiptParseError = `回执不是合法 JSON：${(err as Error).message}（前 200 字节：${up.body.subarray(0, 200).toString('utf8')}）`;
    }
    record(checks, 'A2 回执是合法 JSON 且保持 {head, outcomes, eofReceived} 结构', () => {
      if (receiptParseError) throw new Failures(receiptParseError);
      if (!receipt?.head || typeof receipt.head !== 'object') throw new Failures('回执缺少 head 对象');
      if (!Array.isArray(receipt.outcomes)) throw new Failures('回执缺少 outcomes 数组');
      if (typeof receipt.eofReceived !== 'boolean') throw new Failures('回执缺少 eofReceived');
      if (receipt.eofReceived !== true) throw new Failures(`eofReceived=${String(receipt.eofReceived)}`);
    });

    record(checks, 'A3 清单基础字段完整（diskSize=512MiB）', () => {
      if (receipt?.head?.diskSize !== DISK_SIZE) {
        throw new Failures(`diskSize=${String(receipt?.head?.diskSize)}`);
      }
    });

    const ext = receipt?.head?.extensions;
    record(checks, 'A4 小型扩展字段完整回传（batchId/tags/xMeta）', () => {
      if (!ext || ext.batchId !== 'batch-rymporlckoq') {
        throw new Failures(`batchId 异常: ${JSON.stringify(ext?.batchId)}`);
      }
      const expectedTags = ['large-manifest', 'extension-fields', 'sax1', '224m'];
      const tags = ext.tags;
      if (!Array.isArray(tags) || JSON.stringify(tags) !== JSON.stringify(expectedTags)) {
        throw new Failures(`tags 异常: ${JSON.stringify(tags)}`);
      }
      if (!ext.xMeta || ext.xMeta.enabled !== true) {
        throw new Failures(`xMeta 异常: ${JSON.stringify(ext.xMeta)}`);
      }
    });

    // 224 MiB 扩展串逐字节核对（长度 + uint32 累加和 + 确定性模式）
    let bigDetail = 'xBig 缺失或未通过核对';
    let bigOk = false;
    const big = ext?.xBig;
    if (typeof big === 'string') {
      let sum = 0;
      let mismatches = 0;
      let firstBad = -1;
      for (let i = 0; i < big.length; i++) {
        const code = big.charCodeAt(i);
        sum = (sum + code) >>> 0;
        if (code !== manifestBigByte(i)) {
          mismatches += 1;
          if (firstBad < 0) firstBad = i;
          if (mismatches > 3) break;
        }
      }
      bigDetail =
        `xBig=${big.length} 字符，sum=${sum}（生成器 ${good.headBigSum}），不匹配=${mismatches}` +
        `${firstBad >= 0 ? `，首个偏移 ${firstBad}` : ''}；上传+回执 ${(uploadMs / 1000).toFixed(1)}s`;
      bigOk =
        big.length === good.headBigLength && mismatches === 0 && sum === good.headBigSum;
    }
    record(checks, 'A5 224MiB 扩展串 xBig 逐字节完整（长度/累加和/模式）', () => {
      if (!bigOk) throw new Failures(bigDetail);
    });
    if (checks[checks.length - 1]?.ok) {
      checks[checks.length - 1]!.detail = bigDetail;
    }

    record(checks, 'A6 清单之后的区段在回执中为 published', () => {
      const outcomes = receipt?.outcomes ?? [];
      const o = outcomes[0];
      if (!o || o.status !== 'published') throw new Failures(`outcome 异常: ${JSON.stringify(outcomes)}`);
      if (o.segmentId !== 1 || o.offset !== SEG_OFFSET || o.expandedLength !== SEG_LENGTH) {
        throw new Failures(`outcome 字段异常: ${JSON.stringify(o)}`);
      }
      if (outcomes.length !== 1) throw new Failures(`outcomes 数量 ${outcomes.length}`);
    });

    const meta = await queryRange(base, SEG_OFFSET, SEG_LENGTH, true);
    record(checks, 'A7 后续区段发布后声明范围为单帧 data', () => {
      if (meta.frames.length !== 1 || meta.frames[0]!.type !== 'data') {
        throw new Failures(`实际帧: ${JSON.stringify(meta.frames)}`);
      }
      const f = meta.frames[0]!;
      if (f.offset !== SEG_OFFSET || f.length !== SEG_LENGTH || f.segmentId !== 1) {
        throw new Failures(`data 帧异常: ${JSON.stringify(f)}`);
      }
    });

    const data = await queryRange(base, SEG_OFFSET, BLOCK_SIZE);
    record(checks, 'A8 后续区段字节回读正确（fill=0xAB）', () => {
      if (data.payloads.length !== 1 || data.payloads[0]!.length !== BLOCK_SIZE) {
        throw new Failures(`数据载荷异常: payloads=${data.payloads.length}`);
      }
      const p = data.payloads[0]!;
      for (let i = 0; i < p.length; i++) {
        if (p[i] !== SEG_FILL) throw new Failures(`偏移 ${i} 字节=${p[i]}，期望 ${SEG_FILL}`);
      }
    });

    const cross = await queryRange(base, SEG_OFFSET - 4 * BLOCK_SIZE, 8 * BLOCK_SIZE, true);
    record(checks, 'A9 跨界查询帧边界正确（4KiB hole + 4KiB data）', () => {
      const left = cross.frames[0];
      const right = cross.frames[1];
      if (!left || !right) throw new Failures(`帧数异常: ${JSON.stringify(cross.frames)}`);
      if (
        left.type !== 'hole' ||
        left.offset !== SEG_OFFSET - 4 * BLOCK_SIZE ||
        left.length !== 4 * BLOCK_SIZE
      ) {
        throw new Failures(`左段异常: ${JSON.stringify(left)}`);
      }
      if (right.type !== 'data' || right.offset !== SEG_OFFSET || right.length !== 4 * BLOCK_SIZE) {
        throw new Failures(`右段异常: ${JSON.stringify(right)}`);
      }
    });

    const tail = await queryRange(base, SEG_OFFSET + SEG_LENGTH, BLOCK_SIZE, true);
    record(checks, 'A10 区段之后的磁盘位置仍是空洞', () => assertSingleHole(tail, SEG_OFFSET + SEG_LENGTH, BLOCK_SIZE));

    const stats = await getStats(base);
    record(checks, `A11 进程峰值 RSS ≤ 192 MiB（/stats 实测 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB）`, () => {
      if (stats.peakRssKiB > RSS_LIMIT_KIB) throw new Failures(`峰值 RSS ${stats.peakRssKiB} KiB 超限`);
    });
  } catch (err) {
    checks.push({
      name: '进程 A 执行中断',
      ok: false,
      detail: err instanceof Error ? err.message : String(err),
    });
  } finally {
    await stopServer(server);
  }

  const shutdownPeak = server.shutdownPeakRssKiB;
  record(
    checks,
    `A12 退出时 shutdown 日志峰值 RSS ≤ 192 MiB（实测 ${
      shutdownPeak === null ? '未采集' : `${(shutdownPeak / 1024).toFixed(1)} MiB`
    }）`,
    () => {
      if (shutdownPeak === null) throw new Failures('未收到 shutdown 统计');
      if (shutdownPeak > RSS_LIMIT_KIB) throw new Failures(`退出峰值 RSS ${shutdownPeak} KiB 超限`);
    },
  );
  return checks;
}

/** 进程 B：末字符清单错误 -> 400；镜像不变；下一批正常。 */
async function runInvalidProcess(
  projectDir: string,
  workDir: string,
  bad: GeneratedArchive,
  next: GeneratedArchive,
): Promise<CheckResult[]> {
  const dataDir = join(workDir, 'process-b-invalid', 'data');
  await mkdir(dirname(dataDir), { recursive: true });
  const server = await startServer(projectDir, dataDir);
  const checks: CheckResult[] = [];
  try {
    const base = server.baseUrl;

    const before = await queryRange(base, SEG_OFFSET, SEG_LENGTH, true);
    record(checks, 'B0 坏批次上传前其后续区段范围为完整空洞', () => assertSingleHole(before, SEG_OFFSET, SEG_LENGTH));

    const t0 = Date.now();
    const up = await uploadFile(base, bad.path);
    const elapsed = Date.now() - t0;
    let errorBody: { error?: string } = {};
    try {
      errorBody = JSON.parse(up.body.toString('utf8')) as { error?: string };
    } catch {
      /* 下面按状态码与原文断言 */
    }
    const msg = errorBody.error ?? up.body.toString('utf8').slice(0, 300);
    const offsetMatch = /字符偏移 (\d+)/.exec(msg);
    record(checks, `B1 末字符格式错误返回 HTTP 400（用时 ${(elapsed / 1000).toFixed(1)}s）`, () => {
      if (up.status !== 400) throw new Failures(`期望 400，实际 ${up.status}：${msg}`);
      if (!/JSON|格式/.test(msg)) throw new Failures(`错误信息未表明清单格式错误：${msg}`);
    });
    record(
      checks,
      `B2 错误恰在清单最后一个字符（偏移 ${offsetMatch?.[1] ?? '未知'} / ${bad.headBytes}）`,
      () => {
        if (!offsetMatch) throw new Failures(`错误信息缺少字符偏移：${msg}`);
        if (Number(offsetMatch[1]) !== bad.headBytes) {
          throw new Failures(`报错偏移 ${offsetMatch[1]}，清单字节数 ${bad.headBytes}`);
        }
      },
    );

    const after = await queryRange(base, SEG_OFFSET, SEG_LENGTH, true);
    record(checks, 'B3 失败批次的后续区段未改变镜像（范围仍为单帧 hole，而非 corrupt）', () => {
      assertSingleHole(after, SEG_OFFSET, SEG_LENGTH);
    });
    const inside = await queryRange(base, SEG_OFFSET + 4 * MiB, BLOCK_SIZE, true);
    record(checks, 'B4 失败区段内部小块同样仍是空洞', () => assertSingleHole(inside, SEG_OFFSET + 4 * MiB, BLOCK_SIZE));

    const statsAfterFail = await getStats(base);
    record(checks, 'B5 服务端计数：0 个已发布/损坏区段（HEAD 失败早于区段处理）', () => {
      if (statsAfterFail.publishedSegments !== 0 || statsAfterFail.corruptSegments !== 0) {
        throw new Failures(
          `published=${statsAfterFail.publishedSegments} corrupt=${statsAfterFail.corruptSegments}`,
        );
      }
    });

    // 同一进程的下一批：小而合法的归档
    const nextUp = await uploadFile(base, next.path);
    let nextReceipt: Receipt | null = null;
    record(checks, 'B6 下一批上传返回 200（互斥链已释放、服务存活）', () => {
      if (nextUp.status !== 200) {
        throw new Failures(`下一批 HTTP ${nextUp.status}: ${nextUp.body.subarray(0, 300).toString('utf8')}`);
      }
      nextReceipt = JSON.parse(nextUp.body.toString('utf8')) as Receipt;
    });
    record(checks, 'B7 下一批回执含其清单扩展字段且区段 published', () => {
      if (!nextReceipt) throw new Failures('回执未解析');
      if (nextReceipt.head?.extensions?.batchId !== 'default-batch') {
        throw new Failures(`下一批 head 异常: ${JSON.stringify(nextReceipt.head)}`);
      }
      const o = nextReceipt.outcomes[0];
      if (!o || o.status !== 'published' || o.offset !== NEXT_OFFSET || o.expandedLength !== NEXT_LENGTH) {
        throw new Failures(`下一批 outcome 异常: ${JSON.stringify(nextReceipt.outcomes)}`);
      }
    });

    const nextMeta = await queryRange(base, NEXT_OFFSET, NEXT_LENGTH, true);
    record(checks, 'B8 下一批区段范围为单帧 data（segmentId=1）', () => {
      const f = nextMeta.frames[0];
      if (nextMeta.frames.length !== 1 || f?.type !== 'data' || f.segmentId !== 1) {
        throw new Failures(`实际帧: ${JSON.stringify(nextMeta.frames)}`);
      }
    });
    const nextData = await queryRange(base, NEXT_OFFSET, BLOCK_SIZE);
    record(checks, 'B9 下一批区段字节回读正确（fill=0x33）', () => {
      const p = nextData.payloads[0];
      if (!p || p.length !== BLOCK_SIZE) throw new Failures('数据载荷异常');
      for (let i = 0; i < p.length; i++) {
        if (p[i] !== NEXT_FILL) throw new Failures(`偏移 ${i}=${p[i]}，期望 ${NEXT_FILL}`);
      }
    });

    const segStillHole = await queryRange(base, SEG_OFFSET, SEG_LENGTH, true);
    record(checks, 'B10 原失败批次范围在新批次后依旧是空洞（两批互不影响）', () => {
      assertSingleHole(segStillHole, SEG_OFFSET, SEG_LENGTH);
    });

    const stats = await getStats(base);
    record(checks, `B11 进程峰值 RSS ≤ 192 MiB（/stats 实测 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB）`, () => {
      if (stats.peakRssKiB > RSS_LIMIT_KIB) throw new Failures(`峰值 RSS ${stats.peakRssKiB} KiB 超限`);
      if (stats.publishedSegments !== 1) {
        throw new Failures(`publishedSegments=${stats.publishedSegments}，期望 1`);
      }
    });
  } catch (err) {
    checks.push({
      name: '进程 B 执行中断',
      ok: false,
      detail: err instanceof Error ? err.message : String(err),
    });
  } finally {
    await stopServer(server);
  }

  const shutdownPeak = server.shutdownPeakRssKiB;
  record(
    checks,
    `B12 退出时 shutdown 日志峰值 RSS ≤ 192 MiB（实测 ${
      shutdownPeak === null ? '未采集' : `${(shutdownPeak / 1024).toFixed(1)} MiB`
    }）`,
    () => {
      if (shutdownPeak === null) throw new Failures('未收到 shutdown 统计');
      if (shutdownPeak > RSS_LIMIT_KIB) throw new Failures(`退出峰值 RSS ${shutdownPeak} KiB 超限`);
    },
  );
  return checks;
}

async function main(): Promise<void> {
  const projectDir = process.cwd();
  const workDir = join(projectDir, 'manifest-work');
  await rm(workDir, { recursive: true, force: true });
  await mkdir(workDir, { recursive: true });

  console.log('生成大清单归档（224 MiB 合法 / 末字符损坏）与下一批小归档...');
  const t0 = Date.now();
  const [good, bad, next] = await Promise.all([
    runGenerator(workDir, 'manifest-good.sax1', [
      '--head-bytes',
      String(HEAD_BYTES),
      '--seg',
      `${SEG_OFFSET}:${SEG_LENGTH}:fill:${SEG_FILL}`,
    ]),
    runGenerator(workDir, 'manifest-bad-last.sax1', [
      '--head-bytes',
      String(HEAD_BYTES),
      '--head-bad-last',
      '--seg',
      `${SEG_OFFSET}:${SEG_LENGTH}:fill:${SEG_FILL}`,
    ]),
    runGenerator(workDir, 'manifest-next.sax1', [
      '--seg',
      `${NEXT_OFFSET}:${NEXT_LENGTH}:fill:${NEXT_FILL}`,
    ]),
  ]);
  console.log(`  good : ${good.path}（head=${good.headBytes}，xBig=${good.headBigLength}，sum=${good.headBigSum}）`);
  console.log(`  bad  : ${bad.path}（head=${bad.headBytes}，末字符损坏）`);
  console.log(`  next : ${next.path}`);
  console.log(`生成用时 ${((Date.now() - t0) / 1000).toFixed(1)}s`);

  let allOk = true;
  const checksA = await runValidProcess(projectDir, workDir, good);
  allOk = printChecks('进程 A：合法 224MiB 清单 + 后续区段（单进程）', checksA) && allOk;

  const checksB = await runInvalidProcess(projectDir, workDir, bad, next);
  allOk = printChecks('进程 B：末字符格式错误 + 镜像不变 + 下一批正常（单进程）', checksB) && allOk;

  console.log(`\n大清单验收总用时 ${((Date.now() - t0) / 1000).toFixed(1)}s`);
  if (!allOk) {
    process.exit(1);
  }
  console.log('\n大清单两种输入验收全部通过（两个服务进程峰值 RSS 均 ≤ 192 MiB）。');
}

main().catch((err) => {
  console.error('大清单验收失败：', err);
  process.exit(1);
});
