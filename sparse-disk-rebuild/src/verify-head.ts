/**
 * 224 MiB HEAD 清单 · 两种输入对照验收器（一条命令：`npm run verify`）。
 *
 * 场景（对应任务要求）：
 *   - 合法输入 good-head.sax1：HEAD 载荷是恰好 224 MiB 的合法 JSON
 *     “采集明细”，其后带一个 8 MiB 的后续 SEGM；
 *   - 错误输入 bad-head.sax1：与合法输入逐字节相同，仅 HEAD 清单的
 *     最后一个字节被异或改写（全文件唯一差异字节）。
 *
 * 全程只启动【一个】服务进程，先上传一个小的基线区段建立“原有镜像”，
 * 然后依次处理两种输入：
 *   1. 慢速上传合法输入，另一路在上传结束前反复查询——已发布的基线
 *      区段全程可查询，新区段发布前的查询全部看到旧状态；
 *   2. 从 RCP1 上传回执中流式读回完整 224 MiB 清单，逐字节长度 +
 *      SHA-256 与归档内 HEAD 区一致；
 *   3. 上传末字节损坏的输入，必须得到 HTTP 400 格式错误；
 *   4. 坏上传之后镜像原样保留：基线区段与合法输入发布的区段都可读、
 *      字节正确；
 *   5. 读取服务进程自身的 peakRSS（/stats 与退出日志双重采集），
 *      峰值 ≤ 192 MiB；整个对照（含归档生成）必须在 80 s 内完成。
 *
 * 退出码 0 表示全部检查通过。
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { copyFile, mkdir, open, rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  FRAME_HEAD,
  HEADER_SIZE,
  parseHeader,
} from './format.js';
import { StreamingJsonValidator } from './head-manifest.js';

const MiB = 1024 * 1024;
const HEAD_DETAIL_MIB = 224;
const HEAD_BYTES = HEAD_DETAIL_MIB * MiB; // 234881024
const DISK_SIZE = 512 * MiB;

const SEED_OFFSET = 64 * MiB;
const SEED_LENGTH = 8 * MiB;
const SEED_FILL = 0xab; // 基线“原有内容”

const GOOD_OFFSET = 96 * MiB;
const GOOD_LENGTH = 8 * MiB;
const GOOD_FILL = 0xcd; // 合法输入自带的后续区段

const RSS_LIMIT_KIB = 192 * 1024;
const TIME_LIMIT_MS = 80_000;
const MIN_CONCURRENT_QUERIES = 5;

const PROJECT_DIR = dirname(dirname(fileURLToPath(import.meta.url)));
const WORK_DIR = join(PROJECT_DIR, 'verify-work');
const SERVER_DATA_DIR = join(WORK_DIR, 'server-data');
const SEED_ARCHIVE = join(WORK_DIR, 'seed.sax1');
const GOOD_ARCHIVE = join(WORK_DIR, 'good-head.sax1');
const BAD_ARCHIVE = join(WORK_DIR, 'bad-head.sax1');

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

class Failures extends Error {}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function nodeBin(): string {
  return process.execPath;
}

async function runNode(script: string, args: string[]): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(nodeBin(), [script, ...args], {
      cwd: PROJECT_DIR,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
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

/** 流式计算文件 [start, start+length) 区域的 SHA-256。 */
function hashRegion(path: string, start: number, length: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const hash = createHash('sha256');
    const stream = createReadStream(path, {
      start,
      end: start + length - 1,
      highWaterMark: 1 << 20,
    });
    stream.on('error', reject);
    stream.on('data', (chunk) => hash.update(chunk));
    stream.on('end', () => resolve(hash.digest('hex')));
  });
}

/** 用与服务端相同的流式校验器独立校验归档内 HEAD 区是完整合法 JSON。 */
async function validateRegionJson(path: string, start: number, length: number): Promise<void> {
  const validator = new StreamingJsonValidator();
  await new Promise<void>((resolve, reject) => {
    const stream = createReadStream(path, {
      start,
      end: start + length - 1,
      highWaterMark: 1 << 20,
    });
    stream.on('error', reject);
    stream.on('data', (chunk: Buffer | string) => {
      try {
        validator.feed(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      } catch (err) {
        stream.destroy();
        reject(err);
      }
    });
    stream.on('end', () => {
      try {
        validator.finish();
        resolve();
      } catch (err) {
        reject(err);
      }
    });
  });
}

/** 逐块比较两个文件，要求恰好只有 patchAt 一个字节不同。 */
async function assertSingleByteDifference(
  goodPath: string,
  badPath: string,
  patchAt: number,
): Promise<void> {
  const [goodHandle, badHandle] = await Promise.all([open(goodPath, 'r'), open(badPath, 'r')]);
  try {
    const [goodStat, badStat] = await Promise.all([goodHandle.stat(), badHandle.stat()]);
    if (goodStat.size !== badStat.size) {
      throw new Failures(`两个输入大小不同: ${goodStat.size} vs ${badStat.size}`);
    }
    const CHUNK = 1 << 20;
    const goodBuf = Buffer.alloc(CHUNK);
    const badBuf = Buffer.alloc(CHUNK);
    let differences = 0;
    let firstDiff = -1;
    let pos = 0;
    while (pos < goodStat.size) {
      const n = Math.min(CHUNK, goodStat.size - pos);
      await goodHandle.read(goodBuf, 0, n, pos);
      await badHandle.read(badBuf, 0, n, pos);
      for (let i = 0; i < n; i++) {
        if (goodBuf[i] !== badBuf[i]) {
          differences++;
          if (firstDiff < 0) {
            firstDiff = pos + i;
          }
        }
      }
      pos += n;
    }
    if (differences !== 1 || firstDiff !== patchAt) {
      throw new Failures(
        `差异字节数=${differences}，首个差异偏移=${firstDiff}，期望唯一差异@${patchAt}`,
      );
    }
  } finally {
    await goodHandle.close();
    await badHandle.close();
  }
}

/**
 * 打开文件并返回一个带节流的 WHATWG 字节流（paceMs>0 时每个读取块后
 * 暂停，给并发查询留出明确窗口）。
 */
async function openFileWebStream(
  path: string,
  paceMs: number,
): Promise<{ stream: ReadableStream<Uint8Array>; close: () => Promise<void> }> {
  const handle = await open(path, 'r');
  const nodeStream = handle.createReadStream({ highWaterMark: 256 * 1024 });
  const iterator = nodeStream[Symbol.asyncIterator]();
  let closed = false;
  const stream = new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const { value, done } = await iterator.next();
        if (done) {
          await handle.close();
          controller.close();
          return;
        }
        if (paceMs > 0) {
          await sleep(paceMs);
        }
        controller.enqueue(value);
      } catch (err) {
        controller.error(err);
      }
    },
    cancel() {
      nodeStream.destroy();
      void handle.close().catch(() => undefined);
    },
  });
  return {
    stream,
    async close() {
      if (closed) {
        return;
      }
      closed = true;
      nodeStream.destroy();
      await handle.close().catch(() => undefined);
    },
  };
}

interface ServerHandle {
  child: ChildProcess;
  baseUrl: string;
  pid: number;
  peakRssKiB: () => number | null;
}

function startServer(dataDir: string): Promise<ServerHandle> {
  return new Promise((resolve, reject) => {
    // 与 npm run replay 相同的内存预算手段；可用 SERVER_OLD_SPACE_MB 覆盖。
    const oldSpaceMb = Number(process.env.SERVER_OLD_SPACE_MB ?? 96);
    const child = spawn(
      nodeBin(),
      [
        `--max-old-space-size=${oldSpaceMb}`,
        join(PROJECT_DIR, 'dist', 'server.js'),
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
    const timer = setTimeout(() => reject(new Error('服务启动超时（15s）')), 15_000);

    child.stdout?.on('data', (data: Buffer) => {
      stdout += data.toString();
      for (const line of stdout.split('\n')) {
        if (!line.trim()) {
          continue;
        }
        try {
          const evt = JSON.parse(line) as {
            event?: string;
            port?: number;
            stats?: { peakRssKiB?: number };
          };
          if (evt.event === 'listening' && typeof evt.port === 'number') {
            clearTimeout(timer);
            resolve({
              child,
              baseUrl: `http://127.0.0.1:${evt.port}`,
              pid: child.pid ?? -1,
              peakRssKiB: () => peak,
            });
          }
          if (evt.event === 'shutdown' && typeof evt.stats?.peakRssKiB === 'number') {
            peak = evt.stats.peakRssKiB;
          }
        } catch {
          /* 非 JSON 行忽略 */
        }
      }
    });
    child.stderr?.on('data', (data) => process.stderr.write(`[server] ${data}`));
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}

async function stopServer(server: ServerHandle): Promise<number | null> {
  server.child.kill('SIGTERM');
  await new Promise<void>((resolve) => {
    const forceTimer = setTimeout(() => {
      try {
        server.child.kill('SIGKILL');
      } catch {
        /* 已退出 */
      }
      resolve();
    }, 6000);
    server.child.on('exit', () => {
      clearTimeout(forceTimer);
      resolve();
    });
  });
  return server.peakRssKiB();
}

interface Rdr1Result {
  manifest: {
    frames: Array<{ type: string; offset: number; length: number; segmentId?: number }>;
    dataIncluded?: boolean;
  };
  payloads: Buffer[];
}

async function parseRdr1(res: Response): Promise<Rdr1Result> {
  if (!res.ok) {
    throw new Error(`RDR1 查询失败 HTTP ${res.status}: ${await res.text()}`);
  }
  const buf = Buffer.from(await res.arrayBuffer());
  if (buf.subarray(0, 4).toString('ascii') !== 'RDR1') {
    throw new Error('响应不是 RDR1 格式');
  }
  const manifestLen = buf.readUInt32LE(4);
  const manifest = JSON.parse(
    buf.subarray(8, 8 + manifestLen).toString('utf8'),
  ) as Rdr1Result['manifest'];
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
    throw new Error(`RDR1 响应字节数与清单不一致（cursor=${cursor}, total=${buf.length}）`);
  }
  return { manifest, payloads };
}

async function queryMetadata(baseUrl: string, offset: number, length: number): Promise<Rdr1Result['manifest']> {
  const res = await fetch(
    `${baseUrl}/range?offset=${offset}&length=${length}&metadata=1`,
  );
  return (await parseRdr1(res)).manifest;
}

async function queryData(baseUrl: string, offset: number, length: number): Promise<Buffer> {
  const res = await fetch(`${baseUrl}/range?offset=${offset}&length=${length}`);
  const parsed = await parseRdr1(res);
  if (parsed.payloads.length !== 1) {
    throw new Failures(`期望 1 个 data 帧载荷，实际 ${parsed.payloads.length}`);
  }
  return parsed.payloads[0]!;
}

/**
 * 带残留缓冲的字节读取器：web stream 的一次 read() 可能返回远超请求
 * 长度的块（前缀 + 回执头 + 清单可能同块到达），多取的字节必须留给
 * 下一阶段，不能丢弃。
 */
class BufferedByteReader {
  private leftover: Buffer | null = null;

  constructor(private readonly reader: ReadableStreamDefaultReader<Uint8Array>) {}

  async readExact(n: number): Promise<Buffer> {
    const out = Buffer.allocUnsafe(n);
    let off = 0;
    if (this.leftover) {
      const take = Math.min(this.leftover.length, n);
      this.leftover.copy(out, off, 0, take);
      off += take;
      this.leftover = this.leftover.length > take ? this.leftover.subarray(take) : null;
    }
    while (off < n) {
      const { value, done } = await this.reader.read();
      if (done) {
        throw new Failures(`回执在读取 ${off}/${n} 字节时提前结束`);
      }
      const buf = Buffer.from(value!);
      const take = Math.min(buf.length, n - off);
      buf.copy(out, off, 0, take);
      off += take;
      if (buf.length > take) {
        this.leftover = Buffer.from(buf.subarray(take));
      }
    }
    return out;
  }

  /** 消费完所有剩余字节并喂给哈希器，返回总字节数。 */
  async drainInto(hash: ReturnType<typeof createHash>): Promise<number> {
    let total = 0;
    if (this.leftover) {
      hash.update(this.leftover);
      total += this.leftover.length;
      this.leftover = null;
    }
    for (;;) {
      const { value, done } = await this.reader.read();
      if (done) {
        break;
      }
      if (value) {
        const buf = Buffer.from(value);
        hash.update(buf);
        total += buf.length;
      }
    }
    return total;
  }
}

interface Rcp1Receipt {
  header: {
    protocol: string;
    ok: boolean;
    eofReceived: boolean;
    outcomes: Array<{ segmentId: number; status: string; offset: number; expandedLength: number }>;
    manifest: { length: number; sha256: string; diskSize?: number };
  };
  manifestLength: number;
  manifestSha256: string;
}

/** 读取 RCP1 回执：解析回执头后，把随后的原始清单字节流式哈希。 */
async function readRcp1Receipt(res: Response): Promise<Rcp1Receipt> {
  if (!res.body) {
    throw new Failures('RCP1 响应没有响应体');
  }
  const byteReader = new BufferedByteReader(res.body.getReader());
  const prefix = await byteReader.readExact(8);
  if (prefix.subarray(0, 4).toString('ascii') !== 'RCP1') {
    throw new Failures('上传回执魔数不是 RCP1');
  }
  const headerLen = prefix.readUInt32LE(4);
  const headerBuf = await byteReader.readExact(headerLen);
  const header = JSON.parse(headerBuf.toString('utf8')) as Rcp1Receipt['header'];

  const hash = createHash('sha256');
  const manifestLength = await byteReader.drainInto(hash);
  return { header, manifestLength, manifestSha256: hash.digest('hex') };
}

function checkFillBytes(buf: Buffer, fill: number, label: string): void {
  if (buf.length === 0) {
    throw new Failures(`${label}：回读长度为 0`);
  }
  for (let i = 0; i < buf.length; i++) {
    if (buf[i] !== fill) {
      throw new Failures(`${label}：偏移 ${i} 字节期望 0x${fill.toString(16)}，实际 0x${buf[i]!.toString(16)}`);
    }
  }
}

function printChecks(checks: CheckResult[], elapsedMs: number): boolean {
  console.log('\n=== 224 MiB HEAD 两种输入对照 ===');
  let allOk = true;
  for (const c of checks) {
    console.log(`${c.ok ? '  ✔' : '  ✘'} ${c.name} —— ${c.detail}`);
    allOk &&= c.ok;
  }
  console.log(`\n对照总用时（含归档生成与单进程启停）：${(elapsedMs / 1000).toFixed(1)}s / 上限 80s`);
  return allOk;
}

async function main(): Promise<void> {
  const t0 = Date.now();
  const checks: CheckResult[] = [];
  const record = (name: string, fn: () => void): void => {
    try {
      fn();
      checks.push({ name, ok: true, detail: '通过' });
    } catch (err) {
      checks.push({
        name,
        ok: false,
        detail: err instanceof Error ? err.message : String(err),
      });
    }
  };
  const recordAsync = async (name: string, fn: () => Promise<void>): Promise<void> => {
    try {
      await fn();
      checks.push({ name, ok: true, detail: '通过' });
    } catch (err) {
      checks.push({
        name,
        ok: false,
        detail: err instanceof Error ? err.message : String(err),
      });
    }
  };

  await rm(WORK_DIR, { recursive: true, force: true });
  await mkdir(WORK_DIR, { recursive: true });
  console.log(`工作目录：${WORK_DIR}`);

  // ---------- 1. 生成两种输入 ----------
  const tGen = Date.now();
  console.log('生成基线 seed.sax1 与合法 good-head.sax1（HEAD=224 MiB）...');
  await Promise.all([
    runNode(join(PROJECT_DIR, 'dist', 'generate.js'), [
      '--out', SEED_ARCHIVE,
      '--disk-size', '512MiB',
      '--gzip-level', '1',
      '--seg', `${SEED_OFFSET / MiB}MiB:${SEED_LENGTH / MiB}MiB:fill:${SEED_FILL}`,
    ]),
    runNode(join(PROJECT_DIR, 'dist', 'generate.js'), [
      '--out', GOOD_ARCHIVE,
      '--disk-size', '512MiB',
      '--gzip-level', '1',
      '--head-detail', String(HEAD_DETAIL_MIB),
      '--seg', `${GOOD_OFFSET / MiB}MiB:${GOOD_LENGTH / MiB}MiB:fill:${GOOD_FILL}`,
    ]),
  ]);

  // 从合法输入派生坏输入：整文件复制后只改 HEAD 清单最后一个字节。
  const headHeaderBuf = Buffer.alloc(HEADER_SIZE);
  {
    const handle = await open(GOOD_ARCHIVE, 'r');
    await handle.read(headHeaderBuf, 0, HEADER_SIZE, 0);
    await handle.close();
  }
  const headHeader = parseHeader(headHeaderBuf);
  if (headHeader.type !== FRAME_HEAD || headHeader.payloadLength !== HEAD_BYTES) {
    throw new Error(
      `合法归档 HEAD 异常: type=${headHeader.type} payloadLength=${headHeader.payloadLength}`,
    );
  }
  const patchAt = HEADER_SIZE + headHeader.payloadLength - 1;
  const patchHandle = await open(GOOD_ARCHIVE, 'r');
  const lastByteBuf = Buffer.alloc(1);
  await patchHandle.read(lastByteBuf, 0, 1, patchAt);
  await patchHandle.close();
  const originalLast = lastByteBuf[0]!;

  await copyFile(GOOD_ARCHIVE, BAD_ARCHIVE);
  {
    const handle = await open(BAD_ARCHIVE, 'r+');
    const buf = Buffer.alloc(1);
    await handle.read(buf, 0, 1, patchAt);
    const before = buf[0]!;
    buf[0] = before ^ 0xff;
    await handle.write(buf, 0, 1, patchAt);
    await handle.close();
  }

  const expectedSha = await hashRegion(GOOD_ARCHIVE, HEADER_SIZE, HEAD_BYTES);
  await validateRegionJson(GOOD_ARCHIVE, HEADER_SIZE, HEAD_BYTES);

  await recordAsync('合法输入的 HEAD 清单恰为 224 MiB 且流式校验为完整合法 JSON', async () => {
    if (headHeader.payloadLength !== HEAD_BYTES) {
      throw new Failures(`HEAD 长度 ${headHeader.payloadLength} != ${HEAD_BYTES}`);
    }
    if (!/^[0-9a-f]{64}$/.test(expectedSha)) {
      throw new Failures('SHA-256 计算异常');
    }
  });
  await recordAsync('坏输入与合法输入全文件仅清单末字节一处差异', async () => {
    await assertSingleByteDifference(GOOD_ARCHIVE, BAD_ARCHIVE, patchAt);
  });
  console.log(
    `  归档生成用时 ${((Date.now() - tGen) / 1000).toFixed(1)}s；清单末字节 0x${originalLast.toString(
      16,
    )} -> 0x${(originalLast ^ 0xff).toString(16)} @文件偏移 ${patchAt}；sha256=${expectedSha.slice(0, 16)}...`,
  );

  // ---------- 2. 启动唯一一个服务进程 ----------
  const tStart = Date.now();
  const server = await startServer(SERVER_DATA_DIR);
  console.log(
    `单个服务进程已启动：pid=${server.pid} ${server.baseUrl}（启动用时 ${(
      (Date.now() - tStart) /
      1000
    ).toFixed(1)}s）`,
  );

  let serverPeakKiB: number | null = null;
  try {
    const health = await fetch(`${server.baseUrl}/health`).then((r) => r.json());
    if (!health.ok) {
      throw new Failures(`/health 异常: ${JSON.stringify(health)}`);
    }

    // ---------- 3. 预置原有镜像（基线区段） ----------
    const seedUpload = await uploadJsonDefault(server.baseUrl, SEED_ARCHIVE);
    record('基线镜像上传返回 200 且基线区段 published', () => {
      if (seedUpload.status !== 200 || !seedUpload.json) {
        throw new Failures(`HTTP ${seedUpload.status}: ${seedUpload.text.slice(0, 300)}`);
      }
      const outcome = seedUpload.json.outcomes?.[0];
      if (!outcome || outcome.status !== 'published') {
        throw new Failures(`基线区段结果异常: ${JSON.stringify(seedUpload.json?.outcomes)}`);
      }
      if (outcome.segmentId !== 1) {
        throw new Failures(`基线区段 segmentId 应为 1，实际 ${outcome.segmentId}`);
      }
    });

    const seedBefore = await queryData(server.baseUrl, SEED_OFFSET, SEED_LENGTH);
    record('原有镜像内容可完整回读（8 MiB 全为 0xAB）', () => {
      checkFillBytes(seedBefore, SEED_FILL, '基线区段');
    });

    const goodBefore = await queryMetadata(server.baseUrl, GOOD_OFFSET, GOOD_LENGTH);
    record('合法输入的后续区段范围上传前为完整空洞', () => {
      if (goodBefore.frames.length !== 1 || goodBefore.frames[0]!.type !== 'hole') {
        throw new Failures(`实际帧: ${JSON.stringify(goodBefore.frames)}`);
      }
    });

    // ---------- 4. 慢速上传合法输入 + 上传期间并发查询 ----------
    const paceMs = Number(process.env.VERIFY_PACE_MS ?? 4);
    const goodUpload = await openFileWebStream(GOOD_ARCHIVE, paceMs);
    const concurrency = {
      iterations: 0,
      seedQueries: 0,
      seedDataOk: 0,
      goodHole: 0,
      goodOther: 0,
      fetchErrors: 0,
    };
    let uploadHeadersArrived = false;

    const queryLoop = (async (): Promise<void> => {
      while (!uploadHeadersArrived) {
        concurrency.iterations++;
        const seedManifest = await fetch(
          `${server.baseUrl}/range?offset=${SEED_OFFSET}&length=${SEED_LENGTH}&metadata=1`,
        )
          .then((r) => parseRdr1(r))
          .then((p) => p.manifest)
          .catch(() => null);
        if (seedManifest) {
          concurrency.seedQueries++;
          const f = seedManifest.frames[0];
          if (
            seedManifest.frames.length === 1 &&
            f?.type === 'data' &&
            f.segmentId === 1
          ) {
            concurrency.seedDataOk++;
          }
        } else {
          concurrency.fetchErrors++;
        }

        const goodManifest = await fetch(
          `${server.baseUrl}/range?offset=${GOOD_OFFSET}&length=${GOOD_LENGTH}&metadata=1`,
        )
          .then((r) => parseRdr1(r))
          .then((p) => p.manifest)
          .catch(() => null);
        if (goodManifest) {
          const f = goodManifest.frames[0];
          if (goodManifest.frames.length === 1 && f?.type === 'hole') {
            concurrency.goodHole++;
          } else {
            concurrency.goodOther++;
          }
        } else {
          concurrency.fetchErrors++;
        }
        await sleep(20);
      }
    })();

    const tGood = Date.now();
    const goodRes = await fetch(`${server.baseUrl}/archive?receipt=1`, {
      method: 'POST',
      body: goodUpload.stream,
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);
    uploadHeadersArrived = true;
    await queryLoop;

    let receipt: Rcp1Receipt | null = null;
    if (goodRes.ok) {
      receipt = await readRcp1Receipt(goodRes);
    } else {
      await goodRes.text().catch(() => '');
    }
    await goodUpload.close();
    const goodElapsed = Date.now() - tGood;

    record('合法输入上传返回 200 RCP1 回执且后续区段 published', () => {
      if (!goodRes.ok) {
        throw new Failures(`HTTP ${goodRes.status}`);
      }
      if (!receipt?.header.ok) {
        throw new Failures('回执头 ok 不为 true');
      }
      const outcome = receipt.header.outcomes?.[0];
      if (!outcome || outcome.status !== 'published') {
        throw new Failures(`合法区段结果异常: ${JSON.stringify(receipt.header.outcomes)}`);
      }
      if (outcome.offset !== GOOD_OFFSET || outcome.expandedLength !== GOOD_LENGTH) {
        throw new Failures(`合法区段范围异常: ${JSON.stringify(outcome)}`);
      }
    });

    record('上传结束前完成至少 5 次独立并发查询', () => {
      if (concurrency.seedQueries + concurrency.goodHole < MIN_CONCURRENT_QUERIES) {
        throw new Failures(`并发轮次=${concurrency.iterations}，seed 查询=${concurrency.seedQueries}`);
      }
      if (concurrency.seedQueries < MIN_CONCURRENT_QUERIES) {
        throw new Failures(`seed 范围仅完成 ${concurrency.seedQueries} 次查询`);
      }
    });
    record('大清单上传期间已发布的后续区段始终可查询（全部返回 seed data 帧）', () => {
      if (concurrency.fetchErrors > 0) {
        throw new Failures(`并发查询出现 ${concurrency.fetchErrors} 次失败`);
      }
      if (concurrency.seedDataOk !== concurrency.seedQueries) {
        throw new Failures(
          `seed 数据帧命中 ${concurrency.seedDataOk}/${concurrency.seedQueries}`,
        );
      }
    });
    record('新区段发布前的并发查询全部看到旧状态（单帧 hole，≥3 次）', () => {
      if (concurrency.goodHole < 3) {
        throw new Failures(`发布前 hole 观测仅 ${concurrency.goodHole} 次，非 hole=${concurrency.goodOther}`);
      }
    });

    record('合法清单从上传回执完整读回：长度 224 MiB 且 SHA-256 逐字节一致', () => {
      if (!receipt) {
        throw new Failures('未取得 RCP1 回执');
      }
      const h = receipt.header.manifest;
      if (h.length !== HEAD_BYTES) {
        throw new Failures(`回执头清单长度 ${h.length} != ${HEAD_BYTES}`);
      }
      if (h.sha256 !== expectedSha) {
        throw new Failures(`回执头 SHA-256 不一致: ${h.sha256} != ${expectedSha}`);
      }
      if (receipt.manifestLength !== HEAD_BYTES) {
        throw new Failures(`回执流实际读回 ${receipt.manifestLength} 字节 != ${HEAD_BYTES}`);
      }
      if (receipt.manifestSha256 !== expectedSha) {
        throw new Failures(
          `回执流 SHA-256 不一致: ${receipt.manifestSha256} != ${expectedSha}`,
        );
      }
      if (h.diskSize !== DISK_SIZE) {
        throw new Failures(`回执清单 diskSize=${h.diskSize}，期望 ${DISK_SIZE}`);
      }
    });
    console.log(
      `  合法输入对照阶段用时 ${(goodElapsed / 1000).toFixed(1)}s（节流 ${paceMs}ms/块）；` +
        `并发查询 ${concurrency.seedQueries} 轮 seed / ${concurrency.goodHole} 次发布前 hole`,
    );

    // 发布后：合法输入自带的后续区段可读且字节正确。
    const goodMetaAfter = await queryMetadata(server.baseUrl, GOOD_OFFSET, GOOD_LENGTH);
    record('合法输入的后续区段发布后整体为单帧 data（segmentId=2，原子生效）', () => {
      if (goodMetaAfter.frames.length !== 1) {
        throw new Failures(`期望单帧，实际 ${goodMetaAfter.frames.length}: ${JSON.stringify(goodMetaAfter.frames)}`);
      }
      const f = goodMetaAfter.frames[0]!;
      if (f.type !== 'data' || f.segmentId !== 2) {
        throw new Failures(`帧异常: ${JSON.stringify(f)}`);
      }
    });
    const goodBytes = await queryData(server.baseUrl, GOOD_OFFSET, 4 * MiB);
    record('合法输入后续区段回读字节正确（前 4 MiB 全为 0xCD）', () => {
      checkFillBytes(goodBytes, GOOD_FILL, 'good 区段');
    });

    // ---------- 5. 上传末字节损坏的输入：必须 400，镜像不变 ----------
    const tBad = Date.now();
    const badUpload = await openFileWebStream(BAD_ARCHIVE, 0);
    let badStatus = 0;
    let badText = '';
    let badFetchFailed: unknown = null;
    try {
      const badRes = await fetch(`${server.baseUrl}/archive`, {
        method: 'POST',
        body: badUpload.stream,
        headers: { 'content-type': 'application/x-sax1' },
        duplex: 'half',
      } as RequestInit);
      badStatus = badRes.status;
      badText = await badRes.text();
    } catch (err) {
      badFetchFailed = err;
    } finally {
      await badUpload.close();
    }
    const badElapsed = Date.now() - tBad;

    record('清单仅最后一个字节写错时上传返回 HTTP 400 格式错误', () => {
      if (badFetchFailed) {
        throw new Failures(`请求本身失败: ${String(badFetchFailed)}`);
      }
      if (badStatus !== 400) {
        throw new Failures(`期望 400，实际 ${badStatus}；响应: ${badText.slice(0, 300)}`);
      }
      let message = badText;
      try {
        message = (JSON.parse(badText) as { error?: string }).error ?? badText;
      } catch {
        /* 保留原文 */
      }
      if (!/JSON|清单|格式/i.test(message)) {
        throw new Failures(`错误信息未指明清单/JSON 格式问题: ${message.slice(0, 300)}`);
      }
    });
    console.log(`  坏输入阶段用时 ${(badElapsed / 1000).toFixed(1)}s；HTTP ${badStatus} ${badText.slice(0, 160)}`);

    // ---------- 6. 镜像保留原有内容 ----------
    const seedAfter = await queryMetadata(server.baseUrl, SEED_OFFSET, SEED_LENGTH);
    record('坏上传后镜像保留原有内容：基线区段仍为单帧 data（segmentId=1）', () => {
      if (seedAfter.frames.length !== 1) {
        throw new Failures(`实际帧: ${JSON.stringify(seedAfter.frames)}`);
      }
      const f = seedAfter.frames[0]!;
      if (f.type !== 'data' || f.segmentId !== 1) {
        throw new Failures(`基线状态异常: ${JSON.stringify(f)}`);
      }
    });
    const seedBytesAfter = await queryData(server.baseUrl, SEED_OFFSET, 4 * MiB);
    record('坏上传后原有镜像字节不变（0xAB）', () => {
      checkFillBytes(seedBytesAfter, SEED_FILL, '基线区段回读');
    });
    const goodAfterBad = await queryMetadata(server.baseUrl, GOOD_OFFSET, GOOD_LENGTH);
    record('坏上传未覆盖合法输入已发布的后续区段（仍为 data/segmentId=2）', () => {
      const f = goodAfterBad.frames[0];
      if (goodAfterBad.frames.length !== 1 || f?.type !== 'data' || f.segmentId !== 2) {
        throw new Failures(`good 状态异常: ${JSON.stringify(goodAfterBad.frames)}`);
      }
    });

    // ---------- 7. 进程峰值 RSS（运行中 /stats 先采一次） ----------
    const stats = (await fetch(`${server.baseUrl}/stats`).then((r) => r.json())) as {
      peakRssKiB: number;
      publishedSegments: number;
      corruptSegments: number;
    };
    serverPeakKiB = stats.peakRssKiB;
    record(`单服务进程处理两种输入期间峰值 RSS ≤ 192 MiB（/stats 实测 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB）`, () => {
      if (stats.peakRssKiB > RSS_LIMIT_KIB) {
        throw new Failures(`RSS 超限: ${stats.peakRssKiB} KiB`);
      }
    });
  } finally {
    const shutdownPeak = await stopServer(server);
    const peak = shutdownPeak ?? serverPeakKiB;
    record(`服务进程从启动到退出峰值 RSS ≤ 192 MiB（退出日志实测 ${peak === null ? '未知' : `${(peak / 1024).toFixed(1)} MiB`}）`, () => {
      if (peak === null) {
        throw new Failures('未采集到退出时峰值 RSS');
      }
      if (peak > RSS_LIMIT_KIB) {
        throw new Failures(`退出峰值 RSS 超限: ${peak} KiB`);
      }
    });
  }

  const elapsedMs = Date.now() - t0;
  record(`两种输入对照在 80 秒内跑完（实测 ${(elapsedMs / 1000).toFixed(1)}s）`, () => {
    if (elapsedMs > TIME_LIMIT_MS) {
      throw new Failures(`用时 ${(elapsedMs / 1000).toFixed(1)}s 超过 80s 上限`);
    }
  });

  const allOk = printChecks(checks, elapsedMs);
  if (!allOk) {
    console.error('\nverify-head 验收未通过。');
    process.exit(1);
  }
  console.log('\n全部对照检查通过。复现命令：npm run verify');
}

/** 普通 JSON 回执上传（基线 seed 使用）。 */
async function uploadJsonDefault(
  baseUrl: string,
  path: string,
): Promise<{ status: number; json: { outcomes?: Array<{ segmentId: number; status: string }> } | null; text: string }> {
  const upload = await openFileWebStream(path, 0);
  try {
    const res = await fetch(`${baseUrl}/archive`, {
      method: 'POST',
      body: upload.stream,
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);
    const text = await res.text();
    let json: { outcomes?: Array<{ segmentId: number; status: string }> } | null = null;
    try {
      json = JSON.parse(text) as typeof json;
    } catch {
      json = null;
    }
    return { status: res.status, json, text };
  } finally {
    await upload.close();
  }
}

main().catch((err) => {
  console.error('verify-head 运行失败：', err);
  process.exit(1);
});
