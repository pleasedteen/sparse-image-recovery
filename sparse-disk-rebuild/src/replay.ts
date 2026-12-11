/**
 * 重放验收器：两条命令内完成“合法 224 MiB 来源清单 / 清单末尾括号不配对”
 * 两轮对照，每轮都是独立的全新服务进程（独立 dataDir）。
 *
 * 第一轮（合法清单）：
 *   1. 上传前声明范围为空洞；
 *   2. 一路慢速上传（HEAD 清单约 224 MiB），另一路并发反复读盘查询——所有
 *      在发布前完成的查询都看到更新前的完整状态（单帧 hole），证明清单尚未
 *      收完时即可独立读盘；
 *   3. 上传回执须完整返回 HEAD 中的元数据（逐字节比对清单区段）；
 *   4. 发布后校验数据帧字节、空洞与跨界范围；
 *   5. 再上传一个小补丁区段，验证后续有效区段照常覆盖磁盘。
 *
 * 第二轮（末尾括号不配对）：
 *   1. 先用一个有效小补丁区段在磁盘上留下真实字节；
 *   2. 上传清单末尾才出现不配对括号的 224 MiB 归档，期间并发读盘须始终看到
 *      既有字节与空洞；
 *   3. 上传须返回 HTTP 400；
 *   4. 磁盘保留上传前的字节与空洞（前后元数据快照逐帧相等、补丁字节不变）。
 *
 * 服务进程峰值 RSS 取自其自身 process.resourceUsage().maxRSS（KiB），
 * 每轮都必须 ≤ 192 MiB。
 */

import { spawn, ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { open, mkdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { BLOCK_SIZE, patternByte } from './format.js';

const MiB = 1024 * 1024;
const DISK_SIZE = 512 * MiB;
const SEG_OFFSET = 64 * MiB;
const SEG_LENGTH = 288 * MiB;
const PATCH_OFFSET = SEG_OFFSET + 16 * MiB;
const PATCH_LENGTH = 8 * MiB;
/** 两轮均使用约 224 MiB 的 HEAD 来源清单，验证大清单的流式处理。 */
const HEAD_PAD = 224 * MiB;
const RSS_LIMIT_KIB = 192 * 1024;
const HEADER_SIZE = 64;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

interface DataFrameMeta {
  type: 'hole' | 'corrupt' | 'data';
  offset: number;
  length: number;
  segmentId?: number;
}

interface QueryResult {
  frames: DataFrameMeta[];
  /** 每个 data 帧对应一份完整字节（仅 metadataOnly=false 时存在） */
  payloads: Buffer[];
}

interface UploadResult {
  status: number;
  summary: unknown | null;
  concurrentQueries: number;
  preStateQueries: number;
  nonPreStateQueries: number;
  /** HEAD 清单区段与归档原始字节逐字节一致 */
  headMatches: boolean;
  receiptContentLengthOk: boolean;
  eofReceived: boolean | null;
}

class Failures extends Error {}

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

async function generateArchives(workDir: string): Promise<{
  good: string;
  badUnbalanced: string;
  patch: string;
}> {
  const dist = join(process.cwd(), 'dist');
  const gen = join(dist, 'generate.js');
  const good = join(workDir, 'good.sax1');
  const badUnbalanced = join(workDir, 'bad-unbalanced.sax1');
  const patch = join(workDir, 'patch.sax1');
  const common = ['--disk-size', String(DISK_SIZE), '--gzip-level', '1'];
  const seg = `${SEG_OFFSET}:${SEG_LENGTH}:pattern`;
  const headPad = ['--head-pad', String(HEAD_PAD)];
  await Promise.all([
    runNode(gen, [...common, ...headPad, '--out', good, '--seg', seg], workDir),
    runNode(
      gen,
      [...common, ...headPad, '--head-unbalanced', '--out', badUnbalanced, '--seg', seg],
      workDir,
    ),
    runNode(
      gen,
      [...common, '--out', patch, '--seg', `${PATCH_OFFSET}:${PATCH_LENGTH}:fill:171`],
      workDir,
    ),
  ]);
  return { good, badUnbalanced, patch };
}

/** 读取归档开头的 HEAD 帧头，返回其载荷字节数。 */
async function readArchiveHeadLength(archivePath: string): Promise<number> {
  const handle = await open(archivePath, 'r');
  try {
    const hdr = Buffer.alloc(HEADER_SIZE);
    const { bytesRead } = await handle.read(hdr, 0, HEADER_SIZE, 0);
    if (bytesRead !== HEADER_SIZE) {
      throw new Error('归档过短，缺少 HEAD 帧头');
    }
    return Number(hdr.readBigUInt64LE(24));
  } finally {
    await handle.close();
  }
}

async function hashArchiveHead(archivePath: string, headLength: number): Promise<string> {
  const hash = createHash('sha256');
  if (headLength === 0) {
    return hash.digest('hex');
  }
  const stream = createReadStream(archivePath, {
    start: HEADER_SIZE,
    end: HEADER_SIZE + headLength - 1,
    highWaterMark: 128 * 1024,
  });
  for await (const chunk of stream) {
    hash.update(chunk as Buffer);
  }
  return hash.digest('hex');
}

/**
 * 以流方式消费上传回执，避免把数百 MiB 回执整体缓存进验收器内存：
 *   { "head": <HEAD 原始字节>, "outcomes": [...], "eofReceived": bool }
 * 其中 `<HEAD 原始字节>` 必须与归档 HEAD 载荷逐字节相同。
 */
async function consumeReceipt(
  response: Response,
  archivePath: string,
): Promise<{
  headMatches: boolean;
  contentLengthOk: boolean;
  eofReceived: boolean | null;
  summary: unknown | null;
}> {
  const headLength = await readArchiveHeadLength(archivePath);
  const expectedHeadHash = await hashArchiveHead(archivePath, headLength);
  const prefix = Buffer.from('{"head":', 'utf8');
  const body = response.body;
  if (!body) {
    return { headMatches: false, contentLengthOk: false, eofReceived: null, summary: null };
  }

  const headHash = createHash('sha256');
  const suffixParts: Buffer[] = [];
  let prefixOk = true;
  let total = 0;
  const bodyIter = (body as unknown as AsyncIterable<Uint8Array>)[Symbol.asyncIterator]();
  for (;;) {
    const step = await bodyIter.next();
    if (step.done) {
      break;
    }
    const chunk = Buffer.from(step.value);
    total += chunk.length;
    let pos = 0;
    while (pos < chunk.length) {
      const abs = total - chunk.length + pos;
      if (abs < prefix.length) {
        const n = Math.min(prefix.length - abs, chunk.length - pos);
        if (prefixOk && !chunk.subarray(pos, pos + n).equals(prefix.subarray(abs, abs + n))) {
          prefixOk = false;
        }
        pos += n;
      } else if (abs < prefix.length + headLength) {
        const n = Math.min(prefix.length + headLength - abs, chunk.length - pos);
        headHash.update(chunk.subarray(pos, pos + n));
        pos += n;
      } else {
        suffixParts.push(chunk.subarray(pos));
        pos = chunk.length;
      }
    }
  }

  const suffix = Buffer.concat(suffixParts).toString('utf8');
  let parsed: { outcomes: unknown[]; eofReceived: boolean } | null = null;
  try {
    // suffix 形如 ,"outcomes":[...],"eofReceived":true}，拼上前缀即为合法 JSON
    parsed = JSON.parse(`{"head":0${suffix}`) as {
      outcomes: unknown[];
      eofReceived: boolean;
    };
  } catch {
    parsed = null;
  }
  const headMatches = prefixOk && headHash.digest('hex') === expectedHeadHash;
  const declared = Number(response.headers.get('content-length'));
  const contentLengthOk = Number.isFinite(declared) && declared === total;
  return {
    headMatches,
    contentLengthOk,
    eofReceived: parsed?.eofReceived ?? null,
    summary: parsed,
  };
}

/**
 * 慢速上传归档，同时不断调用 probe 读盘。probe 返回 true 表示仍观察到
 * 上传前的磁盘状态。计数 concurrentQueries（上传结束前完成的查询）与
 * preStateQueries（其中看到上传前状态的查询）。
 */
async function uploadWithPacing(
  baseUrl: string,
  filePath: string,
  probe: () => Promise<boolean>,
): Promise<UploadResult> {
  const handle = await open(filePath, 'r');
  const nodeReadable = handle.createReadStream({ highWaterMark: 256 * 1024 });
  const nodeIter = nodeReadable[Symbol.asyncIterator]();
  let uploadDone = false;
  let preStateQueries = 0;
  let concurrentQueries = 0;
  let nonPreStateQueries = 0;

  // 轻微节流（每个数据块暂停 1ms），给并发查询留出明确窗口
  const webStream = new ReadableStream<Uint8Array>({
    async pull(controller) {
      const { value, done } = await nodeIter.next();
      if (done) {
        controller.close();
        return;
      }
      await new Promise((r) => setTimeout(r, 1));
      controller.enqueue(value);
    },
    cancel() {
      nodeReadable.destroy();
      return handle.close();
    },
  });
  nodeReadable.on('error', (err) => {
    if (!uploadDone) {
      console.error('上传流错误：', err);
    }
  });

  const uploadPromise = fetch(`${baseUrl}/archive`, {
    method: 'POST',
    body: webStream,
    headers: { 'content-type': 'application/x-sax1' },
    duplex: 'half',
  } as RequestInit);

  const queryLoop = (async () => {
    while (!uploadDone) {
      const stillPreState = await probe().catch(() => null);
      if (stillPreState === null) {
        return;
      }
      concurrentQueries++;
      if (stillPreState) {
        preStateQueries++;
      } else {
        nonPreStateQueries++;
      }
      await sleep(10);
    }
  })();

  const response = await uploadPromise;
  uploadDone = true;
  await queryLoop;
  await handle.close();

  const status = response.status;
  if (status !== 200 && status !== 400) {
    const text = await response.text();
    throw new Error(`上传返回意外状态 HTTP ${status}: ${text.slice(0, 200)}`);
  }
  const receipt =
    status === 200
      ? await consumeReceipt(response, filePath)
      : // 非 200：立即取消响应体，避免 undici 在后台把整个响应缓冲进内存
        (await response.body?.cancel().catch(() => undefined),
        { headMatches: false, contentLengthOk: false, eofReceived: null, summary: null });
  return {
    status,
    summary: receipt.summary,
    concurrentQueries,
    preStateQueries,
    nonPreStateQueries,
    headMatches: receipt.headMatches,
    receiptContentLengthOk: receipt.contentLengthOk,
    eofReceived: receipt.eofReceived,
  };
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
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

function checkBlockPattern(buf: Buffer, diskOffset: number, baseBlock: number): void {
  for (let i = 0; i < buf.length; i += 512) {
    const expected = patternByte(baseBlock + Math.floor(i / BLOCK_SIZE), i % BLOCK_SIZE);
    if (buf[i] !== expected) {
      throw new Failures(
        `偏移 ${diskOffset + i} 字节不匹配：期望 ${expected}，实际 ${buf[i]}`,
      );
    }
  }
}

function checkBlockFill(buf: Buffer, fill: number, diskOffset: number): void {
  for (let i = 0; i < buf.length; i += 4096) {
    if (buf[i] !== fill) {
      throw new Failures(
        `偏移 ${diskOffset + i} 填充不匹配：期望 ${fill}，实际 ${buf[i]}`,
      );
    }
  }
}

function assertFramesContiguous(frames: DataFrameMeta[], offset: number, length: number): void {
  let cursor = offset;
  for (const f of frames) {
    if (f.offset !== cursor) {
      throw new Failures(`帧偏移不连续：期望 ${cursor}，实际 ${f.offset}`);
    }
    if (f.length % BLOCK_SIZE !== 0) {
      throw new Failures('帧长度不是块对齐');
    }
    cursor += f.length;
  }
  if (cursor !== offset + length) {
    throw new Failures('帧总长度与查询范围不符');
  }
}

async function uploadFile(baseUrl: string, filePath: string): Promise<Response> {
  return fetch(`${baseUrl}/archive`, {
    method: 'POST',
    body: await fileToWebStream(filePath),
    headers: { 'content-type': 'application/x-sax1' },
    duplex: 'half',
  } as RequestInit);
}

async function startServer(
  projectDir: string,
  dataDir: string,
): Promise<{ child: ChildProcess; baseUrl: string; peakRss: () => number | null }> {
  return new Promise((resolve, reject) => {
    // 固定 V8 老生代上限，避免堆自动扩张推高 RSS（可用 SERVER_OLD_SPACE_MB 覆盖）
    const oldSpaceMb = Number(process.env.SERVER_OLD_SPACE_MB ?? 96);
    const child = spawn(
      nodeBin(),
      [
        `--max-old-space-size=${oldSpaceMb}`,
        join(projectDir, 'dist', 'server.js'),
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

async function runRound(
  projectDir: string,
  roundName: string,
  archivePath: string,
  patchPath: string,
  expectSuccess: boolean,
  workDir: string,
): Promise<CheckResult[]> {
  const dataDir = join(workDir, roundName, 'data');
  await mkdir(join(workDir, roundName), { recursive: true });
  const server = await startServer(projectDir, dataDir);
  const baseUrl = server.baseUrl;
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
    // 第二轮先放置一个有效补丁区段，制造需要保留的真实字节
    if (!expectSuccess) {
      const patchResp = await uploadFile(baseUrl, patchPath);
      if (!patchResp.ok) {
        throw new Failures(`预置补丁上传失败: ${await patchResp.text()}`);
      }
      await patchResp.arrayBuffer();
    }

    const before = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);

    // 上传前的状态：第一轮为整段空洞；第二轮为“空洞 + 补丁数据 + 空洞”
    const preStateHolds = async (): Promise<boolean> => {
      const probe = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);
      if (!expectSuccess) {
        // 需同时证明补丁字节仍可读
        const patchProbe = await query(baseUrl, PATCH_OFFSET, 4 * BLOCK_SIZE, true);
        if (!(patchProbe.frames.length === 1 && patchProbe.frames[0]!.type === 'data')) {
          return false;
        }
      }
      return JSON.stringify(probe.frames) === JSON.stringify(before.frames);
    };

    record(
      expectSuccess ? '上传前声明范围为完整空洞' : '预置补丁后，声明范围状态稳定可读',
      () => {
        if (expectSuccess) {
          if (before.frames.length !== 1 || before.frames[0]!.type !== 'hole') {
            throw new Failures(`实际帧: ${JSON.stringify(before.frames)}`);
          }
        } else {
          // 应为 hole + data(补丁) + hole 三段，且补丁范围恰好为 data
          const dataFrames = before.frames.filter((f) => f.type === 'data');
          if (dataFrames.length !== 1 || dataFrames[0]!.offset !== PATCH_OFFSET) {
            throw new Failures(`补丁状态异常: ${JSON.stringify(before.frames)}`);
          }
        }
      },
    );

    // 慢速上传，期间并发读盘
    const upload = await uploadWithPacing(baseUrl, archivePath, preStateHolds);

    record('清单尚未收完时即可独立读盘（上传期间完成 ≥3 次查询）', () => {
      if (upload.concurrentQueries < 3) {
        throw new Failures(`上传期间仅完成 ${upload.concurrentQueries} 次查询`);
      }
    });
    if (expectSuccess) {
      // 发布发生在响应返回之前，因此个别查询可能在发布后完成并看到新状态；
      // 关键是在上传结束前有若干查询已看到完整的上传前状态。
      record('上传结束前多次查询看到上传前状态（单帧 hole）', () => {
        if (upload.preStateQueries < 3) {
          throw new Failures(`仅 ${upload.preStateQueries} 次查询看到上传前状态`);
        }
      });
    } else {
      // 第二轮磁盘不会变化：任何一次查询都不得看到上传前以外的状态。
      record('上传期间所有查询看到上传前状态（字节与空洞未变）', () => {
        if (upload.nonPreStateQueries !== 0) {
          throw new Failures(
            `${upload.nonPreStateQueries} 次查询观察到非上传前状态（共 ${upload.concurrentQueries} 次）`,
          );
        }
        if (upload.preStateQueries < 3) {
          throw new Failures(`仅 ${upload.preStateQueries} 次查询看到上传前状态`);
        }
      });
    }

    if (expectSuccess) {
      record('合法清单上传返回 HTTP 200', () => {
        if (upload.status !== 200) {
          throw new Failures(`状态码 ${upload.status}`);
        }
      });
      record('上传回执逐字节完整返回 HEAD 元数据', () => {
        if (!upload.headMatches) {
          throw new Failures('回执中的 head 与归档 HEAD 载荷不一致');
        }
        if (!upload.receiptContentLengthOk) {
          throw new Failures('回执 content-length 与实际字节数不一致');
        }
      });
      record('回执 outcomes 报告区段 published 且 eofReceived', () => {
        const summary = upload.summary as {
          outcomes?: Array<{ status: string }>;
          eofReceived?: boolean;
        } | null;
        const outcome = summary?.outcomes?.[0];
        if (!outcome || outcome.status !== 'published') {
          throw new Failures(`回执异常: ${JSON.stringify(summary)?.slice(0, 200)}`);
        }
        if (summary?.eofReceived !== true || upload.eofReceived !== true) {
          throw new Failures('回执未报告 EOFA');
        }
      });

      // 发布后的元数据与字节
      const after = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);
      record('完整区段声明范围整体为单帧 data（原子发布）', () => {
        assertFramesContiguous(after.frames, SEG_OFFSET, SEG_LENGTH);
        if (after.frames.length !== 1 || after.frames[0]!.type !== 'data') {
          throw new Failures(`帧结构异常: ${JSON.stringify(after.frames)}`);
        }
      });
      const cross = await query(baseUrl, SEG_OFFSET - 4 * BLOCK_SIZE, 8 * BLOCK_SIZE, true);
      record('范围之外保持空洞，跨界查询帧边界正确', () => {
        assertFramesContiguous(cross.frames, SEG_OFFSET - 4 * BLOCK_SIZE, 8 * BLOCK_SIZE);
        if (cross.frames[0]!.type !== 'hole' || cross.frames[0]!.length !== 4 * BLOCK_SIZE) {
          throw new Failures(`跨界前段异常: ${JSON.stringify(cross.frames[0])}`);
        }
        if (cross.frames[1]!.type !== 'data') {
          throw new Failures(`跨界后段异常: ${JSON.stringify(cross.frames[1])}`);
        }
      });
      const dataRes = await query(baseUrl, SEG_OFFSET, 32 * MiB);
      record('好区段回读字节与声明模式一致（抽样逐块校验）', () => {
        if (dataRes.frames.length !== 1 || dataRes.payloads.length !== 1) {
          throw new Failures('数据响应帧结构异常');
        }
        const payload = dataRes.payloads[0]!;
        if (payload.length !== 32 * MiB) {
          throw new Failures(`数据长度异常: ${payload.length}`);
        }
        checkBlockPattern(payload, SEG_OFFSET, SEG_OFFSET / BLOCK_SIZE);
      });
      const tail = await query(baseUrl, SEG_OFFSET + SEG_LENGTH, 4 * BLOCK_SIZE, true);
      record('区段之后的磁盘位置仍是空洞', () => {
        if (tail.frames.length !== 1 || tail.frames[0]!.type !== 'hole') {
          throw new Failures(`尾部状态异常: ${JSON.stringify(tail.frames)}`);
        }
      });

      // 后续有效区段照常覆盖磁盘
      const patchResp = await uploadFile(baseUrl, patchPath);
      if (!patchResp.ok) {
        throw new Failures(`补丁上传失败: ${await patchResp.text()}`);
      }
      await patchResp.arrayBuffer();
      const patchMeta = await query(baseUrl, PATCH_OFFSET, PATCH_LENGTH, true);
      record('后续有效区段发布成功并覆盖补丁范围', () => {
        if (patchMeta.frames.length !== 1 || patchMeta.frames[0]!.type !== 'data') {
          throw new Failures(`补丁范围状态异常: ${JSON.stringify(patchMeta.frames)}`);
        }
      });
      const patchData = await query(baseUrl, PATCH_OFFSET, 4 * BLOCK_SIZE);
      record('补丁字节回读正确（fill=0xAB）', () => {
        checkBlockFill(patchData.payloads[0]!, 0xab, PATCH_OFFSET);
      });
    } else {
      record('清单末尾括号不配对时上传返回 HTTP 400', () => {
        if (upload.status !== 400) {
          throw new Failures(`状态码 ${upload.status}`);
        }
      });
      const after = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);
      record('失败上传未改变磁盘状态（字节与空洞保留）', () => {
        if (JSON.stringify(after.frames) !== JSON.stringify(before.frames)) {
          throw new Failures(
            `上传前 ${JSON.stringify(before.frames)}，上传后 ${JSON.stringify(after.frames)}`,
          );
        }
      });
      const patchData = await query(baseUrl, PATCH_OFFSET, 4 * BLOCK_SIZE);
      record('失败上传后既有补丁字节仍可读且未变', () => {
        if (patchData.frames.length !== 1 || patchData.frames[0]!.type !== 'data') {
          throw new Failures(`补丁范围状态异常: ${JSON.stringify(patchData.frames)}`);
        }
        checkBlockFill(patchData.payloads[0]!, 0xab, PATCH_OFFSET);
      });
      const untouched = await query(baseUrl, SEG_OFFSET, 4 * BLOCK_SIZE, true);
      record('失败上传后声明范围起始处仍是空洞', () => {
        if (untouched.frames.length !== 1 || untouched.frames[0]!.type !== 'hole') {
          throw new Failures(`状态异常: ${JSON.stringify(untouched.frames)}`);
        }
      });
    }

    // 峰值 RSS 在服务退出后统一检查（见下方），确保覆盖“启动到退出”全程。
  } finally {
    await stopServer(server);
  }
  // 服务已退出：读取其 shutdown 事件中报告的最终峰值（VmHWM 单调递增，
  // 退出时的值即“启动到退出”的峰值）。
  const peakAtExit = server.peakRss();
  record(
    peakAtExit === null
      ? '峰值 RSS ≤ 192 MiB（实测值缺失）'
      : `峰值 RSS ≤ 192 MiB（实测 ${(peakAtExit / 1024).toFixed(1)} MiB）`,
    () => {
      if (peakAtExit === null) {
        throw new Failures('未取得服务退出时的峰值 RSS');
      }
      if (peakAtExit > RSS_LIMIT_KIB) {
        throw new Failures(`峰值 RSS 超限: ${peakAtExit} KiB`);
      }
    },
  );
  return checks;
}

async function fileToWebStream(path: string): Promise<ReadableStream<Uint8Array>> {
  const handle = await open(path, 'r');
  const nodeStream = handle.createReadStream({ highWaterMark: 256 * 1024 });
  const iter = nodeStream[Symbol.asyncIterator]();
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      const { value, done } = await iter.next();
      if (done) {
        await handle.close();
        controller.close();
        return;
      }
      controller.enqueue(value);
    },
    cancel() {
      nodeStream.destroy();
      return handle.close();
    },
  });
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
  const projectDir = process.cwd();
  const workDir = join(projectDir, 'replay-work');
  await rm(workDir, { recursive: true, force: true });
  await mkdir(workDir, { recursive: true });

  console.log('生成归档（good / bad-unbalanced / patch，HEAD 清单约 224 MiB）...');
  const archives = await generateArchives(workDir);
  console.log(`  good          : ${archives.good}`);
  console.log(`  bad-unbalanced: ${archives.badUnbalanced}`);
  console.log(`  patch         : ${archives.patch}`);

  const rounds: Array<{
    dir: string;
    label: string;
    archive: string;
    expectSuccess: boolean;
  }> = [
    {
      dir: 'round-1-good',
      label: '第一轮：合法 224 MiB 来源清单 + 288 MiB 区段',
      archive: archives.good,
      expectSuccess: true,
    },
    {
      dir: 'round-2-unbalanced',
      label: '第二轮：清单末尾括号不配对（HTTP 400，磁盘保留）',
      archive: archives.badUnbalanced,
      expectSuccess: false,
    },
  ];

  const t0 = Date.now();
  let allOk = true;
  let prev = t0;
  for (const r of rounds) {
    const checks = await runRound(
      projectDir,
      r.dir,
      r.archive,
      archives.patch,
      r.expectSuccess,
      workDir,
    );
    const now = Date.now();
    allOk = printChecks(`${r.label}（用时 ${((now - prev) / 1000).toFixed(1)}s）`, checks) && allOk;
    prev = now;
  }
  const t1 = Date.now();
  console.log(`\n两轮总用时（不含 npm install）：${((t1 - t0) / 1000).toFixed(1)}s`);

  if (!allOk) {
    process.exit(1);
  }
  console.log('\n全部验收检查通过。');
}

main().catch((err) => {
  console.error('重放失败：', err);
  process.exit(1);
});
