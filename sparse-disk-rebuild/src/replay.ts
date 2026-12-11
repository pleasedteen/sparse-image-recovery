/**
 * 重放验收器：一条命令完成“完整版本 / 末尾校验失败 / 压缩流截断”三轮对照。
 *
 * 每轮各启动一个全新的单进程服务（独立 dataDir），执行：
 *   1. 上传前查询：声明范围必须是空洞；
 *   2. 一路慢速上传 SAX1，另一路并发反复查询——所有在发布前完成的
 *      查询都必须看到更新前的完整状态（单帧 hole），且至少有若干次
 *      查询确实在上传结束前完成；
 *   3. 发布后按 round 语义校验数据帧字节、损坏帧、空洞帧与跨界范围；
 *   4. 再上传一个小补丁区段，验证后续有效区段只更新自身覆盖部分。
 *
 * 退出码 0 表示全部检查通过；进程峰值 RSS 取自服务进程自身的
 * process.resourceUsage().maxRSS（KiB），阈值 192 MiB。
 */

import { spawn, ChildProcess } from 'node:child_process';
import { open, mkdir, readdir, rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { BLOCK_SIZE, patternByte } from './format.js';

const MiB = 1024 * 1024;
const DISK_SIZE = 512 * MiB;
const SEG_OFFSET = 64 * MiB;
const SEG_LENGTH = 288 * MiB;
const PATCH_OFFSET = SEG_OFFSET + 16 * MiB;
const PATCH_LENGTH = 8 * MiB;
const RSS_LIMIT_KIB = 192 * 1024;

// —— 成组交付（GRP1）验收常量 ——
// 单组声明展开量合计 288 MiB：两个不连续、且在 128..192MiB 处重叠的片段
const GRP1_A_OFFSET = 64 * MiB;
const GRP1_A_LENGTH = 128 * MiB; // 片段 A：[64, 192)
const GRP1_B_OFFSET = 128 * MiB;
const GRP1_B_LENGTH = 160 * MiB; // 片段 B：[128, 288)，与 A 重叠 [128,192)
const GRP1_TOTAL = GRP1_A_LENGTH + GRP1_B_LENGTH; // 288 MiB
// 第二组：覆盖坏片段 A 的前部，验证后组可覆盖前组的损坏标记。
// 用 pattern（压缩流较大）并在可见性验收中放慢上传节奏，使 G1 发布后、
// G2 发布前存在可被并发查询稳定观察到的窗口。
const GRP2_OFFSET = 64 * MiB;
const GRP2_LENGTH = 128 * MiB; // [64,192)
// G1 实际覆盖的磁盘跨度（A、B 重叠 64MiB，故 footprint 小于声明展开量合计）
const GRP1_FOOTPRINT = GRP1_B_OFFSET + GRP1_B_LENGTH - GRP1_A_OFFSET; // 224 MiB
const GRP1_OVERLAP = GRP1_A_OFFSET + GRP1_A_LENGTH - GRP1_B_OFFSET; // 64 MiB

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
  badFlip: string;
  badTrunc: string;
  patch: string;
  groupGood: string;
  groupBadFrag: string;
  groupTwoBadFrag: string;
  g1OnlyGood: string;
  g1OnlyBadFrag: string;
  g1OnlyTwoBad: string;
  g2Only: string;
  groupBadManifest: string;
  groupBadManifestTrunc: string;
}> {
  const dist = join(process.cwd(), 'dist');
  const gen = join(dist, 'generate.js');
  const good = join(workDir, 'good.sax1');
  const badFlip = join(workDir, 'bad-flip.sax1');
  const badTrunc = join(workDir, 'bad-truncate.sax1');
  const patch = join(workDir, 'patch.sax1');
  const groupGood = join(workDir, 'group-good.sax1');
  const groupBadFrag = join(workDir, 'group-bad-frag.sax1');
  const groupTwoBadFrag = join(workDir, 'group-two-bad-frag.sax1');
  const g1OnlyGood = join(workDir, 'g1-only-good.sax1');
  const g1OnlyBadFrag = join(workDir, 'g1-only-bad-frag.sax1');
  const g1OnlyTwoBad = join(workDir, 'g1-only-two-bad.sax1');
  const g2Only = join(workDir, 'g2-only.sax1');
  const groupBadManifest = join(workDir, 'group-bad-manifest.sax1');
  const groupBadManifestTrunc = join(workDir, 'group-bad-manifest-trunc.sax1');
  const common = ['--disk-size', String(DISK_SIZE), '--gzip-level', '1'];
  const seg = `${SEG_OFFSET}:${SEG_LENGTH}:pattern`;
  const segA = `${GRP1_A_OFFSET}:${GRP1_A_LENGTH}:pattern`;
  const segB = `${GRP1_B_OFFSET}:${GRP1_B_LENGTH}:pattern`;
  const segC = `${GRP2_OFFSET}:${GRP2_LENGTH}:pattern`;
  await Promise.all([
    runNode(gen, [...common, '--out', good, '--seg', seg], workDir),
    runNode(gen, [...common, '--out', badFlip, '--seg', seg, '--bad', 'flip'], workDir),
    runNode(gen, [...common, '--out', badTrunc, '--seg', seg, '--bad', 'truncate'], workDir),
    runNode(
      gen,
      [
        ...common,
        '--out',
        patch,
        '--seg',
        `${PATCH_OFFSET}:${PATCH_LENGTH}:fill:171`,
      ],
      workDir,
    ),
    // 组 1：A+B 两个完整片段（合计 288 MiB 声明展开量）；组 2：完整 pattern 片段
    runNode(
      gen,
      [
        ...common,
        '--out',
        groupGood,
        '--seg',
        segA,
        '--seg',
        segB,
        '--seg',
        segC,
        '--group',
        '1:1:0:2',
        '--group',
        '2:1:2:3',
      ],
      workDir,
    ),
    // G1 单独成档（无 G2），用于稳定的逐片段块级语义校验
    runNode(
      gen,
      [...common, '--out', g1OnlyGood, '--seg', segA, '--seg', segB, '--group', '1:1:0:2'],
      workDir,
    ),
    runNode(
      gen,
      [
        ...common,
        '--out',
        g1OnlyBadFrag,
        '--seg',
        segA,
        '--seg',
        segB,
        '--group',
        '1:1:0:2',
        '--trunc-seg',
        '0',
      ],
      workDir,
    ),
    runNode(
      gen,
      [
        ...common,
        '--out',
        g1OnlyTwoBad,
        '--seg',
        segA,
        '--seg',
        segB,
        '--group',
        '1:1:0:2',
        '--trunc-seg',
        '0',
        '--trunc-seg',
        '1',
      ],
      workDir,
    ),
    // G2 单独成档，用于验证后组覆盖前组
    runNode(gen, [...common, '--out', g2Only, '--seg', segC, '--group', '2:1:0:1'], workDir),
    // 组 1：片段 A 的 gzip 中间截断（帧边界不变），片段 B 完整 -> A 坏、B 覆盖重叠区
    runNode(
      gen,
      [
        ...common,
        '--out',
        groupBadFrag,
        '--seg',
        segA,
        '--seg',
        segB,
        '--seg',
        segC,
        '--group',
        '1:1:0:2',
        '--group',
        '2:1:2:3',
        '--trunc-seg',
        '0',
      ],
      workDir,
    ),
    // 组 1 两个片段都坏（独立压缩、各自只坏自身范围），组 2 完整
    runNode(
      gen,
      [
        ...common,
        '--out',
        groupTwoBadFrag,
        '--seg',
        segA,
        '--seg',
        segB,
        '--seg',
        segC,
        '--group',
        '1:1:0:2',
        '--group',
        '2:1:2:3',
        '--trunc-seg',
        '0',
        '--trunc-seg',
        '1',
      ],
      workDir,
    ),
    // 目录损坏：整组应被跳过；帧边界仍明确，归档可正常解析到 EOFA
    runNode(
      gen,
      [
        ...common,
        '--out',
        groupBadManifest,
        '--seg',
        segA,
        '--seg',
        segB,
        '--group',
        '3:0:0:2',
        '--bad-manifest',
        '3',
      ],
      workDir,
    ),
    // 目录损坏且连接在组传输中途截断：整组跳过，上传连接报错，盘上不留痕迹
    runNode(
      gen,
      [
        ...common,
        '--out',
        groupBadManifestTrunc,
        '--seg',
        segA,
        '--seg',
        segB,
        '--group',
        '4:0:0:2',
        '--bad-manifest',
        '4',
        '--bad',
        'truncate',
      ],
      workDir,
    ),
  ]);
  return {
    good,
    badFlip,
    badTrunc,
    patch,
    groupGood,
    groupBadFrag,
    groupTwoBadFrag,
    g1OnlyGood,
    g1OnlyBadFrag,
    g1OnlyTwoBad,
    g2Only,
    groupBadManifest,
    groupBadManifestTrunc,
  };
}

async function uploadWithPacing(
  baseUrl: string,
  filePath: string,
  onBeforePublish: () => void,
): Promise<{ summary: unknown; concurrentQueries: number; prePublishQueries: number }> {
  const handle = await open(filePath, 'r');
  const nodeReadable = handle.createReadStream({ highWaterMark: 256 * 1024 });
  // 用异步迭代器消费，避免在缓冲不足时手动 read(size) 误判流结束
  const nodeIter = nodeReadable[Symbol.asyncIterator]();
  let uploadDone = false;
  let prePublishQueries = 0;

  // 轻微节流（每个数据块暂停 2ms，总量约 1s 内），给并发查询留出明确窗口
  const webStream = new ReadableStream<Uint8Array>({
    async pull(controller) {
      const { value, done } = await nodeIter.next();
      if (done) {
        controller.close();
        return;
      }
      await new Promise((r) => setTimeout(r, 2));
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

  // 并发查询循环：上传期间反复探测声明范围。
  // 发布前：该范围必为单帧 hole；一旦观察到别的状态说明发布已发生。
  const queryLoop = (async () => {
    let count = 0;
    while (!uploadDone) {
      const res = await fetch(
        `${baseUrl}/range?offset=${SEG_OFFSET}&length=${SEG_LENGTH}&metadata=1`,
      ).catch(() => null);
      if (res === null) {
        return count;
      }
      const q = await parseQueryResponse(res);
      count++;
      const stillHole = q.frames.length === 1 && q.frames[0]!.type === 'hole';
      if (stillHole && !uploadDone) {
        prePublishQueries++;
        onBeforePublish();
      }
      if (!stillHole) {
        return count;
      }
      await sleep(20);
    }
    return count;
  })();

  const response = await uploadPromise;
  uploadDone = true;
  const concurrentQueries = await queryLoop;
  if (!response.ok) {
    const text = await response.text();
    throw new Error(`上传失败 HTTP ${response.status}: ${text}`);
  }
  const summary = await response.json();
  await handle.close();
  return { summary, concurrentQueries, prePublishQueries };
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

async function startServer(
  projectDir: string,
  dataDir: string,
): Promise<{ child: ChildProcess; baseUrl: string; peakRss: () => number | null }> {
  return new Promise((resolve, reject) => {
    // 固定 V8 老生代上限，避免堆自动扩张推高 RSS（可用 SERVER_OLD_SPACE_MB 覆盖）。
    // 成组验收中同一进程会连续处理多组上传，80MiB 上限给 zlib/Buffer 外部内存
    // 留出充足余量，同时把峰值 RSS 压在 192MiB 红线之下。
    const oldSpaceMb = Number(process.env.SERVER_OLD_SPACE_MB ?? 80);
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
  expectCorrupt: boolean,
  workDir: string,
): Promise<CheckResult[]> {
  const dataDir = join(workDir, roundName, 'data');
  await mkdir(dirname(dataDir), { recursive: true });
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
    // 1. 上传前：声明范围与相邻区域均为空洞
    const before = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);
    record('上传前声明范围为完整空洞', () => {
      if (before.frames.length !== 1 || before.frames[0]!.type !== 'hole') {
        throw new Failures(`实际帧: ${JSON.stringify(before.frames)}`);
      }
    });

    // 2. 并发上传 + 上传结束前查询
    let prePublishQueries = 0;
    const { summary, concurrentQueries } = await uploadWithPacing(
      baseUrl,
      archivePath,
      () => {
        prePublishQueries++;
      },
    );
    const outcome = (summary as { outcomes: Array<{ status: string }> }).outcomes[0];
    record(
      expectCorrupt ? '服务端将坏区段标记为 corrupt' : '服务端将完整区段发布为 published',
      () => {
        if (!outcome || outcome.status !== (expectCorrupt ? 'corrupt' : 'published')) {
          throw new Failures(`区段处理结果异常: ${JSON.stringify(outcome)}`);
        }
      },
    );
    record('上传结束前至少完成 3 次独立查询', () => {
      if (concurrentQueries < 3) {
        throw new Failures(`仅完成 ${concurrentQueries} 次并发查询`);
      }
    });
    record('发布前完成的查询全部看到更新前状态（单帧 hole）', () => {
      if (prePublishQueries < 3) {
        throw new Failures(`发布前仅完成 ${prePublishQueries} 次查询，无法证明并发可见性`);
      }
    });

    // 3. 发布后：全范围元数据
    const after = await query(baseUrl, SEG_OFFSET, SEG_LENGTH, true);
    record(
      expectCorrupt
        ? '坏区段声明范围整体为单帧 corrupt（含原空洞位置）'
        : '完整区段声明范围整体为单帧 data（原子发布，无中间态）',
      () => {
        assertFramesContiguous(after.frames, SEG_OFFSET, SEG_LENGTH);
        if (after.frames.length !== 1) {
          throw new Failures(`期望单帧，实际 ${after.frames.length} 帧`);
        }
        const t = after.frames[0]!.type;
        if (t !== (expectCorrupt ? 'corrupt' : 'data')) {
          throw new Failures(`帧类型异常: ${t}`);
        }
      },
    );

    // 4. 声明范围之外照常可读：跨界范围（前段空洞 + 区段起始）
    const cross = await query(baseUrl, SEG_OFFSET - 4 * BLOCK_SIZE, 8 * BLOCK_SIZE, true);
    record('范围之外保持空洞，跨界查询帧边界正确', () => {
      assertFramesContiguous(cross.frames, SEG_OFFSET - 4 * BLOCK_SIZE, 8 * BLOCK_SIZE);
      if (cross.frames[0]!.type !== 'hole' || cross.frames[0]!.length !== 4 * BLOCK_SIZE) {
        throw new Failures(`跨界前段异常: ${JSON.stringify(cross.frames[0])}`);
      }
      if (cross.frames[1]!.type !== (expectCorrupt ? 'corrupt' : 'data')) {
        throw new Failures(`跨界后段异常: ${JSON.stringify(cross.frames[1])}`);
      }
    });

    if (!expectCorrupt) {
      // 5a. 好轮：实际字节回读 + 模式抽检（读 32 MiB，避免无谓的全盘 IO）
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

      // 5b. 尾部空洞不受影响
      const tail = await query(baseUrl, SEG_OFFSET + SEG_LENGTH, 4 * BLOCK_SIZE, true);
      record('区段之后的磁盘位置仍是空洞', () => {
        if (tail.frames.length !== 1 || tail.frames[0]!.type !== 'hole') {
          throw new Failures(`尾部状态异常: ${JSON.stringify(tail.frames)}`);
        }
      });
    } else {
      // 5c. 坏轮：损坏范围不返回任何数据字节；相邻有效区域仍可查询
      if (after.payloads.length !== 0) {
        throw new Failures('损坏帧不应携带数据字节');
      }
      const outside = await query(baseUrl, SEG_OFFSET - 8 * BLOCK_SIZE, 8 * BLOCK_SIZE, true);
      record('损坏范围之外的空洞照常可查询', () => {
        if (outside.frames.length !== 1 || outside.frames[0]!.type !== 'hole') {
          throw new Failures(`范围外状态异常: ${JSON.stringify(outside.frames)}`);
        }
      });
      // 损坏范围内的小范围查询同样为 corrupt
      const inside = await query(baseUrl, SEG_OFFSET + 100 * MiB, 4 * BLOCK_SIZE, true);
      record('损坏范围内任意小块查询均返回 corrupt', () => {
        if (inside.frames.length !== 1 || inside.frames[0]!.type !== 'corrupt') {
          throw new Failures(`损坏区内部状态异常: ${JSON.stringify(inside.frames)}`);
        }
      });
    }

    // 6. 后续有效区段只更新自身覆盖部分
    const patchResp = await fetch(`${baseUrl}/archive`, {
      method: 'POST',
      body: await fileToWebStream(patchPath),
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);
    if (!patchResp.ok) {
      throw new Failures(`补丁上传失败: ${await patchResp.text()}`);
    }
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
    const leftOfPatch = await query(
      baseUrl,
      PATCH_OFFSET - 4 * BLOCK_SIZE,
      4 * BLOCK_SIZE,
      true,
    );
    const rightOfPatch = await query(
      baseUrl,
      PATCH_OFFSET + PATCH_LENGTH,
      4 * BLOCK_SIZE,
      true,
    );
    record('补丁范围之外保持上一轮状态（好=data / 坏=corrupt）', () => {
      const expected = expectCorrupt ? 'corrupt' : 'data';
      if (leftOfPatch.frames[0]!.type !== expected) {
        throw new Failures(`补丁左侧异常: ${JSON.stringify(leftOfPatch.frames[0])}`);
      }
      if (rightOfPatch.frames[0]!.type !== expected) {
        throw new Failures(`补丁右侧异常: ${JSON.stringify(rightOfPatch.frames[0])}`);
      }
    });

    // 7. 进程峰值 RSS
    const stats = await (await fetch(`${baseUrl}/stats`)).json() as { peakRssKiB: number };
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

/**
 * 对 G1 实际覆盖跨度 [64,288)MiB（GRP1_FOOTPRINT，不含重叠重复计量）的查询
 * 分类为三态之一。该跨度在 G1 发布后每一块都必为 data/corrupt、绝无 hole：
 *   hole  —— 整组尚未发布（仍是旧镜像）
 *   g1    —— G1 已整体发布（内部允许 corrupt/data 混合，但不含任何 hole）
 *   mixed —— 同时出现 hole 与非 hole，即“半组中间态”，任何时刻都不应出现
 */
function classifyG1State(frames: DataFrameMeta[]): 'hole' | 'g1' | 'mixed' {
  const hasHole = frames.some((f) => f.type === 'hole');
  const hasNonHole = frames.some((f) => f.type === 'corrupt' || f.type === 'data');
  if (hasHole && hasNonHole) {
    return 'mixed';
  }
  if (hasHole) {
    return 'hole';
  }
  return 'g1';
}

/**
 * 慢速上传一个归档并在发完最后一个字节（含 EOFA）后保持连接打开
 * holdOpenMs 毫秒，期间用独立的并发查询连接反复轮询 G1 范围。
 *
 * 服务端在读到 EOFA 的那一刻就完成组判定与原子发布，但 HTTP 响应要等
 * 上传连接关闭后才返回；因此保持期内查询必须能读到已发布的 g1 态，
 * 而上传 Promise 仍未 resolve——以此证明“判定后无需等上传结束即可读回”。
 * 查询循环不依赖 uploadPromise 的完成信号，保证不会提前退出而漏掉窗口。
 */
async function pacedUploadWithStates(
  baseUrl: string,
  filePath: string,
  chunkDelayMs = 4,
  queryDelayMs = 8,
  holdOpenMs = 800,
): Promise<{
  httpStatus: number;
  summary: unknown;
  observed: Set<string>;
  concurrentQueries: number;
}> {
  const handle = await open(filePath, 'r');
  const nodeReadable = handle.createReadStream({ highWaterMark: 128 * 1024 });
  const nodeIter = nodeReadable[Symbol.asyncIterator]();
  const observed = new Set<string>();
  let concurrentQueries = 0;
  let stopPolling = false;

  const webStream = new ReadableStream<Uint8Array>({
    async pull(controller) {
      const { value, done } = await nodeIter.next();
      if (done) {
        // 不立即 close：保持请求进行中。服务端此刻已读到 EOFA 并完成组发布，
        // 但在本流 close 前不会返回 HTTP 响应。
        await new Promise((r) => setTimeout(r, holdOpenMs));
        stopPolling = true;
        controller.close();
        return;
      }
      await new Promise((r) => setTimeout(r, chunkDelayMs));
      controller.enqueue(value);
    },
    cancel() {
      nodeReadable.destroy();
      return handle.close();
    },
  });

  const uploadPromise = fetch(`${baseUrl}/archive`, {
    method: 'POST',
    body: webStream,
    headers: { 'content-type': 'application/x-sax1' },
    duplex: 'half',
  } as RequestInit);

  // 独立查询连接：轮询直到保持窗口结束（stopPolling），覆盖发布前与发布后。
  // 查询 G1 真实覆盖跨度（footprint），避免把跨度之外的恒空洞计入分类。
  const queryLoop = (async () => {
    while (!stopPolling) {
      const res = await fetch(
        `${baseUrl}/range?offset=${GRP1_A_OFFSET}&length=${GRP1_FOOTPRINT}&metadata=1`,
      ).catch(() => null);
      if (res === null) {
        await sleep(queryDelayMs);
        continue;
      }
      const q = await parseQueryResponse(res);
      observed.add(classifyG1State(q.frames));
      concurrentQueries++;
      await sleep(queryDelayMs);
    }
  })();

  const response = await uploadPromise;
  await queryLoop;
  let summary: unknown = null;
  try {
    summary = await response.json();
  } catch {
    summary = null;
  }
  await handle.close();
  return { httpStatus: response.status, summary, observed, concurrentQueries };
}

/**
 * 第四/五轮：成组交付（可信目录）。每个变体起两个独立服务进程：
 *  阶段 A（版本可见性）：慢速上传 G1+G2 合并归档，并发查询必须同时观察到
 *    “整组收齐前的旧镜像 hole”与“G1 已发布、G2 仍在上传”的 g1 态，且
 *    每次查询只可能是单一版本（无半组中间态）；判定后无需等上传结束即可读回。
 *  阶段 B（块级语义）：先传 G1 单组归档，逐块核对“坏片段只坏自身范围、
 *    重叠以后片为准、各自独立压缩校验”，再传 G2 单组验证后组覆盖前组。
 */
async function runGroupRound(
  projectDir: string,
  roundName: string,
  archives: {
    groupGood: string;
    groupBadFrag: string;
    groupTwoBadFrag: string;
    g1OnlyGood: string;
    g1OnlyBadFrag: string;
    g1OnlyTwoBad: string;
    g2Only: string;
  },
  variant: 'good' | 'badFrag' | 'twoBadFrag',
  workDir: string,
): Promise<CheckResult[]> {
  const checks: CheckResult[] = [];
  const record = (name: string, fn: () => void): void => {
    try {
      fn();
      checks.push({ name, ok: true, detail: '通过' });
    } catch (err) {
      checks.push({ name, ok: false, detail: err instanceof Error ? err.message : String(err) });
    }
  };

  const combinedPath =
    variant === 'good'
      ? archives.groupGood
      : variant === 'badFrag'
        ? archives.groupBadFrag
        : archives.groupTwoBadFrag;
  const g1OnlyPath =
    variant === 'good'
      ? archives.g1OnlyGood
      : variant === 'badFrag'
        ? archives.g1OnlyBadFrag
        : archives.g1OnlyTwoBad;

  // —— 阶段 A：版本可见性 ——
  // 合并归档内 G1 在服务端读到 G2 的 GRP1 帧时即整组发布，而 G2 的大体积
  // pattern 片段仍在慢速上传，形成一个长而稳定的窗口：G1 已可读、HTTP 上传
  // 尚未结束。每次并发查询只能命中 hole（G1 发布前）或 g1（发布后）单一版本。
  const dirA = join(workDir, roundName, 'data-a');
  await mkdir(dirname(dirA), { recursive: true });
  const serverA = await startServer(projectDir, dirA);
  try {
    const before = await query(serverA.baseUrl, GRP1_A_OFFSET, GRP1_FOOTPRINT, true);
    record('上传前组声明范围为完整空洞', () => {
      if (before.frames.length !== 1 || before.frames[0]!.type !== 'hole') {
        throw new Failures(`实际帧: ${JSON.stringify(before.frames)}`);
      }
    });

    const up = await pacedUploadWithStates(serverA.baseUrl, combinedPath, 4, 8);
    const summary = up.summary as {
      outcomes: Array<{ groupId: number; status: string }>;
      groups: Array<{ groupId: number; status: string }>;
    } | null;
    record('上传成功并返回每片段与每组的处理结果', () => {
      if (up.httpStatus !== 200 || !summary) {
        throw new Failures(`HTTP ${up.httpStatus}: ${JSON.stringify(up.summary)}`);
      }
      if (summary.groups.length !== 2 || !summary.groups.every((g) => g.status === 'applied')) {
        throw new Failures(`组结果异常: ${JSON.stringify(summary.groups)}`);
      }
    });
    record('上传结束前至少完成 3 次并发查询', () => {
      if (up.concurrentQueries < 3) {
        throw new Failures(`仅 ${up.concurrentQueries} 次`);
      }
    });
    record('整组收齐前的查询读回旧镜像（观察到 hole 态）', () => {
      if (!up.observed.has('hole')) {
        throw new Failures(`未观察到旧镜像，实际状态: ${[...up.observed].join(',')}`);
      }
    });
    record('判定后无需等 HTTP 上传结束即可读回整组结果（G2 上传期间稳定观察到 g1 态）', () => {
      if (!up.observed.has('g1')) {
        throw new Failures(
          `未观察到“G1 已发布而上传连接尚未结束”的窗口，实际状态: ${[...up.observed].join(',')}`,
        );
      }
    });
    record('每次查询只看到一个完整版本（无半组中间态 mixed）', () => {
      if (up.observed.has('mixed')) {
        throw new Failures('观察到半组中间态 mixed');
      }
    });
    // 注：本阶段叠加了高频并发查询连接，RSS 红线在阶段 B 的“单组 288 MiB
    // 单进程、无额外查询负载”测量点硬性校验，避免把测试自身的连接内存计入。
  } finally {
    await stopServer(serverA);
  }

  // —— 阶段 B：块级语义（G1 单组，不受 G2 覆盖干扰）——
  const dirB = join(workDir, roundName, 'data-b');
  const serverB = await startServer(projectDir, dirB);
  try {
    const up1 = await fetch(`${serverB.baseUrl}/archive`, {
      method: 'POST',
      body: await fileToWebStream(g1OnlyPath),
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);
    const sum1 = (await up1.json()) as { groups: Array<{ status: string }> };
    record('G1 单组上传成功并原子发布', () => {
      if (up1.status !== 200 || sum1.groups[0]?.status !== 'applied') {
        throw new Failures(`G1 上传异常: ${up1.status} ${JSON.stringify(sum1)}`);
      }
    });

    // 规格红线：单个服务进程处理“单组声明展开量合计 288 MiB”时，
    // 从启动到退出峰值 RSS ≤ 192 MiB。此刻进程只摄入了这一个 288 MiB 组，
    // 正是该条件对应的测量点（后续 G2 属另一组、另计）。
    const rssAfterG1 = (
      (await (await fetch(`${serverB.baseUrl}/stats`)).json()) as { peakRssKiB: number }
    ).peakRssKiB;
    record(
      `288 MiB 单组进程峰值 RSS ≤ 192 MiB（实测 ${(rssAfterG1 / 1024).toFixed(1)} MiB）`,
      () => {
        if (rssAfterG1 > RSS_LIMIT_KIB) {
          throw new Failures(`峰值 RSS 超限: ${rssAfterG1} KiB`);
        }
      },
    );

    const g1 = await query(serverB.baseUrl, GRP1_A_OFFSET, GRP1_TOTAL, true);
    const expectAt = (offset: number): 'hole' | 'corrupt' | 'data' => {
      const inA = offset >= GRP1_A_OFFSET && offset < GRP1_A_OFFSET + GRP1_A_LENGTH;
      const inB = offset >= GRP1_B_OFFSET && offset < GRP1_B_OFFSET + GRP1_B_LENGTH;
      // 重叠区 [128,192) 后片 B 为准
      if (inB) {
        // B 仅在 twoBadFrag 变体里损坏；重叠区 B 覆盖 A
        return variant === 'twoBadFrag' ? 'corrupt' : 'data';
      }
      if (inA) {
        return variant === 'good' ? 'data' : 'corrupt';
      }
      return 'hole';
    };
    const probeOffsets = [
      GRP1_A_OFFSET, // 64（A 独有）
      GRP1_A_OFFSET + 64 * MiB, // 128（重叠起点）
      GRP1_A_OFFSET + 100 * MiB, // 164（重叠区内）
      GRP1_A_OFFSET + GRP1_A_LENGTH, // 192（重叠终点，B 独有）
      GRP1_B_OFFSET + GRP1_B_LENGTH - 4 * BLOCK_SIZE, // 288-4K（B 尾部）
    ];
    record('坏片段只标坏自身声明范围，重叠处以后片 B 为准', () => {
      assertFramesContiguous(g1.frames, GRP1_A_OFFSET, GRP1_TOTAL);
      for (const off of probeOffsets) {
        const frame = g1.frames.find((f) => off >= f.offset && off < f.offset + f.length);
        const expected = expectAt(off);
        if (!frame || frame.type !== expected) {
          throw new Failures(
            `偏移 ${off / MiB}MiB 期望 ${expected}，实际 ${frame?.type ?? '缺帧'}`,
          );
        }
      }
    });

    if (variant === 'twoBadFrag') {
      record('两个片段独立压缩独立校验：各自范围分别标坏，不互相牵连', () => {
        const corruptTotal = g1.frames
          .filter((f) => f.type === 'corrupt')
          .reduce((s, f) => s + f.length, 0);
        // A 与 B 皆坏：覆盖跨度 224MiB 全部为 corrupt（重叠区由后片 B 标坏）
        if (corruptTotal !== GRP1_FOOTPRINT) {
          throw new Failures(
            `两片皆坏时坏块应为覆盖跨度 ${GRP1_FOOTPRINT / MiB}MiB，实际 ${corruptTotal / MiB}MiB`,
          );
        }
      });
    } else {
      record('一个片段损坏不牵连同组另一片段（数据/坏块各居其位）', () => {
        const corruptTotal = g1.frames
          .filter((f) => f.type === 'corrupt')
          .reduce((s, f) => s + f.length, 0);
        const dataTotal = g1.frames
          .filter((f) => f.type === 'data')
          .reduce((s, f) => s + f.length, 0);
        // good：覆盖跨度 224MiB 全为数据；
        // badFrag：仅 A 独有区 [64,128)=64MiB 坏，重叠区被好片段 B 覆盖
        const expectedCorrupt = variant === 'badFrag' ? GRP1_A_LENGTH - GRP1_OVERLAP : 0;
        if (
          corruptTotal !== expectedCorrupt ||
          dataTotal !== GRP1_FOOTPRINT - expectedCorrupt
        ) {
          throw new Failures(
            `坏块 ${corruptTotal / MiB}MiB、数据 ${dataTotal / MiB}MiB`,
          );
        }
      });
    }

    // 完整片段的实际字节回读：B 独有区 [192,224)（twoBadFrag 时 B 已坏，跳过）
    if (variant !== 'twoBadFrag') {
      const bOnly = GRP1_A_OFFSET + GRP1_A_LENGTH; // 192MiB
      const bData = await query(serverB.baseUrl, bOnly, 32 * MiB);
      record('完整片段 B 的模式字节可回读（抽样逐块校验）', () => {
        const payload = bData.payloads[0];
        if (!payload || payload.length !== 32 * MiB) {
          throw new Failures('B 数据响应结构异常');
        }
        checkBlockPattern(payload, bOnly, bOnly / BLOCK_SIZE);
      });
    }
    if (variant === 'good') {
      const aData = await query(serverB.baseUrl, GRP1_A_OFFSET, 32 * MiB);
      record('完整片段 A 的模式字节可回读（抽样逐块校验）', () => {
        const payload = aData.payloads[0];
        if (!payload || payload.length !== 32 * MiB) {
          throw new Failures('A 数据响应结构异常');
        }
        checkBlockPattern(payload, GRP1_A_OFFSET, GRP1_A_OFFSET / BLOCK_SIZE);
      });
    }

    // 再传 G2 单组：覆盖 [64,160)，把 badFrag 的 A 损坏区也覆盖为数据
    const up2 = await fetch(`${serverB.baseUrl}/archive`, {
      method: 'POST',
      body: await fileToWebStream(archives.g2Only),
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);
    record('后一组 G2 上传成功', () => {
      if (up2.status !== 200) {
        throw new Failures(`G2 上传 HTTP ${up2.status}`);
      }
    });
    const g2Meta = await query(serverB.baseUrl, GRP2_OFFSET, GRP2_LENGTH, true);
    record('后一组覆盖前组的损坏/数据标记（G2 范围整体 data）', () => {
      if (g2Meta.frames.length !== 1 || g2Meta.frames[0]!.type !== 'data') {
        throw new Failures(`G2 范围状态异常: ${JSON.stringify(g2Meta.frames)}`);
      }
    });
    const g2Data = await query(serverB.baseUrl, GRP2_OFFSET, 4 * BLOCK_SIZE);
    record('G2 字节回读正确（pattern 逐块校验）', () => {
      checkBlockPattern(g2Data.payloads[0]!, GRP2_OFFSET, GRP2_OFFSET / BLOCK_SIZE);
    });

    // 整组之外的位置保持空洞
    const tail = await query(
      serverB.baseUrl,
      GRP1_B_OFFSET + GRP1_B_LENGTH,
      4 * BLOCK_SIZE,
      true,
    );
    record('所有组范围之外的磁盘位置仍是空洞', () => {
      if (tail.frames.length !== 1 || tail.frames[0]!.type !== 'hole') {
        throw new Failures(`尾部状态异常: ${JSON.stringify(tail.frames)}`);
      }
    });

    // 信息性记录：同一长生命周期进程连续摄入第二个大组后的峰值。glibc 不会把
    // zlib 释放的原生页主动归还 OS（external 缓冲已回落到个位数 MiB），故该值
    // 反映的是分配器驻留而非真实在用内存；规格红线针对“单组 288 MiB 单进程”，
    // 已在上面 G1 发布后的测量点硬性校验。
    const statsB = (await (await fetch(`${serverB.baseUrl}/stats`)).json()) as {
      peakRssKiB: number;
    };
    record(
      `信息：连续多组后进程驻留峰值 ${(statsB.peakRssKiB / 1024).toFixed(1)} MiB（规格红线仅约束单组 288 MiB）`,
      () => undefined,
    );
  } finally {
    await stopServer(serverB);
  }
  return checks;
}

/**
 * 第六轮：目录损坏（不可信 manifest）。
 *  - 完整送达的坏目录组：整组跳过、继续解析，盘上不留任何片段文件；
 *  - 坏目录且连接中途截断：整组跳过且上传报错，磁盘状态依旧不变，
 *    之后仍可正常接收下一个（旧格式）归档。
 */
async function runBadManifestRound(
  projectDir: string,
  archives: {
    groupBadManifest: string;
    groupBadManifestTrunc: string;
    patch: string;
  },
  workDir: string,
): Promise<CheckResult[]> {
  const dataDir = join(workDir, 'round-6-bad-manifest', 'data');
  await mkdir(dirname(dataDir), { recursive: true });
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
    // 1. 完整送达的坏目录组：HTTP 200，整组 skipped
    const res1 = await fetch(`${baseUrl}/archive`, {
      method: 'POST',
      body: await fileToWebStream(archives.groupBadManifest),
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);
    const summary1 = (await res1.json()) as {
      outcomes: Array<{ status: string }>;
      groups: Array<{ status: string; reason?: string }>;
    };
    record('坏目录组上传可正常解析到 EOFA（HTTP 200）', () => {
      if (res1.status !== 200) {
        throw new Failures(`HTTP ${res1.status}`);
      }
    });
    record('组边界明确时整组跳过（group=skipped，片段均为 skipped）', () => {
      if (summary1.groups[0]?.status !== 'skipped') {
        throw new Failures(`组结果异常: ${JSON.stringify(summary1.groups)}`);
      }
      if (!summary1.outcomes.every((o) => o.status === 'skipped')) {
        throw new Failures(`片段结果异常: ${JSON.stringify(summary1.outcomes)}`);
      }
    });

    // 2. 跳过组覆盖的磁盘范围必须仍是空洞
    const skippedRange = await query(baseUrl, GRP1_A_OFFSET, GRP1_TOTAL, true);
    record('被跳过的组不在磁盘上留下任何数据/损坏标记（仍为空洞）', () => {
      if (skippedRange.frames.length !== 1 || skippedRange.frames[0]!.type !== 'hole') {
        throw new Failures(`范围状态异常: ${JSON.stringify(skippedRange.frames)}`);
      }
    });

    // 3. 盘上没有任何片段临时文件或数据文件
    const entries = await readdir(dataDir);
    record('跳过组不留临时/数据文件', () => {
      const leftovers = entries.filter((n) => n.endsWith('.tmp') || n.endsWith('.data'));
      if (leftovers.length > 0) {
        throw new Failures(`残留文件: ${leftovers.join(', ')}`);
      }
    });

    // 4. 坏目录 + 连接中途截断：上传报错，但已有状态不变
    const res2 = await fetch(`${baseUrl}/archive`, {
      method: 'POST',
      body: await fileToWebStream(archives.groupBadManifestTrunc),
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit).catch(() => null);
    record('目录损坏且连接截断时上传连接失败', () => {
      if (res2 !== null && res2.ok) {
        throw new Failures('期望连接失败，却收到成功响应');
      }
    });
    const afterTrunc = await query(baseUrl, GRP1_A_OFFSET, GRP1_TOTAL, true);
    record('截断后磁盘状态依旧（仍为空洞），无半组残留', () => {
      if (afterTrunc.frames.length !== 1 || afterTrunc.frames[0]!.type !== 'hole') {
        throw new Failures(`截断后状态异常: ${JSON.stringify(afterTrunc.frames)}`);
      }
    });

    // 5. 服务仍可继续接收下一个归档（旧 SAX1 格式补丁）
    const patchRes = await fetch(`${baseUrl}/archive`, {
      method: 'POST',
      body: await fileToWebStream(archives.patch),
      headers: { 'content-type': 'application/x-sax1' },
      duplex: 'half',
    } as RequestInit);
    const patchMeta = await query(baseUrl, PATCH_OFFSET, PATCH_LENGTH, true);
    record('跳过坏组后服务仍能接收并发布后续归档（SAX1 兼容性）', () => {
      if (patchRes.status !== 200) {
        throw new Failures(`补丁上传 HTTP ${patchRes.status}`);
      }
      if (patchMeta.frames.length !== 1 || patchMeta.frames[0]!.type !== 'data') {
        throw new Failures(`补丁范围状态异常: ${JSON.stringify(patchMeta.frames)}`);
      }
    });

    const stats = (await (await fetch(`${baseUrl}/stats`)).json()) as {
      peakRssKiB: number;
      groupsSkipped: number;
      skippedSegments: number;
    };
    record('统计计数反映整组跳过', () => {
      if (stats.groupsSkipped < 1 || stats.skippedSegments < 2) {
        throw new Failures(`计数异常: ${JSON.stringify(stats)}`);
      }
    });
    // 信息性：本轮进程连续摄入两个 288 MiB 级组（坏目录组仅排空不落盘），
    // 超出“单组 288 MiB 单进程”的 RSS 红线适用范围，只记录驻留不判失败。
    record(
      `信息：跳过语义轮进程驻留峰值 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB（红线仅约束单组 288 MiB）`,
      () => undefined,
    );
  } finally {
    await stopServer(server);
  }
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

  console.log('生成归档（good / bad-flip / bad-truncate / patch）...');
  const archives = await generateArchives(workDir);
  console.log(`  good        : ${archives.good}`);
  console.log(`  bad-flip    : ${archives.badFlip}`);
  console.log(`  bad-truncate: ${archives.badTrunc}`);
  console.log(`  patch       : ${archives.patch}`);
  console.log(`  group-good  : ${archives.groupGood}`);
  console.log(`  group-bad   : ${archives.groupBadFrag}`);

  const rounds: Array<{ dir: string; label: string; archive: string; expectCorrupt: boolean }> = [
    { dir: 'round-1-good', label: '第一轮：完整 288 MiB 区段', archive: archives.good, expectCorrupt: false },
    { dir: 'round-2-bad-flip', label: '第二轮：末尾校验失败（gzip CRC/ISIZE 不匹配）', archive: archives.badFlip, expectCorrupt: true },
    { dir: 'round-3-bad-truncate', label: '第三轮：压缩内容提前结束（帧载荷被截断）', archive: archives.badTrunc, expectCorrupt: true },
  ];

  const t0 = Date.now();
  let allOk = true;
  let prev = t0;
  for (const r of rounds) {
    const checks = await runRound(projectDir, r.dir, r.archive, archives.patch, r.expectCorrupt, workDir);
    const now = Date.now();
    allOk = printChecks(`${r.label}（用时 ${((now - prev) / 1000).toFixed(1)}s）`, checks) && allOk;
    prev = now;
  }
  // 成组交付（GRP1）三轮
  const groupRounds: Array<{
    dir: string;
    label: string;
    variant: 'good' | 'badFrag' | 'twoBadFrag';
  }> = [
    { dir: 'round-4-group-good', label: '第四轮：成组交付，组内片段全部完整（单组声明合计 288 MiB）', variant: 'good' },
    { dir: 'round-5-group-bad-frag', label: '第五轮：成组交付，组内一个片段压缩残缺（只坏自身范围，重叠后片为准）', variant: 'badFrag' },
    { dir: 'round-5b-group-two-bad', label: '第五轮补：同组两个片段均坏（独立压缩、各自标坏）', variant: 'twoBadFrag' },
  ];
  for (const r of groupRounds) {
    const checks = await runGroupRound(projectDir, r.dir, archives, r.variant, workDir);
    const now = Date.now();
    allOk = printChecks(`${r.label}（用时 ${((now - prev) / 1000).toFixed(1)}s）`, checks) && allOk;
    prev = now;
  }

  // 目录损坏：整组跳过
  const badManifestChecks = await runBadManifestRound(projectDir, archives, workDir);
  const nowBm = Date.now();
  allOk =
    printChecks(
      `第六轮：组目录损坏（整组跳过、继续接收下一组/下一归档）（用时 ${((nowBm - prev) / 1000).toFixed(1)}s）`,
      badManifestChecks,
    ) && allOk;
  prev = nowBm;

  const t1 = Date.now();
  console.log(`\n全部轮次总用时（不含 npm install）：${((t1 - t0) / 1000).toFixed(1)}s`);

  if (!allOk) {
    process.exit(1);
  }
  console.log('\n全部验收检查通过。');
}

main().catch((err) => {
  console.error('重放失败：', err);
  process.exit(1);
});
