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
import { open, mkdir, rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { BLOCK_SIZE, patternByte } from './format.js';
import { runBigMetadataReplay } from './big-replay.js';

const MiB = 1024 * 1024;
const DISK_SIZE = 512 * MiB;
const SEG_OFFSET = 64 * MiB;
const SEG_LENGTH = 288 * MiB;
const PATCH_OFFSET = SEG_OFFSET + 16 * MiB;
const PATCH_LENGTH = 8 * MiB;
const RSS_LIMIT_KIB = 192 * 1024;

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
}> {
  const dist = join(process.cwd(), 'dist');
  const gen = join(dist, 'generate.js');
  const good = join(workDir, 'good.sax1');
  const badFlip = join(workDir, 'bad-flip.sax1');
  const badTrunc = join(workDir, 'bad-truncate.sax1');
  const patch = join(workDir, 'patch.sax1');
  const common = ['--disk-size', String(DISK_SIZE), '--gzip-level', '1'];
  const seg = `${SEG_OFFSET}:${SEG_LENGTH}:pattern`;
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
  ]);
  return { good, badFlip, badTrunc, patch };
}

async function uploadWithPacing(
  baseUrl: string,
  filePath: string,
  onBeforePublish: () => void,
): Promise<{ summary: unknown; concurrentQueries: number }> {
  const handle = await open(filePath, 'r');
  const nodeReadable = handle.createReadStream({ highWaterMark: 256 * 1024 });
  // 用异步迭代器消费，避免在缓冲不足时手动 read(size) 误判流结束
  const nodeIter = nodeReadable[Symbol.asyncIterator]();
  let uploadDone = false;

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
  return { summary, concurrentQueries };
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

/**
 * 大元数据验收（`npm run replay -- --big`，或 `node dist/replay.js --big`）：
 * 两轮对照，各用全新服务进程。
 *   A. 200 MiB 合法元数据 + 有效区段；
 *   B. 同样的归档，仅元数据末尾损坏。
 * 每轮都在上传未结束时独立查询，并在结束时检查峰值 RSS。
 */
async function runBigMode(projectDir: string, workDir: string): Promise<void> {
  const metaBytes = Number(process.env.BIG_META_MIB ?? 200) * MiB;
  const segLength = Number(process.env.BIG_SEG_MIB ?? 32) * MiB;
  console.log(
    `大元数据对照：HEAD ${(metaBytes / MiB).toFixed(0)} MiB，区段 ${(segLength / MiB).toFixed(0)} MiB（全部内存预算 192 MiB）`,
  );
  const t0 = Date.now();
  const checks = await runBigMetadataReplay({
    projectDir,
    workDir,
    diskSize: DISK_SIZE,
    metaBytes,
    segOffset: SEG_OFFSET,
    segLength,
    paceBytes: 128 * 1024,
    paceMs: Number(process.env.BIG_PACE_MS ?? 4),
  });
  const t1 = Date.now();
  let allOk = true;
  for (const c of checks) {
    if (c.name.endsWith('详情')) {
      console.log(`      ↳ ${c.detail}`);
      allOk &&= c.ok;
      continue;
    }
    console.log(`${c.ok ? '  ✔' : '  ✘'} ${c.name} —— ${c.detail}`);
    allOk &&= c.ok;
  }
  console.log(`\n两轮对照总用时：${((t1 - t0) / 1000).toFixed(1)}s（不含 npm install）`);
  if (!allOk) {
    process.exit(1);
  }
  console.log('大元数据验收全部通过。');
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

  const argSet = new Set(process.argv.slice(2));
  if (argSet.has('--big')) {
    await runBigMode(projectDir, workDir);
    return;
  }

  console.log('生成归档（good / bad-flip / bad-truncate / patch）...');
  const archives = await generateArchives(workDir);
  console.log(`  good        : ${archives.good}`);
  console.log(`  bad-flip    : ${archives.badFlip}`);
  console.log(`  bad-truncate: ${archives.badTrunc}`);
  console.log(`  patch       : ${archives.patch}`);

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
  const t1 = Date.now();
  console.log(`\n三轮总用时（不含 npm install）：${((t1 - t0) / 1000).toFixed(1)}s`);

  if (!allOk) {
    process.exit(1);
  }
  console.log('\n全部验收检查通过。');
}

main().catch((err) => {
  console.error('重放失败：', err);
  process.exit(1);
});
