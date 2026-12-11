/**
 * 大元数据验收：200 MiB UTF-8 JSON HEAD + 区段归档。
 *
 * 两种对照各用一个全新的单进程服务：
 *   A. 合法归档：上传过程中可独立查询；成功后回执给出完整元数据长度与
 *      SHA-256，`/metadata` 可逐字节回读（与源文件比对），区段结果正常，
 *      数据与区段模式一致，且峰值 RSS ≤ 192 MiB。
 *   B. 仅元数据末尾损坏：上传返回归档错误（HTTP 4xx），不留下元数据文件，
 *      不发布任何区段；块映射仍是全盘空洞；峰值 RSS 同样受限。
 *
 * 上传按块节流，确保存在足够长的“上传未结束”窗口；所有并发探测都走
 * 独立 HTTP 连接，与上传连接互不阻塞。
 */

import { createHash } from 'node:crypto';
import { spawn, ChildProcess } from 'node:child_process';
import { open, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { BLOCK_SIZE, patternByte } from './format.js';

const MiB = 1024 * 1024;
const RSS_LIMIT_KIB = 192 * 1024;

export interface BigCheck {
  name: string;
  ok: boolean;
  detail: string;
}

class Failures extends Error {}

export interface BigOptions {
  projectDir: string;
  workDir: string;
  diskSize: number;
  metaBytes: number;
  segOffset: number;
  segLength: number;
  /** 上传节流：每块字节数（默认 128 KiB）与暂停毫秒数。 */
  paceBytes: number;
  paceMs: number;
  /** 本次上传归档的 HEAD 载荷字节数（用于回执逐字节比对）。 */
  metaBytesOfUpload?: number;
}

function nodeBin(): string {
  return process.execPath;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function runNode(script: string, args: string[], cwd: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(nodeBin(), [script, ...args], {
      cwd,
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

interface ServerHandle {
  child: ChildProcess;
  baseUrl: string;
}

async function startServer(
  projectDir: string,
  dataDir: string,
  diskSize: number,
): Promise<ServerHandle> {
  return new Promise((resolve, reject) => {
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
        String(diskSize),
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
          /* 忽略非 JSON 行 */
        }
      }
    });
    child.stderr.on('data', (d) => process.stderr.write(`[server] ${d}`));
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}

async function stopServer(handle: ServerHandle): Promise<void> {
  handle.child.kill('SIGTERM');
  await new Promise((resolve) => handle.child.on('exit', resolve));
}

/** 流式计算文件区间的 SHA-256。 */
async function fileRangeSha256(path: string, start: number, length: number): Promise<string> {
  const hash = createHash('sha256');
  const stream = (await open(path, 'r')).createReadStream({
    start,
    end: start + length - 1,
    highWaterMark: 256 * 1024,
  });
  for await (const chunk of stream) {
    hash.update(chunk as Buffer);
  }
  return hash.digest('hex');
}

interface UploadReport {
  status: number;
  bodyPreview: string;
  metaLength: number | null;
  metaSha: string | null;
  /** 回执里内嵌的元数据（"metadata" 字段）与源 HEAD 载荷是否逐字节一致 */
  embeddedMetadataEqual: boolean;
  embeddedMetadataError: string | null;
  outcomes: Array<{ segmentId: number; offset: number; expandedLength: number; status: string }> | null;
  eofReceived: boolean | null;
  prePublishQueries: number;
  concurrentQueries: number;
  metadataProbeError: string | null;
}

/**
 * 流式解析归档回执 {"meta":{...},"metadata":<HEAD 原字节>,"outcomes":[...],"eofReceived":...}：
 *   - meta 抽成小 JSON 解析；
 *   - `"metadata":` 之后的 HEAD 原字节与源归档中 HEAD 载荷逐字节比对（不整段入内存）；
 *   - 尾部 outcomes/eofReceived 再拼成小 JSON 解析。
 */
async function readIngestReceipt(
  res: Response,
  archivePath: string,
  expectedLength: number,
): Promise<{
  metaLength: number | null;
  metaSha: string | null;
  embeddedMetadataEqual: boolean;
  embeddedMetadataError: string | null;
  outcomes: UploadReport['outcomes'];
  eofReceived: boolean | null;
  bodyPreview: string;
}> {
  const source = (await open(archivePath, 'r')).createReadStream({
    start: 64,
    end: 64 + expectedLength - 1,
    highWaterMark: 256 * 1024,
  });
  const srcIter = source[Symbol.asyncIterator]();
  let srcChunk: Buffer = Buffer.alloc(0);
  let srcPos = 0;
  let srcDone = false;

  const reader = res.body!.getReader();
  let chunk: Buffer = Buffer.alloc(0);
  let preview = '';
  const pull = async (): Promise<boolean> => {
    const { value, done } = await reader.read();
    if (done) {
      return false;
    }
    // 注意：必须复制而非 concat 复用旧 subarray（旧引用可能仍指向更大内存）
    chunk = Buffer.concat([chunk, Buffer.from(value)]);
    if (preview.length < 300) {
      preview += Buffer.from(value).subarray(0, 300 - preview.length).toString('utf8');
    }
    return true;
  };
  const pullMore = async (): Promise<boolean> => pull();

  // ---- 1. 前缀 {"meta":{...},"metadata": ----
  for (;;) {
    const idx = chunk.indexOf(Buffer.from(',"metadata":', 'utf8'));
    if (idx >= 0) {
      break;
    }
    if (!(await pullMore())) {
      throw new Failures('回执中未见 "metadata" 字段');
    }
  }
  const metaPrefixEnd = chunk.indexOf(Buffer.from(',"metadata":', 'utf8'));
  const metaJson = chunk.subarray(0, metaPrefixEnd).toString('utf8') + '}';
  chunk = chunk.subarray(metaPrefixEnd + Buffer.byteLength(',"metadata":', 'utf8'));
  let metaLength: number | null = null;
  let metaSha: string | null = null;
  try {
    const parsed = JSON.parse(metaJson) as { meta: { length: number; sha256: string } };
    metaLength = parsed.meta.length;
    metaSha = parsed.meta.sha256;
  } catch (err) {
    throw new Failures(`回执 meta 段不是合法 JSON: ${(err as Error).message}`);
  }

  // ---- 2. 逐字节比对 HEAD 原字节，直到 `,"outcomes":` ----
  const tailNeedle = Buffer.from(',"outcomes":', 'utf8');
  const hash = createHash('sha256');
  let embeddedMetadataEqual = true;
  let embeddedMetadataError: string | null = null;
  let compared = 0;
  for (;;) {
    const idx = chunk.indexOf(tailNeedle);
    const usable = idx >= 0 ? chunk.subarray(0, idx) : chunk;
    let i = 0;
    while (i < usable.length && embeddedMetadataEqual) {
      if (srcChunk.length === 0 && !srcDone) {
        const r = await srcIter.next();
        if (r.done) {
          srcDone = true;
        } else {
          srcChunk = Buffer.from(r.value);
        }
      }
      if (srcChunk.length === 0) {
        embeddedMetadataEqual = false;
        embeddedMetadataError = '回执元数据长于源 HEAD 载荷';
        break;
      }
      const n = Math.min(usable.length - i, srcChunk.length);
      const a = usable.subarray(i, i + n);
      const b = srcChunk.subarray(0, n);
      if (!a.equals(b)) {
        let off = 0;
        while (off < n && a[off] === b[off]) {
          off++;
        }
        embeddedMetadataEqual = false;
        embeddedMetadataError = `回执元数据在偏移 ${compared + off} 处与源不一致`;
        break;
      }
      hash.update(a);
      compared += n;
      srcPos += n;
      srcChunk = srcChunk.subarray(n);
      i += n;
    }
    if (!embeddedMetadataEqual) {
      break;
    }
    if (idx >= 0) {
      // 复制尾部，避免后续 Buffer.concat 从旧的大缓冲里带回已消费字节
      chunk = Buffer.from(chunk.subarray(idx + tailNeedle.length));
      break;
    }
    // 本次缓冲已全部是元数据并比对完，清掉后再拉新数据（否则会重复比对）
    chunk = Buffer.alloc(0);
    if (!(await pullMore())) {
      embeddedMetadataEqual = false;
      embeddedMetadataError = '回执在元数据之后缺少 outcomes';
      break;
    }
  }
  if (embeddedMetadataEqual) {
    // 源载荷应恰好被消费完
    if (srcChunk.length === 0 && !srcDone) {
      const r = await srcIter.next();
      if (!r.done) {
        srcChunk = Buffer.from(r.value);
      } else {
        srcDone = true;
      }
    }
    if (srcChunk.length > 0) {
      embeddedMetadataEqual = false;
      embeddedMetadataError = '回执元数据短于源 HEAD 载荷';
    } else if (compared !== expectedLength) {
      embeddedMetadataEqual = false;
      embeddedMetadataError = `回执元数据比对 ${compared} 字节，期望 ${expectedLength}`;
    } else {
      const got = hash.digest('hex');
      if (metaSha !== null && got !== metaSha) {
        embeddedMetadataEqual = false;
        embeddedMetadataError = '回执元数据 SHA-256 与 meta.sha256 不一致';
      }
    }
  }

  // ---- 3. 尾部 outcomes / eofReceived ----
  let rest: string;
  for (;;) {
    const text = chunk.toString('utf8');
    if (text.trimEnd().endsWith('}')) {
      rest = text;
      break;
    }
    if (!(await pullMore())) {
      rest = text;
      break;
    }
  }
  let outcomes: UploadReport['outcomes'] = null;
  let eofReceived: boolean | null = null;
  try {
    // 此时 rest 形如 `[{"..."}],"eofReceived":true}`，前面补上 `"outcomes":`
    const parsed = JSON.parse(`{"outcomes":${rest}`) as {
      outcomes: UploadReport['outcomes'];
      eofReceived: boolean;
    };
    outcomes = parsed.outcomes;
    eofReceived = parsed.eofReceived;
  } catch (err) {
    if (embeddedMetadataEqual) {
      embeddedMetadataEqual = false;
      embeddedMetadataError = `回执尾部不是合法 JSON: ${(err as Error).message}`;
    }
  }
  await reader.cancel().catch(() => undefined);
  source.destroy();
  return {
    metaLength,
    metaSha,
    embeddedMetadataEqual,
    embeddedMetadataError,
    outcomes,
    eofReceived,
    bodyPreview: preview,
  };
}

async function uploadWithConcurrentProbes(
  baseUrl: string,
  filePath: string,
  opts: BigOptions,
): Promise<UploadReport> {
  const handle = await open(filePath, 'r');
  const nodeStream = handle.createReadStream({ highWaterMark: opts.paceBytes });
  const iter = nodeStream[Symbol.asyncIterator]();
  let uploadDone = false;
  let prePublishQueries = 0;
  let concurrentQueries = 0;
  let metadataProbe: Promise<void> | null = null;
  let metadataProbeError: string | null = null;

  const web = new ReadableStream<Uint8Array>({
    async pull(controller) {
      const { value, done } = await iter.next();
      if (done) {
        controller.close();
        return;
      }
      const { value: chunk, done: chunkDone } = { value, done } as {
        value: Buffer;
        done: false;
      };
      if (metadataProbe === null) {
        metadataProbe = (async () => {
          try {
            const res = await fetch(`${baseUrl}/metadata`);
            await res.arrayBuffer();
            if (res.status < 400) {
              metadataProbeError = `上传未结束时 /metadata 返回 ${res.status}（应等待 HEAD 完整）`;
            }
          } catch (err) {
            metadataProbeError = `上传未结束时 /metadata 请求失败: ${(err as Error).message}`;
          }
        })();
      }
      await sleep(opts.paceMs);
      controller.enqueue(chunk);
      void chunkDone;
    },
    cancel() {
      nodeStream.destroy();
      return handle.close();
    },
  });

  const uploadPromise = fetch(`${baseUrl}/archive`, {
    method: 'POST',
    body: web,
    headers: { 'content-type': 'application/x-sax1' },
    duplex: 'half',
  } as RequestInit);

  const queryLoop = (async () => {
    while (!uploadDone) {
      const res = await fetch(
        `${baseUrl}/range?offset=${opts.segOffset}&length=${opts.segLength}&metadata=1`,
      ).catch(() => null);
      if (res === null) {
        return;
      }
      const buf = Buffer.from(await res.arrayBuffer());
      const manifestLen = buf.readUInt32LE(4);
      const manifest = JSON.parse(buf.subarray(8, 8 + manifestLen).toString('utf8')) as {
        frames: Array<{ type: string }>;
      };
      concurrentQueries++;
      const stillHole = manifest.frames.length === 1 && manifest.frames[0]!.type === 'hole';
      if (stillHole && !uploadDone) {
        prePublishQueries++;
      }
      if (!stillHole) {
        return;
      }
      await sleep(20);
    }
  })();

  try {
    const res = await uploadPromise;
    const status = res.status;
    uploadDone = true;
    await queryLoop;
    if (metadataProbe) {
      await metadataProbe;
    }
    if (status === 200) {
      const receipt = await readIngestReceipt(
        res,
        filePath,
        opts.metaBytesOfUpload ?? opts.metaBytes,
      );
      return {
        status,
        bodyPreview: receipt.bodyPreview,
        metaLength: receipt.metaLength,
        metaSha: receipt.metaSha,
        embeddedMetadataEqual: receipt.embeddedMetadataEqual,
        embeddedMetadataError: receipt.embeddedMetadataError,
        outcomes: receipt.outcomes,
        eofReceived: receipt.eofReceived,
        prePublishQueries,
        concurrentQueries,
        metadataProbeError,
      };
    }
    const body = await res.text();
    return {
      status,
      bodyPreview: body.slice(0, 300),
      metaLength: null,
      metaSha: null,
      embeddedMetadataEqual: true,
      embeddedMetadataError: null,
      outcomes: null,
      eofReceived: null,
      prePublishQueries,
      concurrentQueries,
      metadataProbeError,
    };
  } finally {
    uploadDone = true;
    await handle.close().catch(() => undefined);
  }
}

/** 逐块比对两个异步字节流（不整段缓冲）。 */
async function compareStreams(
  a: AsyncIterable<Uint8Array>,
  b: AsyncIterable<Buffer>,
  label: string,
): Promise<{ equal: boolean; mismatchAt: number; aBytes: number; bBytes: number }> {
  const ai = a[Symbol.asyncIterator]();
  const bi = b[Symbol.asyncIterator]();
  let aBuf = Buffer.alloc(0);
  let bBuf = Buffer.alloc(0);
  let pos = 0;
  let aBytes = 0;
  let bBytes = 0;
  let aDone = false;
  let bDone = false;
  for (;;) {
    while (aBuf.length === 0 && !aDone) {
      const r = await ai.next();
      if (r.done) {
        aDone = true;
      } else {
        aBuf = Buffer.from(r.value);
        aBytes += aBuf.length;
      }
    }
    while (bBuf.length === 0 && !bDone) {
      const r = await bi.next();
      if (r.done) {
        bDone = true;
      } else {
        bBuf = Buffer.from(r.value);
        bBytes += bBuf.length;
      }
    }
    if (aBuf.length === 0 || bBuf.length === 0) {
      break;
    }
    const n = Math.min(aBuf.length, bBuf.length);
    for (let i = 0; i < n; i++) {
      if (aBuf[i] !== bBuf[i]) {
        return { equal: false, mismatchAt: pos + i, aBytes, bBytes };
      }
    }
    aBuf = aBuf.subarray(n);
    bBuf = bBuf.subarray(n);
    pos += n;
  }
  if (aBuf.length !== 0 || bBuf.length !== 0) {
    void label;
    return { equal: false, mismatchAt: pos, aBytes, bBytes };
  }
  return { equal: true, mismatchAt: -1, aBytes, bBytes };
}

/** 回读 /metadata，与源归档中的 HEAD 载荷（偏移 64 起）逐字节比对并校验 SHA。 */
async function verifyMetadataRoundTrip(
  baseUrl: string,
  archivePath: string,
  expectedLength: number,
  expectedSha: string,
): Promise<string> {
  const res = await fetch(`${baseUrl}/metadata`);
  if (res.status !== 200) {
    throw new Failures(`/metadata 返回 ${res.status}`);
  }
  const len = Number(res.headers.get('content-length'));
  if (len !== expectedLength) {
    throw new Failures(`元数据 content-length=${len}，期望 ${expectedLength}`);
  }
  if (res.headers.get('x-metadata-sha256') !== expectedSha) {
    throw new Failures('元数据响应头 SHA-256 与源载荷不一致');
  }
  const source = (await open(archivePath, 'r')).createReadStream({
    start: 64,
    end: 64 + expectedLength - 1,
    highWaterMark: 256 * 1024,
  });
  const cmp = await compareStreams(res.body as AsyncIterable<Uint8Array>, source, 'metadata');
  if (!cmp.equal) {
    throw new Failures(`元数据在偏移 ${cmp.mismatchAt} 处与源不一致`);
  }
  if (cmp.aBytes !== expectedLength) {
    throw new Failures(`元数据回读 ${cmp.aBytes} 字节，期望 ${expectedLength}`);
  }
  return `${expectedLength} 字节逐字节一致`;
}

interface Rdr1Stream {
  manifest: { frames: Array<{ type: string; offset: number; length: number }>; dataIncluded?: boolean };
  data: AsyncIterable<Buffer>;
}

/** 流式解析 RDR1：先取 manifest，再把剩余字节作为数据流。 */
async function openRdr1(res: Response): Promise<Rdr1Stream> {
  if (res.status !== 200) {
    throw new Failures(`查询返回 ${res.status}: ${await res.text()}`);
  }
  const reader = res.body!.getReader();
  let head = Buffer.alloc(0);
  let manifestLen = -1;
  while (manifestLen < 0 || head.length < 8 + manifestLen) {
    const { value, done } = await reader.read();
    if (done) {
      throw new Failures('RDR1 响应在 manifest 完成前结束');
    }
    head = Buffer.concat([head, Buffer.from(value)]);
    if (head.length >= 8) {
      if (head.subarray(0, 4).toString('ascii') !== 'RDR1') {
        throw new Failures('响应不是 RDR1 格式');
      }
      manifestLen = head.readUInt32LE(4);
    }
  }
  const manifest = JSON.parse(head.subarray(8, 8 + manifestLen).toString('utf8')) as Rdr1Stream['manifest'];
  let pending = head.subarray(8 + manifestLen);
  async function* data(): AsyncGenerator<Buffer> {
    if (pending.length > 0) {
      const out = pending;
      pending = Buffer.alloc(0);
      yield out;
    }
    for (;;) {
      const { value, done } = await reader.read();
      if (done) {
        return;
      }
      yield Buffer.from(value);
    }
  }
  return { manifest, data: data() };
}

/** 抽样校验区段数据与生成器模式一致（逐 1 KiB 一个样本）。 */
async function verifySegmentData(
  baseUrl: string,
  offset: number,
  length: number,
): Promise<void> {
  const res = await fetch(`${baseUrl}/range?offset=${offset}&length=${length}`);
  const rdr1 = await openRdr1(res);
  const frames = rdr1.manifest.frames;
  if (frames.length !== 1 || frames[0]!.type !== 'data' || frames[0]!.length !== length) {
    throw new Failures(`帧结构异常: ${JSON.stringify(frames)}`);
  }
  let block = offset / BLOCK_SIZE;
  let inBlock = 0;
  let checked = 0;
  for await (const buf of rdr1.data) {
    for (let i = 0; i < buf.length; i++) {
      if ((checked & 1023) === 0) {
        const expected = patternByte(block, inBlock);
        if (buf[i] !== expected) {
          throw new Failures(
            `数据字节不匹配：磁盘偏移 ${offset + checked} 期望 ${expected} 实际 ${buf[i]}`,
          );
        }
      }
      checked++;
      inBlock++;
      if (inBlock === BLOCK_SIZE) {
        inBlock = 0;
        block++;
      }
    }
  }
  if (checked !== length) {
    throw new Failures(`数据回读 ${checked} 字节，期望 ${length}`);
  }
}

async function queryManifest(
  baseUrl: string,
  offset: number,
  length: number,
): Promise<{ frames: Array<{ type: string; offset: number; length: number }> }> {
  const res = await fetch(`${baseUrl}/range?offset=${offset}&length=${length}&metadata=1`);
  if (res.status !== 200) {
    throw new Failures(`查询返回 ${res.status}`);
  }
  const buf = Buffer.from(await res.arrayBuffer());
  if (buf.subarray(0, 4).toString('ascii') !== 'RDR1') {
    throw new Failures('响应不是 RDR1 格式');
  }
  const manifestLen = buf.readUInt32LE(4);
  return JSON.parse(buf.subarray(8, 8 + manifestLen).toString('utf8'));
}

function fmtMiB(bytes: number): string {
  return `${(bytes / MiB).toFixed(1)} MiB`;
}

export async function runBigMetadataReplay(opts: BigOptions): Promise<BigCheck[]> {
  const checks: BigCheck[] = [];
  const record = async (name: string, fn: () => void | Promise<void>): Promise<void> => {
    try {
      await fn();
      checks.push({ name, ok: true, detail: '通过' });
    } catch (err) {
      checks.push({ name, ok: false, detail: err instanceof Error ? err.message : String(err) });
    }
  };

  const gen = join(opts.projectDir, 'dist', 'generate.js');
  const goodArchive = join(opts.workDir, 'big-good.sax1');
  const badArchive = join(opts.workDir, 'big-bad-meta.sax1');
  const segSpec = `${opts.segOffset}:${opts.segLength}:pattern`;
  const common = [
    '--disk-size',
    String(opts.diskSize),
    '--gzip-level',
    '1',
    '--head-size',
    String(opts.metaBytes),
  ];
  await runNode(gen, [...common, '--out', goodArchive, '--seg', segSpec], opts.workDir);
  await runNode(
    gen,
    [...common, '--out', badArchive, '--seg', segSpec, '--bad', 'meta-tail'],
    opts.workDir,
  );
  const goodStat = await stat(goodArchive);
  const goodHeadSha = await fileRangeSha256(goodArchive, 64, opts.metaBytes);

  // ---- A. 合法归档 ------------------------------------------------------
  {
    const dataDir = join(opts.workDir, 'big-good-data');
    const server = await startServer(opts.projectDir, dataDir, opts.diskSize);
    checks.push({
      name: 'A 归档已生成',
      ok: true,
      detail: `${fmtMiB(goodStat.size)}（HEAD ${fmtMiB(opts.metaBytes)}）`,
    });
    try {
      const upload = await uploadWithConcurrentProbes(server.baseUrl, goodArchive, {
        ...opts,
        metaBytesOfUpload: opts.metaBytes,
      });
      await record('A 上传成功返回 200', () => {
        if (upload.status !== 200) {
          throw new Failures(`HTTP ${upload.status}: ${upload.bodyPreview}`);
        }
      });
      await record('A 成功回执含完整元数据长度与 SHA-256', () => {
        if (upload.metaLength !== opts.metaBytes) {
          throw new Failures(`回执 meta.length=${upload.metaLength}，期望 ${opts.metaBytes}`);
        }
        if (upload.metaSha !== goodHeadSha) {
          throw new Failures('回执 meta.sha256 与源载荷不一致');
        }
      });
      await record('A 成功回执内嵌的元数据与源 HEAD 载荷逐字节一致', () => {
        if (!upload.embeddedMetadataEqual) {
          throw new Failures(upload.embeddedMetadataError ?? '回执元数据不一致');
        }
      });
      await record('A 成功回执含区段结果（published）与 EOFA', () => {
        if (upload.outcomes?.length !== 1 || upload.outcomes[0]!.status !== 'published') {
          throw new Failures(`outcomes=${JSON.stringify(upload.outcomes)}`);
        }
        if (upload.eofReceived !== true) {
          throw new Failures(`eofReceived=${String(upload.eofReceived)}`);
        }
      });
      await record('A 上传未结束时完成 ≥3 次独立查询（均见发布前状态）', () => {
        if (upload.concurrentQueries < 3 || upload.prePublishQueries < 3) {
          throw new Failures(
            `并发查询 ${upload.concurrentQueries} 次，发布前 ${upload.prePublishQueries} 次`,
          );
        }
      });
      await record('A 上传未结束时 /metadata 独立返回错误、不阻塞上传', () => {
        if (upload.metadataProbeError) {
          throw new Failures(upload.metadataProbeError);
        }
      });
      await record('A /metadata 可完整逐字节回读元数据', async () => {
        const detail = await verifyMetadataRoundTrip(
          server.baseUrl,
          goodArchive,
          opts.metaBytes,
          goodHeadSha,
        );
        checks.push({ name: 'A 元数据回读详情', ok: true, detail });
      });
      await record('A 区段声明范围已原子发布为单帧 data', async () => {
        const m = await queryManifest(server.baseUrl, opts.segOffset, opts.segLength);
        if (m.frames.length !== 1 || m.frames[0]!.type !== 'data') {
          throw new Failures(`frames=${JSON.stringify(m.frames)}`);
        }
      });
      await record('A 区段数据字节与模式一致（抽样 32 MiB）', async () => {
        const bytes = Math.min(32 * MiB, opts.segLength);
        await verifySegmentData(server.baseUrl, opts.segOffset, bytes);
      });
      await record('A 区段之外仍为空洞', async () => {
        const m = await queryManifest(server.baseUrl, 0, opts.segOffset);
        if (m.frames.length !== 1 || m.frames[0]!.type !== 'hole') {
          throw new Failures(`frames=${JSON.stringify(m.frames)}`);
        }
      });
      const stats = (await (await fetch(`${server.baseUrl}/stats`)).json()) as {
        peakRssKiB: number;
      };
      checks.push({
        name: `A 峰值 RSS ≤ 192 MiB（实测 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB）`,
        ok: stats.peakRssKiB <= RSS_LIMIT_KIB,
        detail: `${stats.peakRssKiB} KiB`,
      });
    } finally {
      await stopServer(server);
    }
  }

  // ---- B. 仅元数据末尾损坏 ----------------------------------------------
  {
    const dataDir = join(opts.workDir, 'big-bad-data');
    const server = await startServer(opts.projectDir, dataDir, opts.diskSize);
    try {
      const upload = await uploadWithConcurrentProbes(server.baseUrl, badArchive, {
        ...opts,
        metaBytesOfUpload: opts.metaBytes,
      });
      await record('B 元数据末尾损坏时返回归档错误（4xx）', () => {
        if (upload.status < 400 || upload.status >= 500) {
          throw new Failures(`HTTP ${upload.status}: ${upload.bodyPreview}`);
        }
        if (!/HEAD|元数据|JSON|UTF-8/.test(upload.bodyPreview)) {
          throw new Failures(`错误信息未说明元数据问题: ${upload.bodyPreview}`);
        }
      });
      await record('B 上传未结束时完成 ≥3 次独立查询（均见空洞）', () => {
        if (upload.concurrentQueries < 3 || upload.prePublishQueries < 3) {
          throw new Failures(
            `并发查询 ${upload.concurrentQueries} 次，发布前 ${upload.prePublishQueries} 次`,
          );
        }
      });
      await record('B 原有字节/空洞保持原样（整盘仍为空洞）', async () => {
        const m = await queryManifest(server.baseUrl, 0, opts.diskSize);
        if (m.frames.length !== 1 || m.frames[0]!.type !== 'hole') {
          throw new Failures(`frames=${JSON.stringify(m.frames.slice(0, 4))}`);
        }
      });
      await record('B 未发布任何区段', async () => {
        const stats = (await (await fetch(`${server.baseUrl}/stats`)).json()) as {
          publishedSegments: number;
          corruptSegments: number;
        };
        if (stats.publishedSegments !== 0 || stats.corruptSegments !== 0) {
          throw new Failures(
            `published=${stats.publishedSegments} corrupt=${stats.corruptSegments}`,
          );
        }
      });
      await record('B 不留下元数据文件（/metadata 返回错误）', async () => {
        const res = await fetch(`${server.baseUrl}/metadata`);
        await res.arrayBuffer();
        if (res.status < 400) {
          throw new Failures(`/metadata 返回 ${res.status}`);
        }
      });
      await record('B 坏归档 HEAD 载荷的 SHA-256 确与合法版本不同', async () => {
        const badHeadSha = await fileRangeSha256(badArchive, 64, opts.metaBytes);
        if (badHeadSha === goodHeadSha) {
          throw new Failures('坏归档 HEAD 载荷与合法版本相同，未实际损坏');
        }
      });
      const stats = (await (await fetch(`${server.baseUrl}/stats`)).json()) as {
        peakRssKiB: number;
      };
      checks.push({
        name: `B 峰值 RSS ≤ 192 MiB（实测 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB）`,
        ok: stats.peakRssKiB <= RSS_LIMIT_KIB,
        detail: `${stats.peakRssKiB} KiB`,
      });
    } finally {
      await stopServer(server);
    }
  }

  return checks;
}
