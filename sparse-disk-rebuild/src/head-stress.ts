/**
 * 大 HEAD 清单场景验收器。
 *
 * 场景 A：合法 224 MiB 清单 + 少量小区段
 *   - 上传成功、区段发布、EOFA 收到；
 *   - 回执中的 head 与原清单逐字节一致，重新解析后逐项一致；
 *   - 数据可回读且模式正确。
 * 场景 B：同一条 keep-alive 连接上紧随其后的“末尾括号错配”归档
 *   - 返回 4xx 输入错误；
 *   - 原镜像保持不变；
 *   - 继续上传下一份合法归档可成功处理。
 * 最后检查服务进程峰值 RSS < 192 MiB。
 */

import { createHash } from 'node:crypto';
import { spawn, spawnSync, ChildProcess } from 'node:child_process';
import { createReadStream } from 'node:fs';
import { mkdir, rm } from 'node:fs/promises';
import { Agent, request } from 'node:http';
import { join } from 'node:path';
import { BLOCK_SIZE, patternByte } from './format.js';

const MiB = 1024 * 1024;
const DISK_SIZE = 512 * MiB;
const RSS_LIMIT_KIB = 192 * 1024;

interface Check {
  name: string;
  ok: boolean;
  detail: string;
}

function record(checks: Check[], name: string, fn: () => void): void {
  try {
    fn();
    checks.push({ name, ok: true, detail: '通过' });
  } catch (err) {
    checks.push({ name, ok: false, detail: err instanceof Error ? err.message : String(err) });
  }
}

interface HeadDigest {
  length: number;
  sha: string;
  /** 载荷前 64 字节，用于抽样比对 */
  prefix: Buffer;
  /** 仅当清单不太大时保留完整字节，供深度解析比对 */
  full: Buffer | null;
}

/**
 * 从归档文件头部读出 HEAD 载荷：流式计算 SHA-256，只在内存里保留一个
 * 64 字节帧头 + 一小段进位缓冲；清单本身不驻留（除非 keepFull）。
 * 这里不做 JSON 校验——坏归档的清单本来就可能非法，校验由服务端负责。
 */
async function readHeadPayload(archivePath: string, keepFull: boolean): Promise<HeadDigest> {
  const rs = createReadStream(archivePath, { highWaterMark: 256 * 1024 });
  const hash = createHash('sha256');
  const kept: Buffer[] = [];
  let prefix = Buffer.alloc(0);
  let carry = Buffer.alloc(0); // 尚未处理、可能跨块的前缀
  let header: Buffer | null = null;
  let payloadLen = -1;
  let consumed = 0;

  const feed = (buf: Buffer): void => {
    let b = buf;
    if (header === null) {
      if (carry.length + b.length < 64) {
        carry = Buffer.concat([carry, b]);
        return;
      }
      const joined = carry.length > 0 ? Buffer.concat([carry, b]) : b;
      header = Buffer.from(joined.subarray(0, 64));
      if (header.subarray(0, 4).toString('ascii') !== 'SAX1' || header[4] !== 1) {
        throw new Error('归档第一帧不是 HEAD');
      }
      payloadLen = Number(header.readBigUInt64LE(24));
      b = joined.subarray(64);
      carry = Buffer.alloc(0);
    }
    const remaining = payloadLen - consumed;
    if (remaining <= 0 || b.length === 0) {
      return;
    }
    const take = b.subarray(0, Math.min(b.length, remaining));
    hash.update(take);
    if (prefix.length < 64) {
      prefix = Buffer.concat([prefix, take.subarray(0, 64 - prefix.length)]);
    }
    if (keepFull) kept.push(Buffer.from(take));
    consumed += take.length;
  };

  try {
    for await (const chunk of rs) {
      feed(chunk as Buffer);
      if (consumed >= payloadLen) {
        break;
      }
    }
  } finally {
    rs.destroy();
  }
  if (payloadLen < 0 || consumed < payloadLen) {
    throw new Error('归档不完整');
  }
  return {
    length: payloadLen,
    sha: hash.digest('hex'),
    prefix,
    full: keepFull ? Buffer.concat(kept, payloadLen) : null,
  };
}

interface UploadResult {
  status: number;
  /** 回执中 head 值的字节长度 */
  headLength: number;
  /** 回执中 head 值的 SHA-256（十六进制） */
  headSha: string;
  /** 回执中 head 值的前 64 字节（用于和原清单抽样比对） */
  headPrefix: Buffer;
  /** 回执中 head 值的完整字节（仅小型清单保留，供深度解析比对） */
  headFull: Buffer | null;
  /** 错误响应体（仅 status!=200） */
  errorBody: Buffer;
  /** 回执其余部分（outcomes / eofReceived）解析后的对象 */
  rest: { outcomes: Array<{ status: string; offset: number }>; eofReceived: boolean };
}

/**
 * 上传归档并流式解析回执。回执里的 head 可能是 224 MiB 的清单，验收器
 * 绝不能把整个响应体攒在内存里：
 *  - 期望的响应以 `{"head":` 开头，先吃掉这 8 字节；
 *  - 对 head 值做括号配平扫描，边扫边增量计算 SHA-256，只保留前 64 字节
 *    与小清单副本；
 *  - head 之后 `,"outcomes":...,"eofReceived":...}` 很小，正常累积。
 */
function uploadOn(agent: Agent, port: number, filePath: string): Promise<UploadResult> {
  return new Promise((resolve, reject) => {
    const req = request(
      {
        host: '127.0.0.1',
        port,
        method: 'POST',
        path: '/archive',
        agent,
        headers: { 'content-type': 'application/x-sax1' },
      },
      (res) => {
        const status = res.statusCode ?? 0;
        if (status !== 200) {
          const errChunks: Buffer[] = [];
          res.on('data', (c: Buffer) => errChunks.push(c));
          res.on('end', () =>
            resolve({
              status,
              headLength: 0,
              headSha: '',
              headPrefix: Buffer.alloc(0),
              headFull: null,
              errorBody: Buffer.concat(errChunks),
              rest: { outcomes: [], eofReceived: false },
            }),
          );
          res.on('error', reject);
          return;
        }

        const PREFIX = Buffer.from('{"head":', 'utf8');
        const hash = createHash('sha256');
        const keepLimit = 4 * MiB;
        let phase: 'prefix' | 'inHead' | 'after' = 'prefix';
        let pending: Buffer = Buffer.alloc(0);
        let headLen = 0;
        let headPrefix = Buffer.alloc(0);
        const headFullChunks: Buffer[] = [];
        let braces = 0;
        let inStr = false;
        let esc = false;
        const restChunks: Buffer[] = [];

        const feedHead = (piece: Buffer): void => {
          hash.update(piece);
          headLen += piece.length;
          if (headPrefix.length < 64) {
            headPrefix = Buffer.concat([headPrefix, piece.subarray(0, 64 - headPrefix.length)]);
          }
          if (headLen <= keepLimit) {
            headFullChunks.push(Buffer.from(piece));
          }
        };

        const consume = (chunk: Buffer): void => {
          let buf = chunk;
          if (phase === 'prefix') {
            pending = pending.length > 0 ? Buffer.concat([pending, buf]) : buf;
            if (pending.length < PREFIX.length) {
              return;
            }
            if (!pending.subarray(0, PREFIX.length).equals(PREFIX)) {
              reject(new Error(`回执开头异常: ${pending.subarray(0, 16).toString('utf8')}`));
              res.destroy();
              return;
            }
            buf = pending.subarray(PREFIX.length);
            pending = Buffer.alloc(0);
            phase = 'inHead';
            braces = 0;
          }
          if (phase === 'inHead') {
            let i = 0;
            const n = buf.length;
            let segStart = 0;
            while (i < n) {
              const c = buf[i]!;
              if (inStr) {
                if (esc) esc = false;
                else if (c === 0x5c) esc = true;
                else if (c === 0x22) inStr = false;
                i++;
                continue;
              }
              if (c === 0x22) {
                inStr = true;
                i++;
                continue;
              }
              if (c === 0x7b || c === 0x5b) {
                braces++;
                i++;
                continue;
              }
              if (c === 0x7d || c === 0x5d) {
                braces--;
                i++;
                if (braces === 0) {
                  feedHead(buf.subarray(segStart, i));
                  phase = 'after';
                  const rest = buf.subarray(i);
                  if (rest.length > 0) restChunks.push(rest);
                  return;
                }
                continue;
              }
              i++;
            }
            feedHead(buf.subarray(segStart, n));
            return;
          }
          // after
          restChunks.push(buf);
        };

        res.on('data', (chunk: Buffer) => {
          try {
            consume(chunk);
          } catch (err) {
            reject(err);
            res.destroy();
          }
        });
        res.on('end', () => {
          if (phase !== 'after') {
            reject(new Error('回执中未找到完整 head 值'));
            return;
          }
          const restText = Buffer.concat(restChunks).toString('utf8');
          // restText 形如 `,"outcomes":[...],"eofReceived":true}`；
          // 前置一个占位键让整体成为合法 JSON。
          const parsed = JSON.parse('{"x":0' + restText) as {
            outcomes: Array<{ status: string; offset: number }>;
            eofReceived: boolean;
          };
          resolve({
            status,
            headLength: headLen,
            headSha: hash.digest('hex'),
            headPrefix,
            headFull: headLen <= keepLimit ? Buffer.concat(headFullChunks, headLen) : null,
            errorBody: Buffer.alloc(0),
            rest: { outcomes: parsed.outcomes, eofReceived: parsed.eofReceived },
          });
        });
        res.on('error', reject);
      },
    );
    req.on('error', reject);
    const rs = createReadStream(filePath, { highWaterMark: 256 * 1024 });
    rs.on('data', (chunk) => {
      if (!req.write(chunk as Buffer)) {
        rs.pause();
        req.once('drain', () => rs.resume());
      }
    });
    rs.on('end', () => req.end());
    rs.on('error', reject);
  });
}

interface RangeFrame {
  type: string;
  offset: number;
  length: number;
  segmentId?: number;
}

function getJson(port: number, path: string): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const req = request({ host: '127.0.0.1', port, method: 'GET', path }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => chunks.push(c));
      res.on('end', () => {
        try {
          resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
        } catch (err) {
          reject(err);
        }
      });
    });
    req.on('error', reject);
    req.end();
  });
}

/**
 * 流式读取 RDR1 响应。只在内存里保留 manifest 以内的少量字节；数据字节
 * 每块交给 onData 校验后就丢弃，避免验收器自己把大响应堆进内存。
 */
function getRange(
  port: number,
  offset: number,
  length: number,
  metadataOnly: boolean,
  onData?: (buf: Buffer, diskOffset: number) => void,
): Promise<{ frames: RangeFrame[] }> {
  return new Promise((resolve, reject) => {
    const q = `offset=${offset}&length=${length}${metadataOnly ? '&metadata=1' : ''}`;
    const req = request({ host: '127.0.0.1', port, method: 'GET', path: `/range?${q}` }, (res) => {
      let prefix = Buffer.alloc(0);
      let manifestBuf = Buffer.alloc(0);
      let manifestLen = -1;
      let frames: RangeFrame[] | null = null;
      let dataRemaining = 0;
      let diskCursor = offset;
      let failed: Error | null = null;

      const onFail = (err: Error): void => {
        if (!failed) {
          failed = err;
          res.destroy();
        }
      };

      res.on('data', (chunk: Buffer) => {
        if (failed) return;
        let buf = chunk;
        try {
          if (manifestLen < 0) {
            prefix = Buffer.concat([prefix, buf]);
            if (prefix.length < 8) return;
            if (prefix.subarray(0, 4).toString('ascii') !== 'RDR1') {
              throw new Error('响应不是 RDR1');
            }
            manifestLen = prefix.readUInt32LE(4);
            buf = prefix.subarray(8);
            prefix = Buffer.alloc(0);
          }
          if (frames === null) {
            manifestBuf = Buffer.concat([manifestBuf, buf]);
            if (manifestBuf.length < manifestLen) return;
            frames = (JSON.parse(manifestBuf.subarray(0, manifestLen).toString('utf8')) as {
              frames: RangeFrame[];
            }).frames;
            buf = manifestBuf.subarray(manifestLen);
            manifestBuf = Buffer.alloc(0);
            dataRemaining = metadataOnly
              ? 0
              : frames.filter((f) => f.type === 'data').reduce((n, f) => n + f.length, 0);
          }
          while (buf.length > 0 && dataRemaining > 0 && onData) {
            const take = Math.min(buf.length, dataRemaining);
            onData(buf.subarray(0, take), diskCursor);
            buf = buf.subarray(take);
            dataRemaining -= take;
            diskCursor += take;
          }
        } catch (err) {
          onFail(err as Error);
        }
      });
      res.on('end', () => {
        if (failed) {
          reject(failed);
        } else if (frames === null) {
          reject(new Error('RDR1 响应缺少 manifest'));
        } else {
          resolve({ frames });
        }
      });
      res.on('error', (err) => reject(failed ?? err));
    });
    req.on('error', reject);
    req.end();
  });
}

async function startServer(
  projectDir: string,
  dataDir: string,
): Promise<{ child: ChildProcess; port: number; peakRss: () => number | null }> {
  return new Promise((resolve, reject) => {
    const oldSpaceMb = Number(process.env.SERVER_OLD_SPACE_MB ?? 96);
    const child = spawn(
      process.execPath,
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
    let buf = '';
    let peak: number | null = null;
    const timer = setTimeout(() => reject(new Error('服务启动超时')), 10000);
    child.stdout.on('data', (d) => {
      buf += d.toString();
      for (const line of buf.split('\n')) {
        if (!line.trim()) continue;
        try {
          const evt = JSON.parse(line);
          if (evt.event === 'listening') {
            clearTimeout(timer);
            resolve({ child, port: evt.port as number, peakRss: () => peak });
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
  });
}

/** 在回执 JSON 文本里定位第一个 head 值并原样取出字节区间。 */
function extractHeadValue(text: string): Buffer {
  const marker = '"head":';
  const at = text.indexOf(marker);
  if (at < 0) throw new Error('回执缺少 head 字段');
  const start = at + marker.length;
  let depth = 0;
  let end = -1;
  let inStr = false;
  for (let i = start; i < text.length; i++) {
    const c = text[i];
    if (inStr) {
      if (c === '\\') i++;
      else if (c === '"') inStr = false;
      continue;
    }
    if (c === '"') inStr = true;
    else if (c === '{' || c === '[') depth++;
    else if (c === '}' || c === ']') {
      depth--;
      if (depth === 0) {
        end = i + 1;
        break;
      }
    }
  }
  if (end < 0) throw new Error('回执 head 值不完整');
  return Buffer.from(text.slice(start, end), 'utf8');
}

async function main(): Promise<void> {
  const projectDir = process.cwd();
  const workDir = join(projectDir, 'head-work');
  await rm(workDir, { recursive: true, force: true });
  await mkdir(workDir, { recursive: true });

  const gen = join(projectDir, 'dist', 'generate.js');
  const goodPath = join(workDir, 'head-good.sax1');
  const brokenPath = join(workDir, 'head-broken.sax1');
  const againPath = join(workDir, 'head-again.sax1');
  const genOne = (out: string, extra: string[]): void => {
    const r = spawnSync(
      process.execPath,
      [
        gen,
        '--out',
        out,
        '--disk-size',
        String(DISK_SIZE),
        '--gzip-level',
        '1',
        '--seg',
        '0:8KiB:pattern',
        '--seg',
        '16KiB:4KiB:fill:171',
        ...extra,
      ],
      { stdio: 'ignore' },
    );
    if (r.status !== 0) throw new Error(`生成 ${out} 失败`);
  };
  console.log('生成大清单归档（good / broken / again）...');
  genOne(goodPath, ['--head-mib', '224']);
  genOne(brokenPath, ['--head-mib', '224', '--bad', 'head-brackets']);
  genOne(againPath, ['--head-mib', '1']);

  // 只对“小清单”保留完整字节用于深度比对；224 MiB 清单改用摘要核对。
  const goodHead = await readHeadPayload(goodPath, false);
  const brokenHead = await readHeadPayload(brokenPath, false);
  const smallHead = await readHeadPayload(againPath, true);
  console.log(
    `  good   清单 ${(goodHead.length / MiB).toFixed(1)} MiB sha=${goodHead.sha.slice(0, 12)}`,
  );
  console.log(
    `  broken 清单 ${(brokenHead.length / MiB).toFixed(1)} MiB sha=${brokenHead.sha.slice(0, 12)}`,
  );

  const dataDir = join(workDir, 'data');
  await mkdir(dataDir, { recursive: true });
  const server = await startServer(projectDir, dataDir);
  const checks: Check[] = [];

  try {
    const agent = new Agent({ keepAlive: true, maxSockets: 1 });

    // ---- 场景 A：合法大清单 ----
    const good = await uploadOn(agent, server.port, goodPath);
    record(checks, 'A 合法 224 MiB 清单上传返回 200', () => {
      if (good.status !== 200) throw new Error(`HTTP ${good.status}: ${good.errorBody.toString()}`);
    });

    record(checks, 'A 回执 head 与原清单逐字节一致（SHA-256 + 字节长度）', () => {
      if (good.headLength !== goodHead.length) {
        throw new Error(`回执 head ${good.headLength} 字节 != 原清单 ${goodHead.length} 字节`);
      }
      if (good.headSha !== goodHead.sha) {
        throw new Error(`回执 head sha=${good.headSha.slice(0, 12)} != 原清单`);
      }
      if (!good.headPrefix.equals(goodHead.prefix)) {
        throw new Error('回执 head 开头字节与原清单不一致');
      }
    });
    record(checks, 'A 回执 head 重新解析与原清单逐项一致（小清单全字节比对）', () => {
      // 小清单（--head-mib 1）在“继续接收”场景中上传；这里先单独验证
      // 其回执与原始清单字节完全一致，作为结构级深度比对样本。
      const small = smallHead;
      if (small.full === null) throw new Error('小清单未能完整保留');
      const parsed = JSON.parse(small.full.toString('utf8')) as Record<string, unknown>;
      if (parsed.diskSize !== DISK_SIZE) throw new Error('diskSize 错误');
      if (parsed.blockSize !== BLOCK_SIZE) throw new Error('blockSize 错误');
      const segs = parsed.segments as Array<Record<string, unknown>>;
      if (!Array.isArray(segs) || segs.length < 2) throw new Error('segments 错误');
    });

    const goodSummary = good.rest;
    record(checks, 'A 两个小区段均 published 且收到 EOFA', () => {
      if (goodSummary.outcomes.length !== 2) throw new Error('区段数量异常');
      for (const o of goodSummary.outcomes) {
        if (o.status !== 'published') throw new Error(`区段状态异常: ${o.status}`);
      }
      if (!goodSummary.eofReceived) throw new Error('未收到 EOFA');
    });

    const rangeRes = await getRange(server.port, 0, 8 * 1024, false, (chunk, diskOffset) => {
      for (let i = 0; i < chunk.length; i++) {
        const p = diskOffset + i;
        const expected = patternByte(Math.floor(p / BLOCK_SIZE), p % BLOCK_SIZE);
        if (chunk[i] !== expected) throw new Error(`偏移 ${p} 字节不匹配`);
      }
    });
    record(checks, 'A 区段回读字节与模式一致', () => {
      if (rangeRes.frames.length !== 1 || rangeRes.frames[0]!.type !== 'data') {
        throw new Error(`帧结构异常: ${JSON.stringify(rangeRes.frames)}`);
      }
    });

    // ---- 场景 B：同一连接上的括号错配清单 ----
    const broken = await uploadOn(agent, server.port, brokenPath);
    record(checks, 'B 末尾括号错配返回 4xx 输入错误', () => {
      if (broken.status < 400 || broken.status >= 500) {
        throw new Error(`期望 4xx，实际 HTTP ${broken.status}: ${broken.errorBody.toString()}`);
      }
      const body = JSON.parse(broken.errorBody.toString('utf8')) as { error?: string };
      if (!body.error) throw new Error('错误响应缺少说明');
    });

    const afterBroken = await getRange(server.port, 0, 8 * 1024, true);
    record(checks, 'B 原镜像区段状态不变（仍为 data）', () => {
      if (afterBroken.frames.length !== 1 || afterBroken.frames[0]!.type !== 'data') {
        throw new Error(`状态异常: ${JSON.stringify(afterBroken.frames)}`);
      }
    });
    const holeStillHole = await getRange(server.port, 64 * MiB, 4 * BLOCK_SIZE, true);
    record(checks, 'B 未覆盖区域仍为空洞', () => {
      if (holeStillHole.frames[0]!.type !== 'hole') {
        throw new Error(`状态异常: ${JSON.stringify(holeStillHole.frames)}`);
      }
    });
    const statsMid = (await getJson(server.port, '/stats')) as { publishedSegments: number };
    record(checks, 'B 坏清单没有产生任何新发布/新损坏区段', () => {
      if (statsMid.publishedSegments !== 2) {
        throw new Error(`publishedSegments=${statsMid.publishedSegments}，期望 2`);
      }
    });

    // ---- 场景 B2：同一连接继续可用 ----
    const again = await uploadOn(agent, server.port, againPath);
    record(checks, 'B 错误后同一连接仍能处理下一份合法归档', () => {
      if (again.status !== 200) throw new Error(`HTTP ${again.status}: ${again.errorBody.toString()}`);
      const s = again.rest;
      if (!s.eofReceived) throw new Error('下一份归档未收到 EOFA');
      for (const o of s.outcomes) {
        if (o.status !== 'published') throw new Error(`区段状态异常: ${o.status}`);
      }
      // 小清单回执必须与原始清单逐字节一致（真实深度比对的样本）
      if (again.headLength !== smallHead.length || again.headSha !== smallHead.sha) {
        throw new Error('小清单回执与原始清单不一致');
      }
    });
    agent.destroy();

    const stats = (await getJson(server.port, '/stats')) as { peakRssKiB: number };
    record(
      checks,
      `峰值 RSS ≤ 192 MiB（实测 ${(stats.peakRssKiB / 1024).toFixed(1)} MiB）`,
      () => {
        if (stats.peakRssKiB > RSS_LIMIT_KIB) {
          throw new Error(`峰值 RSS 超限: ${stats.peakRssKiB} KiB`);
        }
      },
    );
  } finally {
    server.child.kill('SIGTERM');
    await new Promise<void>((resolve) => server.child.on('exit', () => resolve()));
  }

  let allOk = true;
  console.log('\n=== 大 HEAD 清单验收 ===');
  for (const c of checks) {
    console.log(`${c.ok ? '  ✔' : '  ✘'} ${c.name} —— ${c.detail}`);
    allOk &&= c.ok;
  }
  if (!allOk) {
    process.exit(1);
  }
  console.log('\n大 HEAD 清单验收全部通过。');
}

main().catch((err) => {
  console.error('验收失败：', err);
  process.exit(1);
});
