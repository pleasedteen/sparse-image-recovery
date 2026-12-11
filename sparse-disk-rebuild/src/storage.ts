/**
 * 存储引擎：消费 SAX1 归档帧，维护块映射版本，提供带快照隔离的范围查询。
 *
 * 关键不变量：
 *  1. 区段在“完整解压 + gzip CRC/ISIZE 校验 + 展开长度核对”全部通过前，
 *     绝不修改当前块映射，查询在此期间持续返回旧版本状态。
 *  2. 校验通过后，区段内容已完整落盘，再复制块映射、一次性写入整个声明
 *     范围、原子切换版本指针——查询要么看到整段旧状态，要么看到整段新状态。
 *  3. 压缩流提前结束 / 长度不符 / 完整性失败时，把声明范围的每个块
 *     （无论此前是有效数据还是空洞）统一发布为损坏；范围之外不动。
 *  4. 查询开始时抓取版本快照与当时的区段注册表副本；已发布的区段文件
 *     不可变，因此快照在整个查询期间始终可读。
 */

import { createGunzip } from 'node:zlib';
import { createReadStream, createWriteStream, readFileSync } from 'node:fs';
import { rename, rm } from 'node:fs/promises';
import { once } from 'node:events';
import { join } from 'node:path';
import type { Readable } from 'node:stream';
import {
  BLOCK_SIZE,
  FRAME_EOFA,
  FRAME_HEAD,
  FRAME_SEGM,
  FrameHeader,
  ProtocolError,
  assertAligned,
} from './format.js';
import { HeadJsonInfo, HeadJsonValidator } from './head-json.js';
import { SaxReader } from './sax-reader.js';
import {
  BlockMapVersion,
  STATE_CORRUPT,
  blockState,
  createInitialVersion,
  publishRange,
} from './blockmap.js';

/** 单个 HEAD 清单的允许上限。仅作拒绝荒谬输入的保护，不参与常规内存预算。 */
const MAX_HEAD_PAYLOAD = 1024 * 1024 * 1024;

export interface SegmentRecord {
  id: number;
  path: string;
  offset: number;
  length: number;
}

export interface SegmentOutcome {
  segmentId: number;
  offset: number;
  expandedLength: number;
  status: 'published' | 'corrupt';
  reason?: string;
}

/**
 * HEAD 回执：元数据不在内存中展开，而是原样引用落盘的清单文件，
 * 逐字节回显给调用方（与上传的清单完全一致）。
 */
export interface HeadEcho {
  /** 清单文件路径（本次 ingest 的临时文件，由调用方负责清理） */
  path: string;
  /** 清单字节数 */
  byteLength: number;
  /** 顶层 diskSize（若清单中有数值该字段） */
  diskSize: number | null;
}

export interface IngestSummary {
  head: HeadEcho | null;
  outcomes: SegmentOutcome[];
  eofReceived: boolean;
}

/**
 * 摄入阶段的输入错误：请求报文本身不合法。服务端不改动镜像，连接可以
 * 继续复用；路由层把它映射为 400。
 */
export class InputError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InputError';
  }
}

function asInputError(err: unknown): InputError {
  if (err instanceof InputError) {
    return err;
  }
  if (err instanceof ProtocolError) {
    return new InputError(err.message);
  }
  return new InputError(err instanceof Error ? err.message : String(err));
}

/**
 * 本进程的峰值 RSS（KiB）。
 *
 * 不能用 process.resourceUsage().maxRSS：Linux 上 ru_maxrss 会跨 execve
 * 继承父进程的高水位，短命的子进程会“继承”父进程历史峰值，测出的数字
 * 与本进程无关。这里读取 /proc/self/status 的 VmHWM（内核维护的本进程
 * 真实最高驻留集），拿不到时退回 maxRSS。
 */
function peakResidentKiB(): number {
  try {
    const status = readFileSync('/proc/self/status', 'utf8');
    const m = /^VmHWM:\s+(\d+)\s+kB$/m.exec(status);
    if (m) {
      return Number(m[1]);
    }
  } catch {
    /* 非 Linux 或 /proc 不可用：退回 ru_maxrss */
  }
  return process.resourceUsage().maxRSS;
}

export type RangeFrame =
  | { type: 'hole'; offset: number; length: number }
  | { type: 'corrupt'; offset: number; length: number }
  | {
      type: 'data';
      offset: number;
      length: number;
      segmentId: number;
      /** 仅 includeData=true 时存在：该数据帧的实际字节流 */
      chunks?: AsyncIterable<Buffer>;
    };

export interface StorageStats {
  diskSize: number;
  blockSize: number;
  publishedSegments: number;
  corruptSegments: number;
  queries: number;
  bytesServed: number;
  peakRssKiB: number;
}

export class Storage {
  readonly diskSize: number;
  private readonly root: string;
  private currentVersion: BlockMapVersion;
  private readonly segments = new Map<number, SegmentRecord>();
  private nextSegmentId = 0;
  private nextHeadId = 0;
  private ingestMutex: Promise<unknown> = Promise.resolve();
  private published = 0;
  private corrupted = 0;
  private queries = 0;
  private bytesServed = 0;

  constructor(root: string, diskSize: number) {
    this.root = root;
    this.diskSize = diskSize;
    this.currentVersion = createInitialVersion(diskSize / BLOCK_SIZE);
  }

  /**
   * 串行化归档摄入，保证多个上传连接的帧顺序确定。
   *
   * 摄入期间出现的任何协议/输入错误都在这里统一折叠成 InputError，
   * 并且不触碰当前块映射：HEAD 或帧头不合法时镜像保持原样，后续归档
   * 仍可继续处理。SEGM 自身的校验失败不在此列——那是区段语义，按
   * “整段标记为损坏”处理，不计为输入错误。
   */
  ingest(reader: SaxReader): Promise<IngestSummary> {
    const task = this.ingestMutex.then(async () => {
      try {
        return await this.doIngest(reader);
      } catch (err) {
        throw asInputError(err);
      }
    });
    this.ingestMutex = task.catch(() => undefined);
    return task;
  }

  private async doIngest(reader: SaxReader): Promise<IngestSummary> {
    const summary: IngestSummary = { head: null, outcomes: [], eofReceived: false };

    const first = await reader.nextHeader();
    if (first === null) {
      throw new ProtocolError('空归档：缺少 HEAD 帧');
    }
    if (first.type !== FRAME_HEAD) {
      throw new ProtocolError('归档第一帧必须是 HEAD');
    }
    summary.head = await this.readHead(reader, first);

    for (;;) {
      const frame = await reader.nextHeader();
      if (frame === null) {
        break; // 连接在 EOFA 前结束：已处理的帧保持有效
      }
      if (frame.type === FRAME_EOFA) {
        if (frame.payloadLength !== 0) {
          throw new ProtocolError('EOFA 帧不允许携带载荷');
        }
        summary.eofReceived = true;
        break;
      }
      if (frame.type !== FRAME_SEGM) {
        throw new ProtocolError(`非法帧类型: ${frame.type as number}`);
      }
      summary.outcomes.push(await this.processSegment(reader, frame));
    }
    return summary;
  }

  /**
   * 流式读取 HEAD 清单：字节原样落盘（供回执逐项回显），同时边读边做
   * UTF-8 + JSON 语法校验。内存只占用固定大小的块，与清单大小无关。
   *
   * 校验失败会删除本次临时文件并抛出输入错误；由于 HEAD 尚未影响任何
   * 块映射或区段注册表，原镜像保持不变。
   */
  private async readHead(reader: SaxReader, header: FrameHeader): Promise<HeadEcho> {
    const byteLength = header.payloadLength;
    if (byteLength > MAX_HEAD_PAYLOAD) {
      throw new ProtocolError(`HEAD 载荷过大：${byteLength} 字节`);
    }
    const tmpPath = join(this.root, `head-${++this.nextHeadId}.json.tmp`);
    const validator = new HeadJsonValidator();
    let info: HeadJsonInfo | null = null;
    let failure: Error | null = null;
    const out = createWriteStream(tmpPath, { highWaterMark: 128 * 1024 });
    out.on('error', (err) => {
      failure ??= err;
    });

    try {
      for await (const chunk of reader.payload(byteLength)) {
        if (failure) {
          continue; // 仍然排空载荷，保持帧边界
        }
        try {
          validator.feed(chunk);
        } catch (err) {
          failure = err as Error;
          continue;
        }
        if (!out.write(chunk)) {
          // 写端出错时不会再有 drain，同时监听 close/error 以免悬挂
          await new Promise<void>((resolve) => {
            const settle = (): void => {
              out.off('drain', settle);
              out.off('close', settle);
              out.off('error', settle);
              resolve();
            };
            out.once('drain', settle);
            out.once('close', settle);
            out.once('error', settle);
          });
        }
      }
      if (!failure) {
        try {
          info = validator.finish();
        } catch (err) {
          failure = err as Error;
        }
      }
    } catch (err) {
      failure ??= err as Error;
    }

    await new Promise<void>((resolve) => {
      if (out.destroyed || out.closed || failure) {
        // 失败路径下直接销毁，callback 可能永远不会触发
        out.destroy();
        resolve();
      } else {
        out.end(() => resolve());
      }
    });

    if (failure) {
      await rm(tmpPath, { force: true });
      throw new ProtocolError(`HEAD 元数据非法：${failure.message}`);
    }

    if (info === null) {
      await rm(tmpPath, { force: true });
      throw new ProtocolError('HEAD 元数据非法：JSON 未完成');
    }
    const parsed = info as HeadJsonInfo;
    if (!parsed.isObject) {
      await rm(tmpPath, { force: true });
      throw new ProtocolError('HEAD 元数据必须是 JSON 对象');
    }
    if (parsed.diskSize !== null && parsed.diskSize !== this.diskSize) {
      await rm(tmpPath, { force: true });
      throw new ProtocolError(
        `HEAD 声明 diskSize=${parsed.diskSize} 与服务端 ${this.diskSize} 不一致`,
      );
    }
    return { path: tmpPath, byteLength, diskSize: parsed.diskSize };
  }

  private validateRange(header: FrameHeader): void {
    if (header.expandedLength <= 0) {
      throw new ProtocolError('SEGM 展开长度必须为正数');
    }
    assertAligned(header.offset, header.expandedLength);
    if (header.offset + header.expandedLength > this.diskSize) {
      throw new ProtocolError(
        `区段范围 [${header.offset}, +${header.expandedLength}) 超出磁盘容量 ${this.diskSize}`,
      );
    }
    if (header.payloadLength === 0) {
      throw new ProtocolError('SEGM 压缩载荷为空');
    }
  }

  private async processSegment(reader: SaxReader, header: FrameHeader): Promise<SegmentOutcome> {
    this.validateRange(header);
    const id = ++this.nextSegmentId;
    const tmpPath = join(this.root, `seg-${id}.tmp`);
    const finalPath = join(this.root, `seg-${id}.data`);
    const out = createWriteStream(tmpPath, { highWaterMark: 128 * 1024 });
    const gunzip = createGunzip();

    let failure: Error | null = null;
    let expanded = 0;

    gunzip.on('error', (err) => {
      failure ??= err;
    });
    gunzip.on('data', (chunk: Buffer) => {
      expanded += chunk.length;
      if (!out.write(chunk)) {
        // 磁盘慢于网络：反压到 gunzip，进而通过 write() 返回值反压到 socket
        gunzip.pause();
        out.once('drain', () => gunzip.resume());
      }
    });
    out.on('error', (err) => {
      failure ??= err;
    });

    // 流式喂入压缩字节；即使 gunzip 已失败，也要把本帧载荷排空，帧边界才不会错位。
    // 连接在帧传输中途被截断时，reader 抛出的错误同样按“校验失败”处理：
    // 帧头已声明边界，整个声明范围都要标记为损坏。
    try {
      for await (const chunk of reader.payload(header.payloadLength)) {
        if (failure) {
          continue;
        }
        if (!gunzip.write(chunk)) {
          await new Promise<void>((resolve) => {
            const settle = (): void => {
              gunzip.off('drain', settle);
              gunzip.off('error', settle);
              resolve();
            };
            gunzip.once('drain', settle);
            gunzip.once('error', settle);
          });
        }
      }
    } catch (err) {
      failure ??= err as Error;
    }

    gunzip.end();
    if (!gunzip.destroyed) {
      try {
        await once(gunzip, 'close');
      } catch (err) {
        failure ??= err as Error;
      }
    }
    await new Promise<void>((resolve) => {
      if (out.destroyed || out.closed) {
        resolve();
      } else {
        out.end(() => resolve());
      }
    });

    if (!failure && expanded !== header.expandedLength) {
      failure = new ProtocolError(
        `展开长度不符：声明 ${header.expandedLength}，实际 ${expanded}`,
      );
    }

    if (failure) {
      await rm(tmpPath, { force: true });
      // 整个声明范围（含旧数据与空洞位置）一次性发布为损坏
      this.currentVersion = publishRange(
        this.currentVersion,
        id,
        header.offset,
        header.expandedLength,
        STATE_CORRUPT,
      );
      this.corrupted++;
      return {
        segmentId: id,
        offset: header.offset,
        expandedLength: header.expandedLength,
        status: 'corrupt',
        reason: failure.message,
      };
    }

    await rename(tmpPath, finalPath);
    const record: SegmentRecord = {
      id,
      path: finalPath,
      offset: header.offset,
      length: header.expandedLength,
    };
    this.segments.set(id, record);
    this.currentVersion = publishRange(
      this.currentVersion,
      id,
      header.offset,
      header.expandedLength,
      id,
    );
    this.published++;
    return {
      segmentId: id,
      offset: header.offset,
      expandedLength: header.expandedLength,
      status: 'published',
    };
  }

  /**
   * 范围查询。开始时抓取版本快照；随后所有状态判断与数据读取都基于该
   * 不可变快照，单次查询不会观察到区段更新的中间态。
   *
   * includeData=false 时只产出元数据帧（用于轻量一致性探测）。
   */
  async *readRange(
    offset: number,
    length: number,
    includeData: boolean,
  ): AsyncGenerator<RangeFrame> {
    assertAligned(offset, length);
    if (offset < 0 || length <= 0 || offset + length > this.diskSize) {
      throw new ProtocolError(
        `查询范围 [${offset}, +${length}) 非法（磁盘容量 ${this.diskSize}）`,
      );
    }
    this.queries++;

    const snapshot = this.currentVersion;
    const segmentSnapshot = new Map(this.segments);
    const firstBlock = offset / BLOCK_SIZE;
    const blockCount = length / BLOCK_SIZE;

    let runState = blockState(snapshot, firstBlock);
    let runStartBlock = firstBlock;
    let runBlocks = 1;

    const emitRun = function* (
      this: Storage,
      endBlock: number,
    ): Generator<RangeFrame> {
      const runOffset = runStartBlock * BLOCK_SIZE;
      const runLength = (endBlock - runStartBlock) * BLOCK_SIZE;
      if (runState === 0) {
        yield { type: 'hole', offset: runOffset, length: runLength };
      } else if (runState === STATE_CORRUPT) {
        yield { type: 'corrupt', offset: runOffset, length: runLength };
      } else {
        const seg = segmentSnapshot.get(runState);
        if (!seg) {
          // 理论不可达：快照中的有效 id 必在注册表内
          yield { type: 'corrupt', offset: runOffset, length: runLength };
          return;
        }
        const frame: RangeFrame = {
          type: 'data',
          offset: runOffset,
          length: runLength,
          segmentId: seg.id,
        };
        if (includeData) {
          const startInSeg = runOffset - seg.offset;
          const stream: Readable = createReadStream(seg.path, {
            start: startInSeg,
            end: startInSeg + runLength - 1,
            highWaterMark: 128 * 1024,
          });
          frame.chunks = {
            [Symbol.asyncIterator]: () => {
              const iter = (stream as AsyncIterable<Buffer>)[Symbol.asyncIterator]();
              return {
                next: async () => {
                  const r = await iter.next();
                  if (!r.done) {
                    this.bytesServed += r.value.length;
                  }
                  return r;
                },
              };
            },
          };
        }
        yield frame;
      }
    }.bind(this);

    for (let b = firstBlock + 1; b < firstBlock + blockCount; b++) {
      const state = blockState(snapshot, b);
      if (state === runState) {
        runBlocks++;
        continue;
      }
      yield* emitRun(runStartBlock + runBlocks);
      runState = state;
      runStartBlock = b;
      runBlocks = 1;
    }
    yield* emitRun(runStartBlock + runBlocks);
  }

  stats(): StorageStats {
    return {
      diskSize: this.diskSize,
      blockSize: BLOCK_SIZE,
      publishedSegments: this.published,
      corruptSegments: this.corrupted,
      queries: this.queries,
      bytesServed: this.bytesServed,
      peakRssKiB: peakResidentKiB(),
    };
  }
}
