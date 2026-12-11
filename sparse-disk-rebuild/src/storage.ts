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
import { createReadStream, createWriteStream } from 'node:fs';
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
import { SaxReader } from './sax-reader.js';
import { ManifestValidator } from './manifest.js';
import {
  BlockMapVersion,
  STATE_CORRUPT,
  blockState,
  createInitialVersion,
  publishRange,
} from './blockmap.js';

/** HEAD 清单上限：256 MiB 采集清单是目标场景，留一倍余量。 */
export const MAX_HEAD_BYTES = 512 * 1024 * 1024;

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

/** HEAD 帧的回执：原始 JSON 文本按序保留，不在服务端重组。 */
export interface HeadEcho {
  /** 原始清单字节数（不含帧头） */
  byteLength: number;
  /** 回放原始清单文本（按 UTF-8 分块，保持字节顺序） */
  chunks: AsyncIterable<Buffer>;
  /** 回执写出完毕后释放磁盘上的清单临时文件 */
  release(): Promise<void>;
}

export interface IngestSummary {
  head: HeadEcho | null;
  outcomes: SegmentOutcome[];
  eofReceived: boolean;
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

/** 等待可写流自然结束（不强制冲刷，调用方随后会检查错误）。 */
function endWritable(stream: import('node:fs').WriteStream): Promise<void> {
  return new Promise((resolve) => {
    if (stream.destroyed || stream.closed) {
      resolve();
      return;
    }
    stream.end(() => resolve());
  });
}

export class Storage {
  readonly diskSize: number;
  private readonly root: string;
  private currentVersion: BlockMapVersion;
  private readonly segments = new Map<number, SegmentRecord>();
  private nextSegmentId = 0;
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

  /** 串行化归档摄入，保证多个上传连接的帧顺序确定。 */
  ingest(reader: SaxReader): Promise<IngestSummary> {
    const task = this.ingestMutex.then(() => this.doIngest(reader));
    this.ingestMutex = task.then(
      () => undefined,
      () => undefined,
    );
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
    summary.head = await this.ingestHead(reader, first);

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
   * HEAD 清单可能高达数百 MiB：边接收边做流式 JSON 校验，同时原样落盘。
   * 校验失败立即删除临时文件并报格式错误；此时未注册任何文件，后续帧
   * 一律不会处理，磁盘映射保持不变。
   */
  private async ingestHead(reader: SaxReader, header: FrameHeader): Promise<HeadEcho> {
    if (header.payloadLength === 0) {
      throw new ProtocolError('HEAD 元数据为空');
    }
    if (header.payloadLength > MAX_HEAD_BYTES) {
      throw new ProtocolError(
        `HEAD 元数据过大：${header.payloadLength} 字节（上限 ${MAX_HEAD_BYTES}）`,
      );
    }
    const id = ++this.nextSegmentId;
    const tmpPath = join(this.root, `head-${id}.json`);
    const out = createWriteStream(tmpPath, { highWaterMark: 128 * 1024 });
    const validator = new ManifestValidator();

    let failure: Error | null = null;
    out.on('error', (err) => {
      failure ??= err;
    });

    try {
      for await (const chunk of reader.payload(header.payloadLength)) {
        if (failure) {
          continue;
        }
        validator.write(chunk);
        if (!out.write(chunk)) {
          await once(out, 'drain');
        }
      }
      await endWritable(out);
    } catch (err) {
      failure ??= err as Error;
      out.destroy();
    }

    if (failure) {
      await rm(tmpPath, { force: true });
      throw failure;
    }

    let info;
    try {
      info = validator.end();
    } catch (err) {
      await rm(tmpPath, { force: true });
      throw err;
    }
    if (info.diskSize !== undefined && info.diskSize !== this.diskSize) {
      await rm(tmpPath, { force: true });
      throw new ProtocolError(
        `HEAD 声明 diskSize=${info.diskSize} 与服务端 ${this.diskSize} 不一致`,
      );
    }

    const path = tmpPath;
    return {
      byteLength: info.byteLength,
      chunks: {
        [Symbol.asyncIterator]: () => {
          const stream: Readable = createReadStream(path, { highWaterMark: 128 * 1024 });
          return (stream as AsyncIterable<Buffer>)[Symbol.asyncIterator]();
        },
      },
      release: () => rm(path, { force: true }),
    };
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
      peakRssKiB: process.resourceUsage().maxRSS,
    };
  }
}
