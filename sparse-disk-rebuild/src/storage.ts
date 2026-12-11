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
import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { rename, rm } from 'node:fs/promises';
import { once } from 'node:events';
import { join } from 'node:path';
import type { WriteStream } from 'node:fs';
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
import { StreamingJsonValidator, JsonFormatError } from './head-manifest.js';
import {
  BlockMapVersion,
  STATE_CORRUPT,
  blockState,
  createInitialVersion,
  publishRange,
} from './blockmap.js';

/** HEAD 载荷不超过该值时沿用 Buffer + JSON.parse 的快路径（保持旧行为）。 */
const HEAD_INLINE_LIMIT = 4 * 1024 * 1024;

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

export interface HeadArtifact {
  /** 原始 HEAD 清单字节在磁盘上的不可变副本（供回执流式读回） */
  path: string;
  length: number;
  sha256: string;
  diskSize?: number;
}

export interface IngestSummary {
  head: Record<string, unknown> | null;
  /** 大清单走流式路径时，head 只含描述符；原始字节通过 headArtifact 回读 */
  headArtifact: HeadArtifact | null;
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

  /** 串行化归档摄入，保证多个上传连接的帧顺序确定。 */
  ingest(reader: SaxReader): Promise<IngestSummary> {
    const task = this.ingestMutex.then(() => this.doIngest(reader));
    this.ingestMutex = task.catch(() => undefined);
    return task;
  }

  private async doIngest(reader: SaxReader): Promise<IngestSummary> {
    const summary: IngestSummary = {
      head: null,
      headArtifact: null,
      outcomes: [],
      eofReceived: false,
    };

    const first = await reader.nextHeader();
    if (first === null) {
      throw new ProtocolError('空归档：缺少 HEAD 帧');
    }
    if (first.type !== FRAME_HEAD) {
      throw new ProtocolError('归档第一帧必须是 HEAD');
    }
    await this.consumeHead(reader, first, summary);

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
   * 消费 HEAD 帧载荷。
   *
   * 小清单走 Buffer + JSON.parse（行为与旧版完全一致，解析后的对象进入
   * JSON 回执）；超大清单（如 224 MiB 采集明细）全程分块：喂给流式 JSON
   * 校验器、累计 SHA-256、同时落盘为不可变清单文件，内存中只有小块。
   * 任何 JSON 语法错误（包括“只有最后一个字节写错”）都抛 ProtocolError，
   * 此时尚未处理任何 SEGM，块映射与既有镜像内容原样保留。
   */
  private async consumeHead(
    reader: SaxReader,
    header: FrameHeader,
    summary: IngestSummary,
  ): Promise<void> {
    const length = header.payloadLength;

    if (length <= HEAD_INLINE_LIMIT) {
      const headBuf = await reader.take(length);
      let head: Record<string, unknown>;
      try {
        head = JSON.parse(headBuf.toString('utf8')) as Record<string, unknown>;
      } catch (err) {
        throw new ProtocolError(
          `HEAD 清单不是合法 JSON：${err instanceof Error ? err.message : String(err)}`,
        );
      }
      if (typeof head.diskSize === 'number' && head.diskSize !== this.diskSize) {
        throw new ProtocolError(
          `HEAD 声明 diskSize=${head.diskSize} 与服务端 ${this.diskSize} 不一致`,
        );
      }
      summary.head = head;
      const sha256 = createHash('sha256').update(headBuf).digest('hex');
      summary.headArtifact = await this.persistHeadArtifact(headBuf, length, sha256);
      return;
    }

    const id = ++this.nextHeadId;
    const tmpPath = join(this.root, `head-${id}.manifest.tmp`);
    const finalPath = join(this.root, `head-${id}.manifest`);
    const out = createWriteStream(tmpPath, { highWaterMark: 128 * 1024 });
    const hash = createHash('sha256');
    const validator = new StreamingJsonValidator();
    let received = 0;

    try {
      for await (const chunk of reader.payload(length)) {
        received += chunk.length;
        hash.update(chunk);
        // 先校验再落盘：末字节错误会在这里抛出，临时文件随后删除。
        validator.feed(chunk);
        await writeChunkWithBackpressure(out, chunk);
      }
      validator.finish();
    } catch (err) {
      await rm(tmpPath, { force: true }).catch(() => undefined);
      if (err instanceof ProtocolError) {
        throw err;
      }
      if (err instanceof JsonFormatError) {
        throw new ProtocolError(`HEAD 清单不是合法 JSON：${err.message}`);
      }
      throw new ProtocolError(
        `HEAD 清单读取失败：${err instanceof Error ? err.message : String(err)}`,
      );
    }

    if (received !== length) {
      await rm(tmpPath, { force: true }).catch(() => undefined);
      throw new ProtocolError(`HEAD 载荷长度不符：声明 ${length}，实收 ${received}`);
    }

    await endWriteStream(out);
    await rename(tmpPath, finalPath);

    const diskSize = validator.diskSize;
    if (typeof diskSize === 'number' && diskSize !== this.diskSize) {
      throw new ProtocolError(
        `HEAD 声明 diskSize=${diskSize} 与服务端 ${this.diskSize} 不一致`,
      );
    }

    const sha256 = hash.digest('hex');
    summary.head = {
      format: 'SAX1',
      manifestLength: length,
      sha256,
      validatedJson: true,
      ...(diskSize !== undefined ? { diskSize } : {}),
    };
    summary.headArtifact = { path: finalPath, length, sha256, diskSize };
  }

  private async persistHeadArtifact(
    data: Buffer,
    length: number,
    sha256: string,
  ): Promise<HeadArtifact> {
    const id = ++this.nextHeadId;
    const finalPath = join(this.root, `head-${id}.manifest`);
    await new Promise<void>((resolve, reject) => {
      const out = createWriteStream(finalPath, { highWaterMark: 128 * 1024 });
      out.on('error', reject);
      out.end(data, () => resolve());
    });
    return { path: finalPath, length, sha256 };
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

/** 写入一个块并在写缓冲满时等待 drain，把磁盘反压传回上传链路。 */
async function writeChunkWithBackpressure(out: WriteStream, chunk: Buffer): Promise<void> {
  if (out.destroyed) {
    throw new Error('HEAD 清单文件写入流已关闭');
  }
  if (out.write(chunk)) {
    return;
  }
  await new Promise<void>((resolve, reject) => {
    const cleanup = (): void => {
      out.removeListener('drain', onDrain);
      out.removeListener('error', onError);
    };
    const onDrain = (): void => {
      cleanup();
      resolve();
    };
    const onError = (err: Error): void => {
      cleanup();
      reject(err);
    };
    out.once('drain', onDrain);
    out.once('error', onError);
  });
}

function endWriteStream(out: WriteStream): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    out.once('error', reject);
    out.end(() => resolve());
  });
}
