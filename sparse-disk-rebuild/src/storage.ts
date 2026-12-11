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
import { SaxReader } from './sax-reader.js';
import { HeadMetadataValidator } from './head-metadata.js';
import {
  BlockMapVersion,
  STATE_CORRUPT,
  blockState,
  createInitialVersion,
  publishRange,
} from './blockmap.js';

/** HEAD 元数据上限：防止恶意帧头声明天文数字拖垮磁盘/排空时间。 */
const MAX_HEAD_BYTES = 1024 * 1024 * 1024;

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
 * HEAD 处理结果：
 *   - metaPath：HEAD 载荷按原字节落盘的路径（绝不整段进内存）；
 *   - length：载荷字节数；
 *   - sha256：载荷原字节的 SHA-256（十六进制）；
 *   - diskSize：顶层 diskSize 字段（数字时）。
 */
export interface HeadInfo {
  metaPath: string;
  length: number;
  sha256: string;
  diskSize: number | null;
}

export interface IngestSummary {
  meta: {
    /** 元数据总字节数 */
    length: number;
    /** 元数据原字节的 SHA-256 */
    sha256: string;
    /** 顶层 diskSize（若元数据含该数字字段） */
    diskSize: number | null;
  };
  outcomes: SegmentOutcome[];
  eofReceived: boolean;
  /** 内部字段：HEAD 原字节文件路径（不参与 JSON 输出，回执中流式嵌入）。 */
  headPath?: string;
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
  private ingestMutex: Promise<unknown> = Promise.resolve();
  private published = 0;
  private corrupted = 0;
  private queries = 0;
  private bytesServed = 0;
  private headMetaPath: string | null = null;
  private headMetaLength = 0;
  private headMetaSha = '';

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
      meta: { length: 0, sha256: '', diskSize: null },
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

    // HEAD 载荷按原字节流式落盘并做增量校验：元数据可能高达数百 MiB，
    // 绝不整体读入内存。校验失败时仍先把归档剩余部分丢弃式排空，再抛
    // 归档错误，避免客户端看到连接重置而非结构化错误。
    const head = await this.ingestHead(reader, first.payloadLength);
    summary.meta = { length: head.length, sha256: head.sha256, diskSize: head.diskSize };
    this.headMetaPath = head.metaPath;
    this.headMetaLength = head.length;
    this.headMetaSha = head.sha256;

    try {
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
    } catch (err) {
      await reader.drain();
      throw err;
    }
    summary.headPath = this.headMetaPath ?? undefined;
    return summary;
  }

  /**
   * 流式读取并校验 HEAD 载荷：
   *   - 原字节写入 metaPath（供 /metadata 完整回读），同时累计 SHA-256；
   *   - HeadMetadataValidator 增量校验 UTF-8 与 JSON 语法并提取 diskSize。
   * 全程只持有数个小块，内存与元数据大小无关。
   */
  private async ingestHead(reader: SaxReader, payloadLength: number): Promise<HeadInfo> {
    if (payloadLength <= 0) {
      throw new ProtocolError('HEAD 帧元数据为空');
    }
    if (payloadLength > MAX_HEAD_BYTES) {
      await reader.drain();
      throw new ProtocolError(
        `HEAD 元数据过大：${payloadLength} 字节（上限 ${MAX_HEAD_BYTES}）`,
      );
    }
    const metaPath = join(this.root, 'head.json');
    const out = createWriteStream(metaPath, { highWaterMark: 128 * 1024 });
    const hash = createHash('sha256');
    const validator = new HeadMetadataValidator();
    let written = 0;
    let failure: Error | null = null;

    out.on('error', (err) => {
      failure ??= err;
    });

    const writeOut = async (chunk: Buffer): Promise<void> => {
      hash.update(chunk);
      written += chunk.length;
      validator.write(chunk);
      if (!out.write(chunk)) {
        await new Promise<void>((resolve, reject) => {
          const onDrain = (): void => {
            out.off('error', onError);
            resolve();
          };
          const onError = (err: Error): void => {
            out.off('drain', onDrain);
            reject(err);
          };
          out.once('drain', onDrain);
          out.once('error', onError);
        });
      }
    };

    try {
      for await (const chunk of reader.payload(payloadLength)) {
        if (failure) {
          continue; // 落盘失败：继续排空，保持帧边界
        }
        try {
          await writeOut(chunk);
        } catch (err) {
          failure ??= err as Error;
        }
      }
    } catch (err) {
      failure ??= err as Error;
    }

    await new Promise<void>((resolve) => {
      if (out.destroyed || out.closed) {
        resolve();
      } else {
        out.end(() => resolve());
      }
    });

    if (failure) {
      await rm(metaPath, { force: true });
      await reader.drain();
      throw failure instanceof ProtocolError
        ? failure
        : new ProtocolError(`HEAD 元数据落盘失败: ${failure.message}`);
    }

    let metaError: Error | null = null;
    if (written !== payloadLength) {
      metaError = new ProtocolError(
        `HEAD 载荷长度不符：声明 ${payloadLength}，实际 ${written}`,
      );
    } else {
      try {
        validator.end();
      } catch (err) {
        metaError = err as Error;
      }
    }
    if (metaError === null && !validator.rootIsObject) {
      metaError = new ProtocolError('HEAD 元数据必须是 JSON 对象');
    }
    if (metaError === null && validator.diskSize !== null && validator.diskSize !== this.diskSize) {
      metaError = new ProtocolError(
        `HEAD 声明 diskSize=${validator.diskSize} 与服务端 ${this.diskSize} 不一致`,
      );
    }
    if (metaError) {
      await rm(metaPath, { force: true });
      await reader.drain();
      throw metaError;
    }

    return {
      metaPath,
      length: written,
      sha256: hash.digest('hex'),
      diskSize: validator.diskSize,
    };
  }

  /** 已接收 HEAD 元数据的原字节路径、长度与 SHA-256（供 /metadata 回读）。 */
  headMetadata(): { path: string; length: number; sha256: string } | null {
    if (this.headMetaPath === null || this.headMetaLength === 0) {
      return null;
    }
    return {
      path: this.headMetaPath,
      length: this.headMetaLength,
      sha256: this.headMetaSha,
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
      peakRssKiB: peakRssKiB(),
    };
  }
}

/**
 * 本进程“从启动到现在”的峰值 RSS（KiB）。
 *
 * Linux 上 `process.resourceUsage().maxRSS` 会继承 fork 时父进程的 RSS
 * 高水位（测量结果取决于启动者当时的内存占用），并不能代表本进程自身
 * 的峰值。`/proc/self/status` 的 VmHWM 才是本进程的高水位标记，因此优先
 * 使用它；其他平台退回 resourceUsage().maxRSS。
 */
export function peakRssKiB(): number {
  try {
    const status = readFileSync('/proc/self/status', 'utf8');
    const m = /^VmHWM:\s+(\d+)\s+kB/m.exec(status);
    if (m) {
      return Number(m[1]);
    }
  } catch {
    /* 非 Linux 或无 /proc：退回 resourceUsage */
  }
  return process.resourceUsage().maxRSS;
}
