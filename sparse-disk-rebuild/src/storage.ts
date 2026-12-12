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
import { SaxReader } from './sax-reader.js';
import { ManifestParser } from './manifest-parser.js';
import {
  BlockMapVersion,
  STATE_CORRUPT,
  blockState,
  createInitialVersion,
  publishRange,
} from './blockmap.js';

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
 * HEAD 清单的回执透传句柄：清单原始 UTF-8 JSON 字节已逐块落盘
 * （不进入 V8 堆），回执以 `{"head":<原始 JSON>,...}` 的方式流式写出，
 * 因此任意大的扩展字段都能原样进入回执，而服务进程 RSS 与清单大小无关。
 */
export interface HeadManifest {
  rawPath: string;
  rawLength: number;
  diskSize?: number;
  blockSize?: number;
}

export interface IngestSummary {
  head: HeadManifest | null;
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
  /**
   * 进程峰值 RSS（KiB）。Linux 上取内核 /proc/self/status 的 VmHWM——
   * 这是与外部 ps//proc 采样一致的权威驻留峰值；某些沙箱/容器环境下
   * process.resourceUsage().maxRSS（getrusage ru_maxrss）对被派生的
   * 服务进程会出现与真实驻留不符的虚高读数。非 Linux 退回 maxRSS。
   */
  peakRssKiB: number;
  /** process.resourceUsage().maxRSS 原始值（诊断用） */
  rusageMaxRssKiB: number;
  /** 采样时刻的内存明细（KiB），用于内存预算诊断 */
  rssKiB: number;
  /** 内核 /proc/self/status 的 VmHWM（进程真实驻留峰值，KiB） */
  procHwmKiB: number;
  heapUsedKiB: number;
  heapTotalKiB: number;
  externalKiB: number;
  arrayBuffersKiB: number;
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
    const summary: IngestSummary = { head: null, outcomes: [], eofReceived: false };

    const first = await reader.nextHeader();
    if (first === null) {
      throw new ProtocolError('空归档：缺少 HEAD 帧');
    }
    if (first.type !== FRAME_HEAD) {
      throw new ProtocolError('归档第一帧必须是 HEAD');
    }
    // 大清单（可达 224 MiB 甚至更大）全程流式：原始字节落盘供回执原样
    // 透传，增量 JSON 扫描器同步校验语法并提取 diskSize，内存与清单大小无关。
    const head = await this.receiveHead(reader, first);
    if (head.diskSize !== undefined && head.diskSize !== this.diskSize) {
      await this.releaseHead(head);
      throw new ProtocolError(
        `HEAD 声明 diskSize=${head.diskSize} 与服务端 ${this.diskSize} 不一致`,
      );
    }
    summary.head = head;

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
   * 流式接收 HEAD 载荷：
   *  - 每块原始字节写入 `head-<id>.json`（回执把该文件作为 JSON 片段
   *    原样嵌入响应，扩展字段无需解析进 V8 堆即可完整回传）；
   *  - 同一块文本经流式 UTF-8 解码后喂给 ManifestParser，整份清单的
   *    JSON 语法（含最后一个字符才暴露的错误）在传输过程中被完整校验；
   *  - 任一步失败都删除半成品文件并向上抛 ProtocolError：此时尚未进入
   *    SEGM 循环，块映射不会有任何改变，互斥链也会随 Promise  rejection
   *    自动释放，下一批上传不受影响。
   */
  private async receiveHead(
    reader: SaxReader,
    header: FrameHeader,
  ): Promise<HeadManifest> {
    const id = ++this.nextHeadId;
    const rawPath = join(this.root, `head-${id}.json`);
    const out = createWriteStream(rawPath, { highWaterMark: 128 * 1024 });
    const decoder = new TextDecoder('utf-8', { fatal: true });
    const parser = new ManifestParser();
    let streamError: Error | null = null;
    out.on('error', (err) => {
      streamError = err;
    });

    const writeChunk = (chunk: Buffer): Promise<void> =>
      new Promise<void>((resolve, reject) => {
        if (streamError) {
          reject(streamError);
          return;
        }
        if (out.write(chunk)) {
          resolve();
          return;
        }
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

    try {
      for await (const chunk of reader.payload(header.payloadLength)) {
        if (streamError) {
          throw streamError;
        }
        let text: string;
        try {
          text = decoder.decode(chunk, { stream: true });
        } catch (err) {
          throw new ProtocolError(
            `HEAD 清单不是合法 UTF-8：${(err as Error).message}`,
          );
        }
        parser.push(text);
        // 先让解析（纯 CPU、块级）完成，再落盘；写盘背压会反向节流上传
        await writeChunk(chunk);
      }
      let tail: string;
      try {
        tail = decoder.decode();
      } catch (err) {
        throw new ProtocolError(
          `HEAD 清单不是合法 UTF-8：${(err as Error).message}`,
        );
      }
      if (tail.length > 0) {
        parser.push(tail);
      }
      const meta = parser.finish();
      await new Promise<void>((resolve, reject) => {
        out.end(() => resolve());
        out.once('error', reject);
      });
      return { rawPath, rawLength: header.payloadLength, ...meta };
    } catch (err) {
      out.destroy();
      await rm(rawPath, { force: true }).catch(() => undefined);
      throw err;
    }
  }

  /** 回执发送完毕（或发送失败）后删除清单原始字节暂存文件。 */
  async releaseHead(head: HeadManifest | null): Promise<void> {
    if (!head) {
      return;
    }
    await rm(head.rawPath, { force: true }).catch(() => undefined);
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
    const mem = process.memoryUsage();
    const rusageMaxRssKiB = process.resourceUsage().maxRSS;
    let procHwmKiB = rusageMaxRssKiB;
    try {
      const status = readFileSync('/proc/self/status', 'utf8');
      const m = /VmHWM:\s+(\d+)\s+kB/.exec(status);
      if (m) procHwmKiB = Number(m[1]);
    } catch {
      /* 非 Linux 或 /proc 不可用时退回 resourceUsage */
    }
    return {
      diskSize: this.diskSize,
      blockSize: BLOCK_SIZE,
      publishedSegments: this.published,
      corruptSegments: this.corrupted,
      queries: this.queries,
      bytesServed: this.bytesServed,
      peakRssKiB: procHwmKiB,
      rusageMaxRssKiB,
      rssKiB: Math.round(mem.rss / 1024),
      procHwmKiB,
      heapUsedKiB: Math.round(mem.heapUsed / 1024),
      heapTotalKiB: Math.round(mem.heapTotal / 1024),
      externalKiB: Math.round(mem.external / 1024),
      arrayBuffersKiB: Math.round(mem.arrayBuffers / 1024),
    };
  }
}
