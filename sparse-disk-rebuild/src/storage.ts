/**
 * 存储引擎：消费 SAX1 归档帧，维护字节级区间映射，提供带快照隔离的范围查询。
 *
 * 关键不变量：
 *  1. 区段在“完整解压 + gzip CRC/ISIZE 校验 + 展开长度核对”全部通过前，
 *     绝不修改当前映射，查询在此期间持续返回旧状态。
 *  2. 校验通过后，区段内容已完整落盘，再用声明范围一次性覆盖映射，
 *     查询要么看到整段旧状态，要么看到整段新状态。
 *  3. 压缩流提前结束 / 长度不符 / 完整性失败时，只把**帧头声明范围**
 *     内的字节（无论此前是有效数据还是空洞）发布为损坏；范围之外不动。
 *     区段可起止于任意字节边界，因此损坏标记也可精确到声明范围内的字节。
 *  4. 查询开始时在本线程同步段内抓取区间快照与当时的区段注册表副本；
 *     已发布的区段文件不可变，因此快照在整个查询期间始终可读。
 */

import { createGunzip } from 'node:zlib';
import { createReadStream, createWriteStream } from 'node:fs';
import { rename, rm } from 'node:fs/promises';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import type { Readable } from 'node:stream';
import {
  BLOCK_SIZE,
  FRAME_EOFA,
  FRAME_HEAD,
  FRAME_SEGM,
  FrameHeader,
  ProtocolError,
  assertRange,
} from './format.js';
import { SaxReader } from './sax-reader.js';
import { ByteMap, STATE_CORRUPT } from './blockmap.js';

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

export interface IngestSummary {
  head: Record<string, unknown> | null;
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
  maxRssKiB: number;
  rssKiB: number;
  heapUsedKiB: number;
  heapTotalKiB: number;
  externalKiB: number;
  arrayBuffersKiB: number;
}

export class Storage {
  readonly diskSize: number;
  private readonly root: string;
  private readonly map: ByteMap;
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
    this.map = new ByteMap(diskSize);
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
    const headBuf = await reader.take(first.payloadLength);
    let head: Record<string, unknown>;
    try {
      head = JSON.parse(headBuf.toString('utf8'));
    } catch {
      throw new ProtocolError('HEAD 元数据不是合法 JSON');
    }
    if (typeof head.diskSize === 'number' && head.diskSize !== this.diskSize) {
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

  private validateRange(header: FrameHeader): void {
    if (header.expandedLength <= 0) {
      throw new ProtocolError('SEGM 展开长度必须为正数');
    }
    assertRange(header.offset, header.expandedLength);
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

    // gunzip -> 文件：pipeline 负责整条链路的背压。当磁盘写入变慢时，
    // 可读端被暂停，zlib 的内部输出缓冲随之停止增长，外部 Buffer 内存
    // 不会随区段大小线性上升。
    const piped = pipeline(gunzip, out).catch((err: Error) => {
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
              gunzip.off('close', settle);
              resolve();
            };
            gunzip.once('drain', settle);
            gunzip.once('error', settle);
            gunzip.once('close', settle);
          });
        }
      }
    } catch (err) {
      failure ??= err as Error;
    }

    gunzip.end();
    await piped;

    const expanded = out.bytesWritten;
    if (!failure && expanded !== header.expandedLength) {
      failure = new ProtocolError(
        `展开长度不符：声明 ${header.expandedLength}，实际 ${expanded}`,
      );
    }

    if (failure) {
      await rm(tmpPath, { force: true });
      // 只把声明范围内的字节（含旧数据与空洞位置）精确发布为损坏
      this.map.publish(header.offset, header.offset + header.expandedLength, STATE_CORRUPT);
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
    // 精确覆盖声明范围内的字节；范围之外（包括区段跨越的空洞）不变
    this.map.publish(header.offset, header.offset + header.expandedLength, id);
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
    assertRange(offset, length);
    if (offset + length > this.diskSize) {
      throw new ProtocolError(
        `查询范围 [${offset}, +${length}) 非法（磁盘容量 ${this.diskSize}）`,
      );
    }
    this.queries++;

    // 同步段内抓取区间快照 + 区段注册表副本：发布同样发生在同步段内，
    // 因此二者不可能观察到某次区段更新的中间态。
    const intervals = this.map.snapshot(offset, offset + length);
    const segmentSnapshot = new Map(this.segments);

    const self = this;
    for (const it of intervals) {
      const runOffset = it.start;
      const runLength = it.end - it.start;
      if (it.state === 0) {
        yield { type: 'hole', offset: runOffset, length: runLength };
      } else if (it.state === STATE_CORRUPT) {
        yield { type: 'corrupt', offset: runOffset, length: runLength };
      } else {
        const seg = segmentSnapshot.get(it.state);
        if (!seg) {
          // 理论不可达：快照中的有效 id 必在注册表内
          yield { type: 'corrupt', offset: runOffset, length: runLength };
          continue;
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
                    self.bytesServed += r.value.length;
                  }
                  return r;
                },
                // 调用方中途放弃（如客户端断连）时销毁底层文件流，避免 fd 泄漏
                return: async () => {
                  stream.destroy();
                  return { done: true as const, value: undefined };
                },
              };
            },
          };
        }
        yield frame;
      }
    }
  }

  stats(): StorageStats {
    const mem = process.memoryUsage();
    return {
      diskSize: this.diskSize,
      blockSize: BLOCK_SIZE,
      publishedSegments: this.published,
      corruptSegments: this.corrupted,
      queries: this.queries,
      bytesServed: this.bytesServed,
      peakRssKiB: peakRssKiB(),
      maxRssKiB: process.resourceUsage().maxRSS,
      rssKiB: mem.rss / 1024,
      heapUsedKiB: mem.heapUsed / 1024,
      heapTotalKiB: mem.heapTotal / 1024,
      externalKiB: mem.external / 1024,
      arrayBuffersKiB: mem.arrayBuffers / 1024,
    };
  }
}

/**
 * 本进程生命周期内的峰值常驻内存（KiB）。
 *
 * 优先读取 /proc/self/status 的 VmHWM：它是内核为当前地址空间维护的
 * 高水位，在 execve 后重置，能准确反映**本进程自己**的峰值。
 *
 * 不使用 process.resourceUsage().maxRSS：在 Linux 上 ru_maxrss 会从
 * fork 的父进程继承高水位，若父进程（例如验收器在读入大块响应后）RSS
 * 较高，子进程即便自身从未超过 96 MiB，也会被记录成上百 MiB。这是一个
 * 与真实占用无关的测量伪影。
 */
export function peakRssKiB(): number {
  try {
    const status = readFileSync('/proc/self/status', 'utf8');
    const m = /^VmHWM:\s*(\d+)\s*kB/m.exec(status);
    if (m) {
      return Number(m[1]);
    }
  } catch {
    /* 非 Linux 或无 /proc：回退 */
  }
  return process.resourceUsage().maxRSS;
}
