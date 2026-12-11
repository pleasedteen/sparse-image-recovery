/**
 * 存储引擎：消费 SAX1 归档帧，维护块映射版本，提供带快照隔离的范围查询。
 *
 * 关键不变量：
 *  1. 区段（或整组片段）在“完整解压 + gzip CRC/ISIZE 校验 + 展开长度核对”
 *     全部通过前，绝不修改当前块映射，查询在此期间持续返回旧版本状态。
 *  2. 单片段（SAX1 旧格式）校验通过后内容已完整落盘，再复制块映射、
 *     一次性写入整个声明范围、原子切换版本指针——查询要么看到整段旧状态，
 *     要么看到整段新状态。
 *  3. 压缩流提前结束 / 长度不符 / 完整性失败时，把声明范围的每个块
 *     （无论此前是有效数据还是空洞）统一发布为损坏；范围之外不动。
 *  4. 成组交付（GRP1）：组内片段各自独立压缩与校验，结果只暂存；整组
 *     收齐（遇到下一个 GRP1/EOFA/连接干净关闭）时，把全部片段范围在
 *     同一份块映射副本上按送达顺序一次性写入并原子切换——重叠处以后片
 *     为准，单次查询只能看到整组发布前或发布后的状态，绝不会看到半组。
 *     组目录（manifest）损坏时不依赖目录内容：帧头仍能界定帧边界，
 *     排空该组全部片段载荷后整组跳过、不留任何标记，继续接收下一组。
 *  5. 查询开始时抓取版本快照与当时的区段注册表副本；已发布的区段文件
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
  FRAME_GRP,
  FRAME_HEAD,
  FRAME_SEGM,
  FrameHeader,
  GroupManifestSegment,
  ProtocolError,
  assertAligned,
  parseGroupManifest,
} from './format.js';
import { SaxReader } from './sax-reader.js';
import {
  BlockMapVersion,
  PendingRange,
  STATE_CORRUPT,
  blockState,
  createInitialVersion,
  publishRange,
  publishRanges,
} from './blockmap.js';

export interface SegmentRecord {
  id: number;
  path: string;
  offset: number;
  length: number;
}

export interface SegmentOutcome {
  segmentId: number;
  /** 所属组 id；0 表示 SAX1 旧格式的无组片段。 */
  groupId: number;
  offset: number;
  expandedLength: number;
  /** published=已落盘并随组（或立即）发布；corrupt=声明范围标坏；skipped=组目录损坏被整组跳过 */
  status: 'published' | 'corrupt' | 'skipped';
  reason?: string;
}

export interface GroupOutcome {
  groupId: number;
  /** applied=整组收齐并原子发布；skipped=目录损坏，整组跳过 */
  status: 'applied' | 'skipped';
  segments: number;
  reason?: string;
}

export interface IngestSummary {
  head: Record<string, unknown> | null;
  outcomes: SegmentOutcome[];
  groups: GroupOutcome[];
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
  skippedSegments: number;
  groupsApplied: number;
  groupsSkipped: number;
  queries: number;
  bytesServed: number;
  peakRssKiB: number;
}

/** 组内单个片段的暂存处理结果（整组收齐前不接触当前块映射）。 */
interface PendingEntry {
  outcome: SegmentOutcome;
  /** 校验通过且已 rename 的不可变区段文件；坏片段为 null */
  record: SegmentRecord | null;
}

/** 一个正在接收中的组。 */
interface ActiveGroup {
  groupId: number;
  /** 目录可信：false 时整组片段只排空、不落盘、不发布 */
  trusted: boolean;
  /** 目录声明（trusted 时存在），按声明顺序排列 */
  manifest: GroupManifestSegment[] | null;
  /** 已实际收到的 SEGM 帧数量 */
  received: number;
  entries: PendingEntry[];
  skipReason?: string;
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
  private skipped = 0;
  private groupsApplied = 0;
  private groupsSkipped = 0;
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
      outcomes: [],
      groups: [],
      eofReceived: false,
    };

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

    let active: ActiveGroup | null = null;
    for (;;) {
      const frame = await reader.nextHeader();
      if (frame === null) {
        if (active) {
          summary.groups.push(this.finalizeGroup(active, summary.outcomes));
        }
        break; // 连接在 EOFA 前结束：已发布的帧/组保持有效
      }
      if (frame.type === FRAME_EOFA) {
        if (frame.payloadLength !== 0) {
          throw new ProtocolError('EOFA 帧不允许携带载荷');
        }
        if (active) {
          summary.groups.push(this.finalizeGroup(active, summary.outcomes));
          active = null;
        }
        summary.eofReceived = true;
        break;
      }
      if (frame.type === FRAME_GRP) {
        // 组边界明确：先收齐并发布上一组（无需等待整个上传结束），
        // 再开始接收新组。新组尚未判定期间，查询读回的仍是旧镜像。
        if (active) {
          summary.groups.push(this.finalizeGroup(active, summary.outcomes));
        }
        active = await this.beginGroup(reader, frame);
        continue;
      }
      if (frame.type !== FRAME_SEGM) {
        throw new ProtocolError(`非法帧类型: ${frame.type as number}`);
      }
      if (active) {
        active.entries.push(await this.processGroupSegment(reader, frame, active));
      } else {
        // SAX1 旧路径：无组片段，校验后立即原子发布，行为与旧版完全一致
        summary.outcomes.push(await this.processStandaloneSegment(reader, frame));
      }
    }
    return summary;
  }

  /**
   * 读取并解析 GRP1 组目录。目录不可信：解析失败只把该组标记为不可信，
   * 不抛出——帧头仍然界定了后续 SEGM 帧的边界，整组将被排空后跳过。
   */
  private async beginGroup(reader: SaxReader, header: FrameHeader): Promise<ActiveGroup> {
    const groupId = header.offset;
    const payload = await reader.take(header.payloadLength);
    try {
      const manifest = parseGroupManifest(payload, groupId, this.diskSize);
      return {
        groupId: manifest.groupId,
        trusted: true,
        manifest: manifest.segments,
        received: 0,
        entries: [],
      };
    } catch (err) {
      return {
        groupId,
        trusted: false,
        manifest: null,
        received: 0,
        entries: [],
        skipReason: err instanceof Error ? err.message : String(err),
      };
    }
  }

  /** 排空一帧 SEGM 载荷（仅丢弃压缩字节，不做解压），保持帧边界不错位。 */
  private async drainPayload(reader: SaxReader, payloadLength: number): Promise<void> {
    for await (const _chunk of reader.payload(payloadLength)) {
      // 丢弃
    }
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

  /** SAX1 旧路径：无组片段，完整校验后立即原子发布（与旧版行为一致）。 */
  private async processStandaloneSegment(
    reader: SaxReader,
    header: FrameHeader,
  ): Promise<SegmentOutcome> {
    this.validateRange(header);
    const id = ++this.nextSegmentId;
    const result = await this.decompressSegment(reader, header, id);
    if (result.failure) {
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
        groupId: 0,
        offset: header.offset,
        expandedLength: header.expandedLength,
        status: 'corrupt',
        reason: result.failure.message,
      };
    }
    this.segments.set(id, result.record!);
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
      groupId: 0,
      offset: header.offset,
      expandedLength: header.expandedLength,
      status: 'published',
    };
  }

  /**
   * 组内片段。目录不可信时只排空载荷并登记 skipped，绝不落盘或改映射；
   * 目录可信时按目录声明独立解压校验，结果暂存到组条目，等整组收齐后
   * 由 finalizeGroup 一次性发布。片段自身的压缩/长度问题只坏它声明的范围。
   */
  private async processGroupSegment(
    reader: SaxReader,
    header: FrameHeader,
    group: ActiveGroup,
  ): Promise<PendingEntry> {
    const index = group.received++;
    const id = ++this.nextSegmentId;

    if (!group.trusted) {
      // 目录损坏：组边界（GRP1/EOFA 帧头）仍然明确，排空后整组跳过
      await this.drainPayload(reader, header.payloadLength);
      const outcome: SegmentOutcome = {
        segmentId: id,
        groupId: group.groupId,
        offset: header.offset,
        expandedLength: header.expandedLength,
        status: 'skipped',
        reason: group.skipReason ?? '组目录损坏',
      };
      return { outcome, record: null };
    }

    const declared = group.manifest![index];
    if (!declared) {
      // 帧比目录声明多：目录没有为它背书，排空并按坏片段处理其自身声明范围
      await this.drainPayload(reader, header.payloadLength);
      return {
        outcome: {
          segmentId: id,
          groupId: group.groupId,
          offset: header.offset,
          expandedLength: header.expandedLength,
          status: 'corrupt',
          reason: '片段超出组目录声明数量',
        },
        record: null,
      };
    }

    const mismatch =
      header.offset !== declared.offset || header.expandedLength !== declared.expandedLength;
    if (mismatch || header.payloadLength === 0) {
      // 帧头与目录声明不一致或载荷为空：排空，只坏目录为该片段声明的范围
      await this.drainPayload(reader, header.payloadLength);
      return {
        outcome: {
          segmentId: id,
          groupId: group.groupId,
          offset: declared.offset,
          expandedLength: declared.expandedLength,
          status: 'corrupt',
          reason: mismatch
            ? `帧头声明 [${header.offset}, +${header.expandedLength}) 与目录 [${declared.offset}, +${declared.expandedLength}) 不一致`
            : 'SEGM 压缩载荷为空',
        },
        record: null,
      };
    }

    const result = await this.decompressSegment(reader, header, id);
    if (result.failure) {
      // 压缩内容残缺/校验失败：只标坏该片段自身声明的范围，不牵连同组其他片段
      return {
        outcome: {
          segmentId: id,
          groupId: group.groupId,
          offset: declared.offset,
          expandedLength: declared.expandedLength,
          status: 'corrupt',
          reason: result.failure.message,
        },
        record: null,
      };
    }
    return {
      outcome: {
        segmentId: id,
        groupId: group.groupId,
        offset: declared.offset,
        expandedLength: declared.expandedLength,
        status: 'published',
      },
      record: result.record,
    };
  }

  /**
   * 整组收齐：把组内全部片段一次性原子发布。
   *  - 可信组：缺失的目录片段按损坏登记（仅坏自身声明范围）；全部片段
   *    范围写入同一份块映射副本，按送达顺序 fill，重叠处后片覆盖前片；
   *    好片段的不可变文件在此刻才注册进区段表。
   *  - 不可信组：不写任何范围、不注册文件，仅汇总 skipped 结果。
   */
  private finalizeGroup(group: ActiveGroup, outcomes: SegmentOutcome[]): GroupOutcome {
    for (const entry of group.entries) {
      outcomes.push(entry.outcome);
    }

    if (!group.trusted) {
      this.skipped += group.entries.length;
      this.groupsSkipped++;
      return {
        groupId: group.groupId,
        status: 'skipped',
        segments: group.entries.length,
        reason: group.skipReason,
      };
    }

    const ranges: PendingRange[] = [];
    for (const entry of group.entries) {
      if (entry.record) {
        this.segments.set(entry.record.id, entry.record);
        this.published++;
        ranges.push({
          offset: entry.outcome.offset,
          expandedLength: entry.outcome.expandedLength,
          value: entry.record.id,
        });
      } else {
        this.corrupted++;
        ranges.push({
          offset: entry.outcome.offset,
          expandedLength: entry.outcome.expandedLength,
          value: STATE_CORRUPT,
        });
      }
    }

    // 目录声明了但连接上始终没送到的片段：只坏它自己声明的范围
    const declared = group.manifest!;
    for (let i = group.received; i < declared.length; i++) {
      const missing = declared[i]!;
      const id = ++this.nextSegmentId;
      this.corrupted++;
      outcomes.push({
        segmentId: id,
        groupId: group.groupId,
        offset: missing.offset,
        expandedLength: missing.expandedLength,
        status: 'corrupt',
        reason: '组收齐但该片段缺失',
      });
      ranges.push({
        offset: missing.offset,
        expandedLength: missing.expandedLength,
        value: STATE_CORRUPT,
      });
    }

    // 单次复制、单次原子切换：查询只会看到整组发布前或发布后的一个版本
    const lastId = ranges.length > 0 ? this.nextSegmentId : 0;
    this.currentVersion = publishRanges(this.currentVersion, lastId, ranges);
    this.groupsApplied++;
    return {
      groupId: group.groupId,
      status: 'applied',
      segments: declared.length,
    };
  }

  /**
   * 流式解压并校验单个 SEGM 帧，全程不缓存整段明文。
   * 成功：rename 为不可变区段文件并返回其记录；
   * 失败：删除临时文件并返回 failure，由调用方决定如何标记范围。
   * 即使 gunzip 已失败也排空本帧载荷，帧边界才不会错位；连接在帧传输
   * 中途被截断时 reader 抛出的错误同样记为校验失败。
   */
  private async decompressSegment(
    reader: SaxReader,
    header: FrameHeader,
    id: number,
  ): Promise<{ failure: Error; record: null } | { failure: null; record: SegmentRecord }> {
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
        // 磁盘慢于解压：反压 gunzip，暂停读取，drain 后再恢复
        gunzip.pause();
        out.once('drain', () => gunzip.resume());
      }
    });
    out.on('error', (err) => {
      failure ??= err;
    });

    // 显式 write + 等待 drain：压缩字节只在 gunzip 可接收时才从 reader 取出，
    // 背压一路传导回 socket，任何时刻内存中只有小块数据。即使 gunzip 已失败
    // 也排空本帧载荷，帧边界才不会错位。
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
      return { failure, record: null };
    }

    await rename(tmpPath, finalPath);
    return {
      failure: null,
      record: { id, path: finalPath, offset: header.offset, length: header.expandedLength },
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
      skippedSegments: this.skipped,
      groupsApplied: this.groupsApplied,
      groupsSkipped: this.groupsSkipped,
      queries: this.queries,
      bytesServed: this.bytesServed,
      peakRssKiB: process.resourceUsage().maxRSS,
    };
  }
}
