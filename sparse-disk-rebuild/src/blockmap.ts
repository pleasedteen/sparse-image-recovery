/**
 * 块映射：以 BLOCK_SIZE 为粒度记录整盘每个块的当前状态。
 *
 * 块状态三态（Int32 定长数组，磁盘容量启动时已知）：
 *   0     —— HOLE，从未被任何有效区段覆盖（数组初值即为 0）
 *   正数  —— 有效，值为发布该内容的区段 id，字节保存在对应区段文件中
 *   -1    —— 损坏，最近一次覆盖该位置的区段校验失败
 *
 * 并发模型：每个版本是一份不可变的 Int32Array（整盘 512 MiB / 4 KiB
 * 共 131072 项，仅占 512 KiB）。区段校验/解压完成后，复制当前数组并
 * 一次性写入整个声明范围，再原子切换 currentVersion 指针。查询在开始
 * 时抓取 currentVersion 引用，随后只与该不可变快照交互，因此单次范围
 * 查询只能看到一次区段更新“前”或“后”的完整状态。
 */

import { BLOCK_SIZE } from './format.js';

export const STATE_HOLE = 0 as const;
export const STATE_CORRUPT = -1;

export interface BlockMapVersion {
  /** blockIndex -> 区段 id（正数）/ STATE_CORRUPT(-1) / HOLE(0) */
  blocks: Int32Array;
  /** 该版本由哪个区段发布产生，HEAD 之后的初始版本为 0 */
  segmentId: number;
}

export function createInitialVersion(totalBlocks: number): BlockMapVersion {
  return { blocks: new Int32Array(totalBlocks), segmentId: 0 };
}

/**
 * 基于父版本发布一个区段，返回新版本（父版本保持不变，旧查询可继续使用）。
 */
export function publishRange(
  parent: BlockMapVersion,
  segmentId: number,
  offset: number,
  expandedLength: number,
  value: number,
): BlockMapVersion {
  const blocks = new Int32Array(parent.blocks);
  const firstBlock = offset / BLOCK_SIZE;
  const blockCount = expandedLength / BLOCK_SIZE;
  blocks.fill(value, firstBlock, firstBlock + blockCount);
  return { blocks, segmentId };
}

export function blockState(version: BlockMapVersion, blockIndex: number): number {
  return version.blocks[blockIndex] ?? STATE_HOLE;
}
