/**
 * 字节级区间映射：记录整盘每个字节当前属于哪种状态。
 *
 * 状态三态：
 *   STATE_HOLE(0)      —— 从未被任何有效区段覆盖
 *   正数 segmentId     —— 有效，字节来自该区段文件
 *   STATE_CORRUPT(-1)  —— 最近一次覆盖该位置的区段校验失败
 *
 * 与 4 KiB 块映射不同，这里以**字节**为最小粒度：区段可以从任意偏移
 * 开始、在任意偏移结束、跨越空洞并止于另一个有效块内部的任意字节。
 * 映射维护为一组有序、互不重叠且恰好覆盖 [0, diskSize) 的区间。
 *
 * 并发模型：区间表本身允许原地更新，但查询通过 snapshot() 在**同步**
 * 代码段内一次性拷出所关心范围的区间副本。Node 单线程下，发布（同样
 * 是同步段）不可能与快照交错，因此单次查询只能看到一次更新前或更新后
 * 的完整状态；查询随后流式读取的区段文件不可变，快照持续有效。
 */

export const STATE_HOLE = 0 as const;
export const STATE_CORRUPT = -1;

export interface Interval {
  /** 含起始字节 */
  start: number;
  /** 不含结束字节 */
  end: number;
  state: number;
}

export class ByteMap {
  readonly diskSize: number;
  /** 有序、连续覆盖 [0, diskSize) 的区间表 */
  private intervals: Interval[];

  constructor(diskSize: number) {
    if (!Number.isSafeInteger(diskSize) || diskSize <= 0) {
      throw new Error(`非法磁盘容量: ${diskSize}`);
    }
    this.diskSize = diskSize;
    this.intervals = [{ start: 0, end: diskSize, state: STATE_HOLE }];
  }

  /** 定位包含 pos 的区间下标（start <= pos 的最后一个区间）。 */
  private findIndex(pos: number): number {
    const arr = this.intervals;
    let lo = 0;
    let hi = arr.length - 1;
    while (lo < hi) {
      const mid = (lo + hi + 1) >> 1;
      if (arr[mid]!.start <= pos) {
        lo = mid;
      } else {
        hi = mid - 1;
      }
    }
    return lo;
  }

  /** 若 pos 落在某区间内部，则在该处一分为二。 */
  private splitAt(pos: number): void {
    if (pos <= 0 || pos >= this.diskSize) {
      return;
    }
    const i = this.findIndex(pos);
    const cur = this.intervals[i]!;
    if (cur.start < pos && cur.end > pos) {
      this.intervals.splice(
        i,
        1,
        { start: cur.start, end: pos, state: cur.state },
        { start: pos, end: cur.end, state: cur.state },
      );
    }
  }

  /**
   * 用 state 精确覆盖 [start, end)：仅改动这段字节，两侧原有区间按
   * 字节边界裁剪后保留。相邻同状态区间自动合并。
   */
  publish(start: number, end: number, state: number): void {
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end)) {
      throw new Error('区间边界必须是安全整数');
    }
    if (start < 0 || end > this.diskSize || end <= start) {
      throw new Error(`区间 [${start}, ${end}) 超出磁盘 [0, ${this.diskSize})`);
    }
    this.splitAt(start);
    this.splitAt(end);
    const i = this.findIndex(start);
    const j = end >= this.diskSize ? this.intervals.length : this.findIndex(end);
    this.intervals.splice(i, j - i, { start, end, state });

    // 新条目现在位于下标 i。检查左右邻接条目是否可合并。
    const left = i > 0 ? this.intervals[i - 1]! : null;
    const right = i + 1 < this.intervals.length ? this.intervals[i + 1]! : null;
    const mergeLeft = left !== null && left.state === state;
    const mergeRight = right !== null && right.state === state;

    const mergedStart = mergeLeft ? left.start : start;
    const mergedEnd = mergeRight ? right.end : end;
    const first = mergeLeft ? i - 1 : i;
    const lastInclusive = mergeRight ? i + 1 : i;
    this.intervals.splice(first, lastInclusive - first + 1, {
      start: mergedStart,
      end: mergedEnd,
      state,
    });
  }

  /**
   * 取出 [start, end) 范围内与区间表的交集，返回裁剪后的区间副本。
   * 返回的副本与映射表解耦，因此调用方可在任意时刻使用。
   */
  snapshot(start: number, end: number): Interval[] {
    const out: Interval[] = [];
    let i = this.findIndex(start);
    for (; i < this.intervals.length; i++) {
      const it = this.intervals[i]!;
      if (it.start >= end) {
        break;
      }
      const s = Math.max(it.start, start);
      const e = Math.min(it.end, end);
      if (e > s) {
        out.push({ start: s, end: e, state: it.state });
      }
    }
    return out;
  }

  /** 调试用：当前区间数量。 */
  intervalCount(): number {
    return this.intervals.length;
  }
}
