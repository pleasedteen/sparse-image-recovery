/**
 * SAX1 —— Sparse Archive eXchange, version 1
 *
 * 归档是一串帧，全部多字节整数均为小端序：
 *
 *   HEAD 帧（恰好一个，必须是第一帧）
 *     [64B 帧头][payloadLength 字节 UTF-8 JSON 元数据]
 *   SEGM 帧（0..n 个，按送达顺序覆盖）
 *     [64B 帧头][payloadLength 字节 gzip 流]
 *       帧头中 offset / expandedLength 声明覆盖的磁盘字节范围；
 *       gzip 解压后的明文必须恰好等于 expandedLength 字节。
 *       gzip 尾部自带 CRC32 与 ISIZE，由 zlib 在流式解压时校验，
 *       再叠加“实际展开长度 === 声明长度”的二次核对。
 *   EOFA 帧（结束帧，载荷长度必须为 0）
 *
 * 64 字节帧头布局：
 *   偏移 0   4 字节魔数 'S','A','X','1'
 *   偏移 4   1 字节帧类型（1=HEAD 2=SEGM 3=EOFA）
 *   偏移 5   3 字节保留，发送方写 0
 *   偏移 8   BigUInt64 磁盘偏移（HEAD 帧写 0）
 *   偏移 16  BigUInt64 展开长度（HEAD 帧写 0；SEGM 必须为 BLOCK_SIZE 整数倍）
 *   偏移 24  BigUInt64 紧随帧头的载荷字节数
 *   偏移 32  32 字节保留，发送方写 0
 *
 * 压缩内容提前结束、展开长度不符或 gzip 完整性校验失败时，
 * 只要 SEGM 帧头已可解析，服务端就把该帧声明的整个范围标记为损坏。
 */

export const MAGIC = Buffer.from('SAX1', 'ascii');
export const HEADER_SIZE = 64;
export const BLOCK_SIZE = 4096;

export const FRAME_HEAD = 1 as const;
export const FRAME_SEGM = 2 as const;
export const FRAME_EOFA = 3 as const;
export type FrameType = 1 | 2 | 3;

export interface FrameHeader {
  type: FrameType;
  offset: number;
  expandedLength: number;
  payloadLength: number;
}

export class ProtocolError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ProtocolError';
  }
}

export function buildHeader(
  type: FrameType,
  offset: number,
  expandedLength: number,
  payloadLength: number,
): Buffer {
  const buf = Buffer.alloc(HEADER_SIZE);
  MAGIC.copy(buf, 0);
  buf.writeUInt8(type, 4);
  buf.writeBigUInt64LE(BigInt(offset), 8);
  buf.writeBigUInt64LE(BigInt(expandedLength), 16);
  buf.writeBigUInt64LE(BigInt(payloadLength), 24);
  return buf;
}

export function parseHeader(buf: Buffer): FrameHeader {
  if (buf.length !== HEADER_SIZE || !buf.subarray(0, 4).equals(MAGIC)) {
    throw new ProtocolError('非法帧头：魔数不匹配');
  }
  const type = buf.readUInt8(4);
  if (type !== FRAME_HEAD && type !== FRAME_SEGM && type !== FRAME_EOFA) {
    throw new ProtocolError(`非法帧类型: ${type}`);
  }
  const header: FrameHeader = {
    type,
    offset: Number(buf.readBigUInt64LE(8)),
    expandedLength: Number(buf.readBigUInt64LE(16)),
    payloadLength: Number(buf.readBigUInt64LE(24)),
  };
  if (!Number.isSafeInteger(header.offset) || header.offset < 0) {
    throw new ProtocolError('非法磁盘偏移');
  }
  if (!Number.isSafeInteger(header.expandedLength) || header.expandedLength < 0) {
    throw new ProtocolError('非法展开长度');
  }
  if (!Number.isSafeInteger(header.payloadLength) || header.payloadLength < 0) {
    throw new ProtocolError('非法载荷长度');
  }
  return header;
}

/** 所有区段范围与查询范围都要求 4 KiB 对齐（块映射的最小粒度）。 */
export function assertAligned(offset: number, length: number): void {
  if (offset % BLOCK_SIZE !== 0 || length % BLOCK_SIZE !== 0) {
    throw new ProtocolError(
      `偏移与长度必须按 ${BLOCK_SIZE} 字节对齐（收到 offset=${offset}, length=${length}）`,
    );
  }
}

/**
 * 测试数据模式：块 b（磁盘偏移 b*4096）的 4096 字节由 16 字节小端
 * 模式串重复填满，模式内容含块号与块内 8 字节窗口，压缩率适中且可逐块验证。
 */
export function patternByte(blockIndex: number, inBlockOffset: number): number {
  const slot = inBlockOffset % 16;
  if (slot < 8) {
    // 块号的小端字节
    return (blockIndex >>> (slot * 8)) & 0xff;
  }
  if (slot < 12) {
    // 固定标记，便于肉眼辨认
    return [0xa5, 0x5a, 0xc3, 0x3c][slot - 8]!;
  }
  // 块内 8 字节窗口序号（每 16 字节重复一次）
  return Math.floor(inBlockOffset / 16) & 0xff;
}

export function fillPatternBlock(buf: Buffer, blockIndex: number): void {
  for (let i = 0; i < buf.length; i++) {
    buf[i] = patternByte(blockIndex, i);
  }
}

/**
 * 224 MiB 级 HEAD 清单扩展字段使用的确定性填充字母表。
 * 全部是无需 JSON 转义的 ASCII 字符，因此填充字节即 JSON 字符串原文，
 * 生成器、服务端透传与验收器可以按同一公式逐字节核对完整性。
 */
export const MANIFEST_BIG_ALPHABET =
  'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';

/** 大清单扩展串第 globalIndex 个字节（0 起）的期望字节值。 */
export function manifestBigByte(globalIndex: number): number {
  const block = Math.floor(globalIndex / BLOCK_SIZE);
  const inBlock = globalIndex % BLOCK_SIZE;
  const slot =
    (globalIndex * 31 + block * 17 + inBlock) % MANIFEST_BIG_ALPHABET.length;
  return MANIFEST_BIG_ALPHABET.charCodeAt(slot);
}
