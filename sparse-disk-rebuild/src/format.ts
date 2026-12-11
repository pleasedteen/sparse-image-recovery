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
 *   偏移 16  BigUInt64 展开长度（HEAD 帧写 0；SEGM 为字节数，可任意边界）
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

/**
 * 区段与查询范围只要求非空、落在磁盘内；**不要求** 4 KiB 对齐。
 * 块映射已升级为字节级区间映射，可以表达任意字节边界。
 */
export function assertRange(offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)) {
    throw new ProtocolError('偏移与长度必须是安全整数');
  }
  if (offset < 0 || length <= 0) {
    throw new ProtocolError(`非法范围（收到 offset=${offset}, length=${length}）`);
  }
}

/**
 * 测试数据模式：磁盘绝对偏移 off 处（块 b = off/4096，块内偏移 off%4096）
 * 由 16 字节小端模式串重复填满，模式内容含块号与块内 8 字节窗口，
 * 压缩率适中且可逐字节验证。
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

/** 绝对磁盘偏移处的模式字节。 */
export function patternByteAt(diskOffset: number): number {
  return patternByte(Math.floor(diskOffset / BLOCK_SIZE), diskOffset % BLOCK_SIZE);
}
