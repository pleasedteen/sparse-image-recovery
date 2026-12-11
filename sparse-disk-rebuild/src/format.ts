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
 *   GRP1 帧（成组交付，0..n 个；SAX1 旧归档不含该帧，行为完全不变）
 *     [64B 帧头][payloadLength 字节 UTF-8 JSON 组目录]
 *       帧头 offset 字段携带 groupId；其后直到下一个 GRP1/EOFA/连接结束
 *       之间的所有 SEGM 帧都属于该组。目录形如：
 *         { "groupId": 1, "segments": [
 *             { "offset": 67108864, "expandedLength": 100663296 }, ... ] }
 *       目录可解析且范围合法时，组内各片段独立压缩/校验，整组收齐后
 *       一次性原子发布，重叠处以后片为准；目录损坏时整组跳过。
 *
 * 64 字节帧头布局：
 *   偏移 0   4 字节魔数 'S','A','X','1'
 *   偏移 4   1 字节帧类型（1=HEAD 2=SEGM 3=EOFA 4=GRP1）
 *   偏移 5   3 字节保留，发送方写 0
 *   偏移 8   BigUInt64 磁盘偏移（HEAD/EOFA 写 0；GRP1 写 groupId）
 *   偏移 16  BigUInt64 展开长度（HEAD/EOFA/GRP1 写 0；SEGM 必须为 BLOCK_SIZE 整数倍）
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
export const FRAME_GRP = 4 as const;
export type FrameType = 1 | 2 | 3 | 4;

/** GRP1 组目录中单个片段的声明（磁盘字节范围）。 */
export interface GroupManifestSegment {
  offset: number;
  expandedLength: number;
}

/** GRP1 帧载荷：成组交付的目录（manifest）。 */
export interface GroupManifest {
  groupId: number;
  segments: GroupManifestSegment[];
}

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
  if (type !== FRAME_HEAD && type !== FRAME_SEGM && type !== FRAME_EOFA && type !== FRAME_GRP) {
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
 * 解析并校验 GRP1 帧的组目录载荷。目录不可信：任何结构/范围问题都以
 * ProtocolError 抛出，由调用方按“整组跳过”处理（帧边界本身由帧头保证，
 * 不依赖目录内容）。
 */
export function parseGroupManifest(
  payload: Buffer,
  frameGroupId: number,
  diskSize: number,
): GroupManifest {
  let raw: unknown;
  try {
    raw = JSON.parse(payload.toString('utf8'));
  } catch {
    throw new ProtocolError('GRP1 组目录不是合法 JSON');
  }
  if (typeof raw !== 'object' || raw === null) {
    throw new ProtocolError('GRP1 组目录结构非法');
  }
  const obj = raw as Record<string, unknown>;
  const groupId = typeof obj.groupId === 'number' ? obj.groupId : frameGroupId;
  if (!Number.isSafeInteger(groupId) || groupId < 0) {
    throw new ProtocolError('GRP1 组目录 groupId 非法');
  }
  if (!Array.isArray(obj.segments) || obj.segments.length === 0) {
    throw new ProtocolError('GRP1 组目录必须声明至少一个片段');
  }
  const segments: GroupManifestSegment[] = [];
  for (const item of obj.segments) {
    if (typeof item !== 'object' || item === null) {
      throw new ProtocolError('GRP1 组目录片段结构非法');
    }
    const seg = item as Record<string, unknown>;
    const offset = seg.offset;
    const expandedLength = seg.expandedLength;
    if (
      typeof offset !== 'number' ||
      typeof expandedLength !== 'number' ||
      !Number.isSafeInteger(offset) ||
      !Number.isSafeInteger(expandedLength) ||
      expandedLength <= 0
    ) {
      throw new ProtocolError('GRP1 组目录片段范围非法');
    }
    assertAligned(offset, expandedLength);
    if (offset < 0 || offset + expandedLength > diskSize) {
      throw new ProtocolError(
        `GRP1 片段范围 [${offset}, +${expandedLength}) 超出磁盘容量 ${diskSize}`,
      );
    }
    segments.push({ offset, expandedLength });
  }
  return { groupId, segments };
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
