/**
 * SAX1 流式读取器。
 *
 * 直接消费 Node 的 IncomingMessage / Readable 异步迭代器。采用异步迭代而非
 * 手动 'readable' + pause/resume 队列：后者在 IncomingMessage 上无法真正
 * 限制缓冲量（暂停时 socket 仍会把数据灌进内部缓冲），遇到 256 MiB 的
 * HEAD 清单会把整份载荷攒进内存。异步迭代器在每次 next() 之间不预读，
 * 内存中始终只有当前小块，天然具备正确的背压。
 *
 * 用法：
 *   const reader = new SaxReader(req);
 *   const head = await reader.nextHeader();      // 先读 HEAD
 *   const headPayload = await reader.take(head.payloadLength);
 *   let frame;
 *   while ((frame = await reader.nextHeader()) && frame.type !== FRAME_EOFA) {
 *     for await (const chunk of reader.payload(frame.payloadLength)) { ... }
 *   }
 */

import { Readable } from 'node:stream';
import {
  HEADER_SIZE,
  FrameHeader,
  FRAME_EOFA,
  ProtocolError,
  parseHeader,
} from './format.js';

/** 单次向上游索取的字节上限；决定内存中压缩数据的最大驻留量。 */
const READ_CHUNK = 32 * 1024;

export class SaxReader {
  private readonly iterator: AsyncIterator<Buffer>;
  /** 迭代器已取出、尚未消费的残片。 */
  private buffered: Buffer | null = null;
  private finished = false;

  constructor(stream: Readable) {
    this.iterator = (stream as AsyncIterable<Buffer>)[Symbol.asyncIterator]();
  }

  /** 取下一块上游数据（可能小于 READ_CHUNK），流结束时返回 null。 */
  private async nextChunk(): Promise<Buffer | null> {
    if (this.finished) {
      return null;
    }
    const r = await this.iterator.next();
    if (r.done) {
      this.finished = true;
      return null;
    }
    return r.value;
  }

  /** 读取至多 max 字节（至少 1 字节，除非流已结束）。 */
  private async readSome(max: number): Promise<Buffer> {
    if (this.buffered !== null) {
      const buf = this.buffered;
      if (buf.length <= max) {
        this.buffered = null;
        return buf;
      }
      this.buffered = buf.subarray(max);
      return buf.subarray(0, max);
    }
    const chunk = await this.nextChunk();
    if (chunk === null) {
      throw new ProtocolError('归档连接在帧传输中途结束');
    }
    if (chunk.length <= max) {
      return chunk;
    }
    this.buffered = chunk.subarray(max);
    return chunk.subarray(0, max);
  }

  /** 读取恰好 n 字节。 */
  private async readExact(n: number): Promise<Buffer> {
    if (n === 0) {
      return Buffer.alloc(0);
    }
    const first = await this.readSome(n);
    if (first.length === n) {
      return first;
    }
    const parts: Buffer[] = [first];
    let remaining = n - first.length;
    while (remaining > 0) {
      const buf = await this.readSome(remaining);
      parts.push(buf);
      remaining -= buf.length;
    }
    return Buffer.concat(parts, n);
  }

  /**
   * 读取下一帧的 64 字节帧头；归档正常结束（EOFA 之后或连接干净关闭）
   * 返回 null。
   */
  async nextHeader(): Promise<FrameHeader | null> {
    if (this.finished && this.buffered === null) {
      return null;
    }
    let buf: Buffer;
    try {
      buf = await this.readExact(HEADER_SIZE);
    } catch (err) {
      if (this.finished && this.buffered === null) {
        return null;
      }
      throw err;
    }
    return parseHeader(buf);
  }

  /** 一次性读取较短载荷（HEAD 的 JSON 元数据）。 */
  async take(n: number): Promise<Buffer> {
    return this.readExact(n);
  }

  /**
   * 异步生成当前 SEGM/HEAD 帧的载荷块。调用方必须把生成器跑完，
   * 即使中途报错也要 drain 剩余字节，帧边界才能保持正确。
   */
  async *payload(total: number): AsyncGenerator<Buffer, void, void> {
    let remaining = total;
    while (remaining > 0) {
      const buf = await this.readExact(Math.min(remaining, READ_CHUNK));
      remaining -= buf.length;
      yield buf;
    }
  }
}

export { FRAME_EOFA };
