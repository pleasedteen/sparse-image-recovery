/**
 * SAX1 流式读取器。
 *
 * 采用**严格 pull 模型**：只在调用方请求时才从上游读取，且每次至多读取
 * 请求的字节数。不监听 'readable' 做主动排空，因此不会把 socket 中已
 * 缓冲的数据一次性搬进用户态；上游的背压由 Node 自身的流缓冲自动传导。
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

interface Waiter {
  size: number;
  resolve: (buf: Buffer) => void;
  reject: (err: Error) => void;
}

export class SaxReader {
  private readonly stream: Readable;
  private finished = false;
  private error: Error | null = null;
  private pending: Waiter | null = null;

  constructor(stream: Readable) {
    this.stream = stream;
    // 初始保持暂停；所有读取都通过显式 read(size) 拉取。
    this.stream.pause();
    this.stream.on('readable', () => this.tryRead());
    this.stream.on('end', () => {
      this.finished = true;
      this.tryRead();
    });
    this.stream.on('error', (err) => {
      this.error = err;
      this.tryRead();
    });
  }

  /** 在有挂起请求、且上游可读/已结束时，尝试满足它。 */
  private tryRead(): void {
    const waiter = this.pending;
    if (!waiter) {
      return;
    }
    if (this.error) {
      this.pending = null;
      waiter.reject(this.error);
      return;
    }
    const chunk = this.stream.read(waiter.size) as Buffer | null;
    if (chunk !== null && chunk.length > 0) {
      this.pending = null;
      waiter.resolve(chunk);
      return;
    }
    if (this.finished) {
      this.pending = null;
      waiter.reject(new ProtocolError('归档连接在帧传输中途结束'));
    }
  }

  /** 读取至多 max 字节的一个数据块（至少 1 字节，除非流结束）。 */
  private readSome(max: number): Promise<Buffer> {
    if (this.error) {
      return Promise.reject(this.error);
    }
    // 先尝试同步拉取，命中时无需挂起。
    const chunk = this.stream.read(max) as Buffer | null;
    if (chunk !== null && chunk.length > 0) {
      return Promise.resolve(chunk);
    }
    if (this.finished) {
      return Promise.reject(new ProtocolError('归档连接在帧传输中途结束'));
    }
    return new Promise<Buffer>((resolve, reject) => {
      this.pending = { size: max, resolve, reject };
    });
  }

  /** 读取恰好 n 字节。 */
  private async readExact(n: number): Promise<Buffer> {
    if (n === 0) {
      return Buffer.alloc(0);
    }
    const parts: Buffer[] = [];
    let remaining = n;
    while (remaining > 0) {
      const buf = await this.readSome(remaining);
      parts.push(buf);
      remaining -= buf.length;
    }
    return parts.length === 1 ? parts[0]! : Buffer.concat(parts, n);
  }

  /**
   * 读取下一帧的 64 字节帧头；归档正常结束（EOFA 之后或连接干净关闭）
   * 返回 null。
   */
  async nextHeader(): Promise<FrameHeader | null> {
    if (this.finished) {
      return null;
    }
    let buf: Buffer;
    try {
      buf = await this.readExact(HEADER_SIZE);
    } catch (err) {
      if (this.finished) {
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
   * 异步生成当前 SEGM 帧的压缩载荷块。调用方必须把生成器跑完，
   * 即使解压中途报错也要 drain 剩余字节，帧边界才能保持正确。
   */
  async *payload(total: number): AsyncGenerator<Buffer, void, void> {
    let remaining = total;
    while (remaining > 0) {
      const buf = await this.readExact(Math.min(remaining, 32 * 1024));
      remaining -= buf.length;
      yield buf;
    }
  }
}

export { FRAME_EOFA };
