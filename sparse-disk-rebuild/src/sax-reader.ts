/**
 * SAX1 流式读取器。
 *
 * 直接消费 Node 的 IncomingMessage：内部维护一个小缓冲队列，数据不足
 * 时 await 上游；队列积压超过 QUEUE_HIGH_WATER 时暂停 socket，消费后
 * 恢复，保证慢查询/慢磁盘不会把整个归档缓冲进内存。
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

const QUEUE_HIGH_WATER = 128 * 1024;

interface Waiter {
  size: number;
  resolve: (buf: Buffer) => void;
  reject: (err: Error) => void;
}

export class SaxReader {
  private readonly stream: Readable;
  private readonly queue: Buffer[] = [];
  private queuedBytes = 0;
  private finished = false;
  private pending: Waiter | null = null;

  constructor(stream: Readable) {
    this.stream = stream;
    this.stream.on('error', (err) => this.fail(err));
    this.stream.on('end', () => {
      this.finished = true;
      if (this.pending && this.queuedBytes === 0) {
        const waiter = this.pending;
        this.pending = null;
        waiter.reject(new ProtocolError('归档连接在帧传输中途结束'));
      }
    });
    this.stream.on('readable', () => this.drain());
  }

  private drain(): void {
    let chunk: Buffer | null;
    while ((chunk = this.stream.read() as Buffer | null) !== null) {
      this.queue.push(chunk);
      this.queuedBytes += chunk.length;
    }
    if (this.pending && this.queuedBytes > 0) {
      const waiter = this.pending;
      this.pending = null;
      const n = Math.min(waiter.size, this.queuedBytes);
      waiter.resolve(this.takeFromQueue(n));
    }
    this.applyBackpressure();
  }

  private applyBackpressure(): void {
    if (this.queuedBytes >= QUEUE_HIGH_WATER) {
      this.stream.pause();
    } else {
      this.stream.resume();
    }
  }

  private fail(err: Error): void {
    if (this.pending) {
      const waiter = this.pending;
      this.pending = null;
      waiter.reject(err);
    }
  }

  /** 从队列头部取出恰好 n 字节（n <= queuedBytes，可能截断队首缓冲）。 */
  private takeFromQueue(n: number): Buffer {
    const head = this.queue[0]!;
    if (head.length === n) {
      this.queue.shift();
      this.queuedBytes -= n;
      return head;
    }
    if (head.length > n) {
      const out = head.subarray(0, n);
      this.queue[0] = head.subarray(n);
      this.queuedBytes -= n;
      return out;
    }
    const out = Buffer.allocUnsafe(n);
    let copied = 0;
    while (copied < n) {
      const cur = this.queue[0]!;
      const need = n - copied;
      if (cur.length <= need) {
        cur.copy(out, copied);
        copied += cur.length;
        this.queuedBytes -= cur.length;
        this.queue.shift();
      } else {
        cur.copy(out, copied, 0, need);
        this.queue[0] = cur.subarray(need);
        this.queuedBytes -= need;
        copied += need;
      }
    }
    return out;
  }

  /** 读取至多 max 字节的一个数据块（至少 1 字节，除非流结束）。 */
  private readSome(max: number): Promise<Buffer> {
    if (this.queuedBytes > 0) {
      const n = Math.min(max, this.queuedBytes);
      this.applyBackpressure();
      return Promise.resolve(this.takeFromQueue(n));
    }
    if (this.finished) {
      return Promise.reject(new ProtocolError('归档连接在帧传输中途结束'));
    }
    return new Promise<Buffer>((resolve, reject) => {
      this.pending = { size: max, resolve, reject };
      this.stream.resume();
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
    this.applyBackpressure();
    return parts.length === 1 ? parts[0]! : Buffer.concat(parts, n);
  }

  /**
   * 读取下一帧的 64 字节帧头；归档正常结束（EOFA 之后或连接干净关闭）
   * 返回 null。
   */
  async nextHeader(): Promise<FrameHeader | null> {
    if (this.finished && this.queuedBytes === 0) {
      return null;
    }
    let buf: Buffer;
    try {
      buf = await this.readExact(HEADER_SIZE);
    } catch (err) {
      if (this.finished && this.queuedBytes === 0) {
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
