/**
 * SAX1 流式读取器。
 *
 * 直接消费 Node 的 IncomingMessage，使用暂停的 'readable' 模式拉取数据，
 * 队列积压到 QUEUE_HIGH_WATER 时停止从上游 read()，由 socket 背压限制在途
 * 字节。**关键**：不能混用 flowing 模式与 pause()——一旦上游被推向 flowing，
 * 'readable' 会持续把整段请求体读进队列；若摄入中途放弃（例如 HEAD 校验
 * 失败），队列将无界增长。这里完全依靠“按需 read、到达高水位即停”，保证
 * 任何时刻内存只有约一个高水位的数据，与归档大小无关。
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
  private failed: Error | null = null;
  private pending: Waiter | null = null;

  constructor(stream: Readable) {
    this.stream = stream;
    this.stream.on('error', (err) => this.fail(err));
    this.stream.on('end', () => {
      this.finished = true;
      if (this.pending && this.queuedBytes === 0) {
        this.rejectPending(new ProtocolError('归档连接在帧传输中途结束'));
      }
    });
    this.stream.on('readable', () => this.pump());
  }

  /**
   * 在队列低于高水位时尽量从上游拉取。达到高水位立即停止 read()，
   * 上游（socket）随之内建背压；消费后再次 pump 补货。
   */
  private pump(): void {
    if (this.failed) {
      return;
    }
    while (this.queuedBytes < QUEUE_HIGH_WATER) {
      const chunk = this.stream.read() as Buffer | null;
      if (chunk === null) {
        break;
      }
      this.queue.push(chunk);
      this.queuedBytes += chunk.length;
    }
    if (this.pending && this.queuedBytes > 0) {
      const waiter = this.pending;
      this.pending = null;
      const n = Math.min(waiter.size, this.queuedBytes);
      waiter.resolve(this.takeFromQueue(n));
    }
  }

  private rejectPending(err: Error): void {
    if (this.pending) {
      const waiter = this.pending;
      this.pending = null;
      waiter.reject(err);
    }
  }

  private fail(err: Error): void {
    this.failed ??= err;
    this.rejectPending(err);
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
    if (this.failed) {
      return Promise.reject(this.failed);
    }
    if (this.queuedBytes > 0) {
      const n = Math.min(max, this.queuedBytes);
      const out = this.takeFromQueue(n);
      // 消费后补货（保持队列高水位，形成端到端背压）
      this.pump();
      return Promise.resolve(out);
    }
    if (this.finished) {
      return Promise.reject(new ProtocolError('归档连接在帧传输中途结束'));
    }
    return new Promise<Buffer>((resolve, reject) => {
      this.pending = { size: max, resolve, reject };
      // 上层可能刚被暂停；主动触发一次拉取
      this.pump();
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
