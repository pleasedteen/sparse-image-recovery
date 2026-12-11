/**
 * SAX1 流式读取器。
 *
 * 直接消费 Node 的 IncomingMessage（或任意 Node Readable）：内部维护一个
 * 有界缓冲队列，数据以 flowing 模式的 'data' 事件入队；队列积压超过
 * QUEUE_HIGH_WATER 时 pause 上游，消费到 QUEUE_LOW_WATER 以下再 resume
 * （迟滞阈值避免反复抖动）。这样无论上游发送多快、下游磁盘/解压多慢，
 * 内存中只有高水位附近的小块数据——224 MiB HEAD 也不会把整个请求体
 * 堆积在进程内存里。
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

/** 队列高水位：达到后暂停上游。 */
const QUEUE_HIGH_WATER = 256 * 1024;
/** 队列低水位：消费到该值以下才恢复上游（迟滞，防止 pause/resume 抖动）。 */
const QUEUE_LOW_WATER = 64 * 1024;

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
  private failure: Error | null = null;
  private pending: Waiter | null = null;
  private sourcePaused = false;

  constructor(stream: Readable) {
    this.stream = stream;
    // 以 flowing 模式消费：'data' 事件是标准背压点，pause()/resume()
    // 能可靠地作用于 socket / 文件流。
    this.stream.on('data', (chunk: Buffer | string) => {
      this.enqueue(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    });
    this.stream.on('end', () => {
      this.finished = true;
      // 仅当没有排队字节且有等待者时，才是“帧传输中途结束”。
      if (this.pending && this.queuedBytes === 0) {
        const waiter = this.pending;
        this.pending = null;
        waiter.reject(new ProtocolError('归档连接在帧传输中途结束'));
      }
    });
    this.stream.on('error', (err: Error) => this.fail(err));
  }

  /** 入队一个数据块，并在可能时满足正在等待精确字节的读取者。 */
  private enqueue(chunk: Buffer): void {
    this.queue.push(chunk);
    this.queuedBytes += chunk.length;
    if (this.pending && this.queuedBytes > 0) {
      const waiter = this.pending;
      this.pending = null;
      const n = Math.min(waiter.size, this.queuedBytes);
      waiter.resolve(this.takeFromQueue(n));
    }
    this.applyBackpressure();
  }

  /** 依据队列字节数对上游施加迟滞背压。 */
  private applyBackpressure(): void {
    if (!this.sourcePaused && this.queuedBytes >= QUEUE_HIGH_WATER) {
      this.sourcePaused = true;
      this.stream.pause();
    } else if (this.sourcePaused && this.queuedBytes <= QUEUE_LOW_WATER) {
      this.sourcePaused = false;
      this.stream.resume();
    }
  }

  private fail(err: Error): void {
    this.failure = err;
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

  /** 读取至多 max 字节的一个数据块（至少 1 字节，除非流结束/出错）。 */
  private readSome(max: number): Promise<Buffer> {
    if (this.failure) {
      return Promise.reject(this.failure);
    }
    if (this.queuedBytes > 0) {
      const n = Math.min(max, this.queuedBytes);
      const buf = this.takeFromQueue(n);
      this.applyBackpressure();
      return Promise.resolve(buf);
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
    if (this.finished && this.queuedBytes === 0 && !this.pending) {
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

  /** 一次性读取较短载荷（HEAD 的 JSON 元数据，仅限小清单快路径）。 */
  async take(n: number): Promise<Buffer> {
    return this.readExact(n);
  }

  /**
   * 异步生成当前 SEGM/HEAD 帧的载荷块（每块至多 32 KiB）。调用方必须把
   * 生成器跑完，即使解压/校验中途报错也要 drain 剩余字节，帧边界才不会
   * 错位。队列背压由本类统一保证，调用方按自身节奏消费即可。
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
