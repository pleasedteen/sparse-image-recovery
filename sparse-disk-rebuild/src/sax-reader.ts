/**
 * SAX1 流式读取器。
 *
 * 直接消费 Node 的 IncomingMessage：内部维护一个小缓冲队列，数据不足
 * 时 await 上游。全程使用 paused mode（'readable' + read()），由可读流
 * 自身的水位限制上游，队列中只保存当前已可读的少数小块，内存占用与
 * 归档大小无关。
 *
 * 用法：
 *   const reader = new SaxReader(req);
 *   const head = await reader.nextHeader();      // 先读 HEAD
 *   for await (const chunk of reader.payload(head.payloadLength)) { ... }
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
  private error: Error | null = null;
  private pending: Waiter | null = null;
  private discarding = false;
  private readableWaiters: Array<() => void> = [];

  constructor(stream: Readable) {
    this.stream = stream;
    this.stream.on('error', (err) => this.fail(err));
    this.stream.on('end', () => {
      this.finished = true;
      this.settle();
      this.flushReadableWaiters();
    });
    this.stream.on('close', () => {
      // 连接被对端直接关闭（未触发 end）时，同样视为流结束
      if (!this.finished) {
        this.finished = true;
        this.settle();
        this.flushReadableWaiters();
      }
    });
    this.stream.on('readable', () => this.pump());
    this.stream.read(0);
  }

  private flushReadableWaiters(): void {
    const waiters = this.readableWaiters;
    this.readableWaiters = [];
    for (const w of waiters) {
      w();
    }
  }

  /**
   * 从上游拉取数据，但队列超过高水位就停手：剩余数据留在可读流内部
   * 缓冲中，由流自身的 highWaterMark 继续反压 socket。这是 paused mode
   * 下唯一可靠的内存上限来源——绝不能无界地 read() 直到 null。
   */
  private pump(): void {
    if (this.discarding) {
      while (this.stream.read() !== null) {
        /* 丢弃 */
      }
      this.flushReadableWaiters();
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
    this.settle();
  }

  private settle(): void {
    if (this.pending === null) {
      return;
    }
    if (this.queuedBytes > 0) {
      const waiter = this.pending;
      this.pending = null;
      waiter.resolve(this.takeFromQueue(Math.min(waiter.size, this.queuedBytes)));
    } else if (this.finished || this.error) {
      const waiter = this.pending;
      this.pending = null;
      waiter.reject(this.error ?? new ProtocolError('归档连接在帧传输中途结束'));
    }
  }

  private fail(err: Error): void {
    this.error = err;
    this.settle();
    this.flushReadableWaiters();
  }

  /**
   * 出错后“丢弃式排空”：持续读取并丢弃剩余字节，直到连接结束。
   *
   * HEAD 元数据非法时归档整体无效，但服务端仍需把请求体读完再响应，
   * 否则客户端可能因提早收到响应/连接被关而看到连接重置而不是归档错误。
   * 排空时不再理会队首水位：调用方已不会再消费，必须主动 read() 直到
   * null，才能让 socket 继续流动。丢弃的块即刻释放，内存保持常数。
   */
  async drain(): Promise<void> {
    this.discarding = true;
    this.queue.length = 0;
    this.queuedBytes = 0;
    while (!this.finished && !this.error) {
      await new Promise<void>((resolve) => {
        this.readableWaiters.push(resolve);
        // 已有数据滞留在内部缓冲时，'readable' 不会再触发，主动拉取
        setImmediate(() => this.pump());
      });
      if (this.error) {
        return;
      }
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
      const out = this.takeFromQueue(Math.min(max, this.queuedBytes));
      this.pump();
      return Promise.resolve(out);
    }
    if (this.finished) {
      return Promise.reject(
        this.error ?? new ProtocolError('归档连接在帧传输中途结束'),
      );
    }
    return new Promise<Buffer>((resolve, reject) => {
      this.pending = { size: max, resolve, reject };
      // 可能已有数据滞留在可读流内部缓冲中：主动拉取一次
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

  /** 一次性读取较短载荷（仅用于小型控制帧）。 */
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
      const buf = await this.readExact(Math.min(remaining, 32 * 1024));
      remaining -= buf.length;
      yield buf;
    }
  }
}

export { FRAME_EOFA };
