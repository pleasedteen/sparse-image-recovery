/**
 * SAX1 流式读取器。
 *
 * 直接消费 Node 的 IncomingMessage：构造时挂上 'data' 监听使请求体进入
 * flowing 模式，数据块进入内部小队列；队列积压超过 QUEUE_HIGH_WATER 时
 * 调用 stream.pause()——在 flowing 模式下这会把背压经 HTTP 解析器/套接字
 * 传回发送方（TCP 接收窗口收敛），消费后再 resume，因此无论上传方多快，
 * 进程内最多只有一个高水位量级的缓冲，绝不会把整个归档/大清单读进内存。
 *
 * 注意：不能用 'readable' 事件 + 手动 read() 的泵模式并在其中 pause：
 * 那种模式下 pause 不会真正拦住 HTTP 解析器继续推送 body 块，快速上传时
 * 内部队列会无界增长到与载荷同阶（224 MiB 清单时实测队列本身就占 ~120 MiB）。
 *
 * 用法：
 *   const reader = new SaxReader(req);
 *   const head = await reader.nextHeader();      // 先读 HEAD
 *   for await (const chunk of reader.payload(head.payloadLength)) { ... }
 *   ...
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
  private streamError: Error | null = null;
  private pending: Waiter | null = null;

  constructor(stream: Readable) {
    this.stream = stream;
    // 'data' 监听使流进入 flowing 模式，pause/resume 才能向套接字传导背压。
    this.stream.on('data', (chunk: Buffer) => this.onData(chunk));
    this.stream.on('end', () => {
      this.finished = true;
      this.wakeWaiterEnd();
    });
    this.stream.on('error', (err) => this.fail(err));
  }

  private onData(chunk: Buffer): void {
    this.queue.push(chunk);
    this.queuedBytes += chunk.length;
    if (this.pending) {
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

  private wakeWaiterEnd(): void {
    if (this.pending && this.queuedBytes === 0) {
      const waiter = this.pending;
      this.pending = null;
      waiter.reject(new ProtocolError('归档连接在帧传输中途结束'));
    }
  }

  private fail(err: Error): void {
    this.streamError = err;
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
    if (this.streamError) {
      return Promise.reject(this.streamError);
    }
    if (this.queuedBytes > 0) {
      const n = Math.min(max, this.queuedBytes);
      const buf = this.takeFromQueue(n);
      // 取出数据后再按剩余积压决定恢复/暂停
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

  /** 一次性读取较短载荷（保留给小载荷场景；HEAD 大清单走 payload()）。 */
  async take(n: number): Promise<Buffer> {
    return this.readExact(n);
  }

  /**
   * 异步生成当前帧的压缩/JSON 载荷块（每块至多 32 KiB）。调用方必须把
   * 生成器跑完（或在致命错误时放弃整个上传），帧边界才能保持正确。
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
