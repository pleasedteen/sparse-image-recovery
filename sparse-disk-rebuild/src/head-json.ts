/**
 * HEAD 载荷的流式 JSON 校验器。
 *
 * HEAD 的元数据清单可能非常大（例如 224 MiB 的区段清单），不能整体
 * 读入内存再交给 JSON.parse。本校验器逐块消费 UTF-8 字节：
 *
 *  - 用 fatal 模式的 TextDecoder 增量解码，非法 UTF-8 立即报错；
 *  - 按 RFC 8259 语法逐字符校验，维护一个定深容器栈（默认上限 10 万层），
 *    因此内存与载荷大小无关；
 *  - 只有到载荷真正结束、容器栈为空且没有多余的尾随内容时才算合法，
 *    末尾嵌套括号错配、截断、尾随垃圾都会在这里被发现；
 *  - 顺带提取顶层 `diskSize` 数值（不保留其余字段，清单原文由调用方
 *    原样落盘，供回执逐项回显）。
 *
 * 错误统一抛出 ProtocolError，由 HTTP 层映射为 400 输入错误。
 */

import { ProtocolError } from './format.js';

const MAX_DEPTH = 100_000;
const MAX_NUMBER_LENGTH = 1024;
const MAX_KEY_LENGTH = 64;

type FrameKind = 'obj' | 'arr';
type Expect = 'keyOrEnd' | 'key' | 'colon' | 'value' | 'valueOrEnd' | 'commaOrEnd';
type RootExpect = Expect | 'rootDone';

interface Frame {
  kind: FrameKind;
  expect: Expect;
  /** 是否为顶层对象（用于识别顶层 diskSize 字段） */
  root: boolean;
}

export interface HeadJsonInfo {
  /** 顶层值是否为 JSON 对象（HEAD 清单要求是对象） */
  isObject: boolean;
  /** 顶层 diskSize 字段的数值；字段不存在或不是数值时为 null */
  diskSize: number | null;
}

function isHexDigit(code: number): boolean {
  return (
    (code >= 0x30 && code <= 0x39) ||
    (code >= 0x41 && code <= 0x46) ||
    (code >= 0x61 && code <= 0x66)
  );
}

function isNumberChar(code: number): boolean {
  return (
    (code >= 0x30 && code <= 0x39) ||
    code === 0x2b /* + */ ||
    code === 0x2d /* - */ ||
    code === 0x2e /* . */ ||
    code === 0x45 /* E */ ||
    code === 0x65 /* e */
  );
}

const NUMBER_RE = /^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/;

export class HeadJsonValidator {
  private readonly decoder = new TextDecoder('utf-8', {
    fatal: true,
    ignoreBOM: true,
  });

  private readonly stack: Frame[] = [];
  private rootDone = false;
  private rootIsObject = false;

  // 字符串状态
  private inString = false;
  private stringIsKey = false;
  private escape: 0 | 1 | 2 = 0; // 0 普通, 1 刚读到反斜杠, 2 \u 的 4 位十六进制
  private hexLeft = 0;
  private keyBuf = '';
  private keyOverflow = false;

  // 数值状态
  private inNumber = false;
  private numBuf = '';

  // 字面量状态（true / false / null）
  private literal: string | null = null;
  private literalIndex = 0;

  // 顶层 diskSize 识别
  private pendingKeyMatchesDiskSize = false;
  private currentValueField: 'diskSize' | null = null;
  private diskSizeText: string | null = null;
  private diskSizeNonNumber = false;

  constructor() {
    // 无状态初始化；所有字段已在声明处赋初值
  }

  feed(chunk: Buffer): void {
    let text: string;
    try {
      text = this.decoder.decode(chunk, { stream: true });
    } catch {
      throw new ProtocolError('HEAD 元数据不是合法 UTF-8');
    }
    this.scan(text);
  }

  /** 结束输入并返回提取到的信息；不完整或括号错配时抛 ProtocolError。 */
  finish(): HeadJsonInfo {
    let rest: string;
    try {
      rest = this.decoder.decode();
    } catch {
      throw new ProtocolError('HEAD 元数据不是合法 UTF-8');
    }
    if (rest.length > 0) {
      this.scan(rest);
    }
    if (this.literal !== null || this.inString) {
      throw new ProtocolError('HEAD 元数据 JSON 不完整');
    }
    if (this.inNumber) {
      // 顶层标量恰好结束于载荷末尾；容器内的数值会因栈非空在下报错
      this.finishNumber();
    }
    if (!this.rootDone || this.stack.length !== 0) {
      throw new ProtocolError('HEAD 元数据 JSON 不完整或括号错配');
    }
    let diskSize: number | null = null;
    if (this.diskSizeText !== null && !this.diskSizeNonNumber) {
      diskSize = Number(this.diskSizeText);
    }
    return { isObject: this.rootIsObject, diskSize };
  }

  private scan(text: string): void {
    const n = text.length;
    let i = 0;
    while (i < n) {
      if (this.inString) {
        i = this.scanString(text, i);
        continue;
      }
      if (this.inNumber) {
        const code = text.charCodeAt(i);
        if (isNumberChar(code)) {
          if (this.numBuf.length >= MAX_NUMBER_LENGTH) {
            throw new ProtocolError('HEAD 元数据 JSON 数值过长');
          }
          this.numBuf += text[i];
          i++;
          continue;
        }
        this.finishNumber();
        continue; // 同一个字符按“值之后”的状态重新处理
      }
      if (this.literal !== null) {
        const expected = this.literal;
        if (text[i] !== expected[this.literalIndex]) {
          throw new ProtocolError('HEAD 元数据 JSON 字面量非法');
        }
        this.literalIndex++;
        i++;
        if (this.literalIndex === expected.length) {
          this.literal = null;
          this.completeScalar(false);
        }
        continue;
      }

      const code = text.charCodeAt(i);
      if (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d) {
        i++;
        continue;
      }

      const expect = this.currentExpect();
      switch (expect) {
        case 'rootDone':
          throw new ProtocolError('HEAD 元数据 JSON 之后存在多余内容');
        case 'colon':
          if (code !== 0x3a /* : */) {
            throw new ProtocolError('HEAD 元数据 JSON 缺少冒号');
          }
          this.top().expect = 'value';
          i++;
          break;
        case 'keyOrEnd':
          if (code === 0x7d /* } */) {
            this.closeContainer('obj');
            i++;
          } else if (code === 0x22 /* " */) {
            this.beginString(true);
            i++;
          } else {
            throw new ProtocolError('HEAD 元数据 JSON 对象缺少键');
          }
          break;
        case 'key':
          if (code !== 0x22 /* " */) {
            throw new ProtocolError('HEAD 元数据 JSON 对象缺少键');
          }
          this.beginString(true);
          i++;
          break;
        case 'valueOrEnd':
          if (code === 0x5d /* ] */) {
            this.closeContainer('arr');
            i++;
          } else {
            this.beginValue(code);
            i++;
          }
          break;
        case 'value':
          this.beginValue(code);
          i++;
          break;
        case 'commaOrEnd': {
          const kind = this.top().kind;
          if (code === 0x2c /* , */) {
            this.top().expect = kind === 'obj' ? 'key' : 'value';
            i++;
          } else if (kind === 'obj' && code === 0x7d /* } */) {
            this.closeContainer('obj');
            i++;
          } else if (kind === 'arr' && code === 0x5d /* ] */) {
            this.closeContainer('arr');
            i++;
          } else {
            throw new ProtocolError('HEAD 元数据 JSON 缺少逗号或闭合括号');
          }
          break;
        }
        default:
          throw new ProtocolError('HEAD 元数据 JSON 状态异常');
      }
    }
  }

  private currentExpect(): RootExpect {
    if (this.stack.length === 0) {
      return this.rootDone ? 'rootDone' : 'value';
    }
    return this.top().expect;
  }

  private top(): Frame {
    const frame = this.stack[this.stack.length - 1];
    if (!frame) {
      throw new ProtocolError('HEAD 元数据 JSON 状态异常');
    }
    return frame;
  }

  private beginString(isKey: boolean): void {
    this.inString = true;
    this.stringIsKey = isKey;
    this.escape = 0;
    this.keyBuf = '';
    this.keyOverflow = false;
    if (!isKey) {
      this.currentValueField = this.beginValueCapture();
    }
  }

  /**
   * 在一个值的第一个字符到来时，判断该值是否属于顶层对象的 diskSize 字段。
   * 必须在修改任何容器/字段状态之前调用。
   */
  private beginValueCapture(): 'diskSize' | null {
    const frame = this.stack[this.stack.length - 1];
    let capture: 'diskSize' | null = null;
    if (
      frame !== undefined &&
      frame.root &&
      frame.kind === 'obj' &&
      this.pendingKeyMatchesDiskSize
    ) {
      capture = 'diskSize';
    }
    this.pendingKeyMatchesDiskSize = false;
    return capture;
  }

  private beginValue(code: number): void {
    if (code === 0x7b /* { */) {
      const capture = this.beginValueCapture();
      this.pushContainer('obj', capture);
      return;
    }
    if (code === 0x5b /* [ */) {
      const capture = this.beginValueCapture();
      this.pushContainer('arr', capture);
      return;
    }
    if (code === 0x22 /* " */) {
      this.beginString(false);
      return;
    }
    const capture = this.beginValueCapture();
    if (code === 0x2d /* - */ || (code >= 0x30 && code <= 0x39)) {
      this.currentValueField = capture;
      this.inNumber = true;
      this.numBuf = String.fromCharCode(code);
      return;
    }
    if (code === 0x74 /* t */) {
      this.currentValueField = capture;
      this.literal = 'true';
      this.literalIndex = 1;
      return;
    }
    if (code === 0x66 /* f */) {
      this.currentValueField = capture;
      this.literal = 'false';
      this.literalIndex = 1;
      return;
    }
    if (code === 0x6e /* n */) {
      this.currentValueField = capture;
      this.literal = 'null';
      this.literalIndex = 1;
      return;
    }
    throw new ProtocolError('HEAD 元数据 JSON 值非法');
  }

  private pushContainer(kind: FrameKind, capture: 'diskSize' | null): void {
    const isRoot = this.stack.length === 0;
    if (isRoot) {
      this.rootIsObject = kind === 'obj';
    }
    if (capture === 'diskSize') {
      // 顶层 diskSize 不是数值：按 JSON.parse 的语义视为“无该数值”
      this.diskSizeNonNumber = true;
      this.diskSizeText = null;
    }
    this.currentValueField = null;
    this.stack.push({
      kind,
      expect: kind === 'obj' ? 'keyOrEnd' : 'valueOrEnd',
      root: isRoot,
    });
    if (this.stack.length > MAX_DEPTH) {
      throw new ProtocolError('HEAD 元数据 JSON 嵌套过深');
    }
  }

  private closeContainer(kind: FrameKind): void {
    const frame = this.top();
    if (frame.kind !== kind) {
      throw new ProtocolError('HEAD 元数据 JSON 括号错配');
    }
    if (frame.expect !== 'commaOrEnd' && frame.expect !== 'keyOrEnd' && frame.expect !== 'valueOrEnd') {
      throw new ProtocolError('HEAD 元数据 JSON 缺少值');
    }
    this.stack.pop();
    this.completeValue();
  }

  private completeValue(): void {
    this.currentValueField = null;
    if (this.stack.length === 0) {
      this.rootDone = true;
      return;
    }
    this.top().expect = 'commaOrEnd';
  }

  private completeScalar(isNumber: boolean, numberText = ''): void {
    if (this.currentValueField === 'diskSize') {
      if (isNumber) {
        this.diskSizeText = numberText;
        this.diskSizeNonNumber = false;
      } else {
        this.diskSizeText = null;
        this.diskSizeNonNumber = true;
      }
    }
    this.currentValueField = null;
    this.completeValue();
  }

  private finishNumber(): void {
    const text = this.numBuf;
    this.inNumber = false;
    this.numBuf = '';
    if (!NUMBER_RE.test(text)) {
      throw new ProtocolError('HEAD 元数据 JSON 数值非法');
    }
    this.completeScalar(true, text);
  }

  /** 处理字符串内的字符，返回新的游标位置。 */
  private scanString(text: string, start: number): number {
    const n = text.length;
    let i = start;
    while (i < n) {
      const code = text.charCodeAt(i);
      if (this.escape === 0) {
        if (code === 0x22 /* " */) {
          i++;
          this.endString();
          return i;
        }
        if (code === 0x5c /* \ */) {
          this.escape = 1;
          i++;
          continue;
        }
        if (code < 0x20) {
          throw new ProtocolError('HEAD 元数据 JSON 字符串包含控制字符');
        }
        if (this.stringIsKey && !this.keyOverflow) {
          if (this.keyBuf.length < MAX_KEY_LENGTH) {
            this.keyBuf += text[i];
          } else {
            this.keyOverflow = true;
          }
        }
        i++;
        continue;
      }
      if (this.escape === 1) {
        if (code === 0x75 /* u */) {
          this.escape = 2;
          this.hexLeft = 4;
          i++;
          continue;
        }
        if (
          code === 0x22 ||
          code === 0x5c ||
          code === 0x2f ||
          code === 0x62 ||
          code === 0x66 ||
          code === 0x6e ||
          code === 0x72 ||
          code === 0x74
        ) {
          this.escape = 0;
          if (this.stringIsKey) {
            // 键里出现转义：不再尝试做 diskSize 字符串匹配
            this.keyOverflow = true;
          }
          i++;
          continue;
        }
        throw new ProtocolError('HEAD 元数据 JSON 字符串转义非法');
      }
      // escape === 2：等待 4 位十六进制
      if (!isHexDigit(code)) {
        throw new ProtocolError('HEAD 元数据 JSON 字符串转义非法');
      }
      this.hexLeft--;
      if (this.hexLeft === 0) {
        this.escape = 0;
        if (this.stringIsKey) {
          this.keyOverflow = true;
        }
      }
      i++;
      continue;
    }
    return n;
  }

  private endString(): void {
    this.inString = false;
    if (!this.stringIsKey) {
      this.stringIsKey = false;
      this.completeScalar(false);
      return;
    }
    this.stringIsKey = false;
    const frame = this.top();
    frame.expect = 'colon';
    const isRootObject = this.stack.length === 1 && frame.root;
    this.pendingKeyMatchesDiskSize =
      isRootObject && !this.keyOverflow && this.keyBuf === 'diskSize';
    this.keyBuf = '';
    this.keyOverflow = false;
  }
}
