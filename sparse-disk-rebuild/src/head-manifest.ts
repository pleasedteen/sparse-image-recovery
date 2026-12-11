/**
 * 流式 JSON 校验器：逐块消费 HEAD 清单字节，全程不缓存整份文档。
 *
 * 224 MiB 的“采集明细”清单不能走 Buffer + JSON.parse（单是 Buffer、
 * UTF-8 字符串与解析后的对象就会超过 192 MiB RSS 预算）。本状态机只
 * 做完整 JSON 语法校验，并在不保存任何字符串值的前提下抽取顶层
 * `diskSize` 数值；键名与数字 token 都很短，内存占用为常数。
 *
 * 典型故障：清单最后一个字节被改写（例如根对象收尾的 `}` 被异或成
 * 0x82）时，状态机要么在该字节处遇到非法 token，要么在 finish() 时
 * 发现括号未闭合，统一抛出 JsonFormatError，由存储层转成 ProtocolError
 * （HTTP 400 格式错误）。
 */

export class JsonFormatError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'JsonFormatError';
  }
}

type ContainerKind = 'obj' | 'arr';

/**
 * 容器帧的语法位置：
 *   对象：objEmpty（刚开括号，可闭合）→ objKey（逗号后，必须是键）
 *         → objColon（键已读，等待冒号后的值）→ objAfterVal（值已完成）
 *   数组：arrEmpty（刚开括号，可闭合）→ arrVal（逗号后，必须是值）
 *         → arrAfterVal（值已完成）
 */
type FrameState =
  | 'objEmpty'
  | 'objKey'
  | 'objColon'
  | 'objAfterVal'
  | 'arrEmpty'
  | 'arrVal'
  | 'arrAfterVal';

interface ContainerFrame {
  kind: ContainerKind;
  st: FrameState;
}

type Phase =
  | 'start' // 根值尚未开始
  | 'between' // 容器内：按帧状态等待键 / 冒号 / 值 / 分隔符 / 闭合
  | 'string' // 字符串内容
  | 'escape' // 字符串内的简单转义 \x
  | 'uescape' // 字符串内的 \uXXXX
  | 'number' // 数字 token
  | 'literal' // true / false / null
  | 'end'; // 根值已完整，只允许尾随空白

const WHITESPACE = new Set([0x20, 0x09, 0x0a, 0x0d]);
const DELIMITERS = new Set([...WHITESPACE, 0x2c /* , */, 0x7d /* } */, 0x5d /* ] */]);

function hexValue(b: number): number {
  if (b >= 0x30 && b <= 0x39) return b - 0x30;
  if (b >= 0x61 && b <= 0x66) return b - 0x61 + 10;
  if (b >= 0x41 && b <= 0x46) return b - 0x41 + 10;
  return -1;
}

export class StreamingJsonValidator {
  private readonly stack: ContainerFrame[] = [];
  private phase: Phase = 'start';

  // 字符串状态
  private stringIsKey = false;
  private keyBytes: number[] | null = null;
  private pendingKey: string | null = null;
  private utf8ContinuationLeft = 0;

  // \uXXXX 状态
  private unicodeHexLeft = 0;

  // 数字状态
  private numState:
    | 'minus'
    | 'zero'
    | 'digits'
    | 'dot'
    | 'frac'
    | 'exp'
    | 'expSign'
    | 'expDigits' = 'minus';
  private numBytes: number[] = [];

  // true/false/null 状态
  private literal = '';

  private diskSizeValue: number | undefined;

  /** 仅当顶层对象含 diskSize 数值字段时给出其值。 */
  get diskSize(): number | undefined {
    return this.diskSizeValue;
  }

  feed(chunk: Buffer): void {
    for (let i = 0; i < chunk.length; i++) {
      this.byte(chunk[i]!);
    }
  }

  /** 全部字节喂入后调用；文档不完整或根值后有杂字节时抛错。 */
  finish(): void {
    if (this.phase !== 'end' || this.stack.length !== 0) {
      throw new JsonFormatError('JSON 文档不完整：存在未闭合的括号或缺失的值');
    }
  }

  private byte(b: number): void {
    switch (this.phase) {
      case 'start':
        this.byteStart(b);
        break;
      case 'between':
        this.byteBetween(b);
        break;
      case 'string':
        this.byteString(b);
        break;
      case 'escape':
        this.byteEscape(b);
        break;
      case 'uescape':
        this.byteUnicodeEscape(b);
        break;
      case 'number':
        this.byteNumber(b);
        break;
      case 'literal':
        this.byteLiteral(b);
        break;
      case 'end':
        if (!WHITESPACE.has(b)) {
          throw new JsonFormatError('根 JSON 值结束后存在多余字节');
        }
        break;
    }
  }

  private byteStart(b: number): void {
    if (WHITESPACE.has(b)) {
      return;
    }
    if (b === 0x7b /* { */) {
      this.stack.push({ kind: 'obj', st: 'objEmpty' });
      this.phase = 'between';
      return;
    }
    if (b === 0x5b /* [ */) {
      this.stack.push({ kind: 'arr', st: 'arrEmpty' });
      this.phase = 'between';
      return;
    }
    if (b === 0x22 /* " */) {
      this.beginString(false);
      return;
    }
    if (b === 0x2d /* - */ || (b >= 0x30 && b <= 0x39)) {
      this.beginNumber(b);
      return;
    }
    if (b === 0x74 || b === 0x66 || b === 0x6e) {
      this.literal = String.fromCharCode(b);
      this.phase = 'literal';
      return;
    }
    throw new JsonFormatError(`非法 JSON 起始字节 0x${b.toString(16)}`);
  }

  /** 当前帧是否允许一个值（标量或嵌套容器）开始。 */
  private valueAllowed(frame: ContainerFrame): boolean {
    return frame.kind === 'obj'
      ? frame.st === 'objColon'
      : frame.st === 'arrEmpty' || frame.st === 'arrVal';
  }

  private byteBetween(b: number): void {
    if (WHITESPACE.has(b)) {
      return;
    }
    const top = this.stack[this.stack.length - 1];
    if (!top) {
      throw new JsonFormatError('内部状态错误：结构阶段缺少容器帧');
    }

    if (b === 0x7d /* } */) {
      if (top.kind !== 'obj' || (top.st !== 'objEmpty' && top.st !== 'objAfterVal')) {
        throw new JsonFormatError('出现不匹配的 }（尾随逗号或缺少对象键/值）');
      }
      this.stack.pop();
      this.containerClosed();
      return;
    }
    if (b === 0x5d /* ] */) {
      if (top.kind !== 'arr' || (top.st !== 'arrEmpty' && top.st !== 'arrAfterVal')) {
        throw new JsonFormatError('出现不匹配的 ]（尾随逗号或缺少数组元素）');
      }
      this.stack.pop();
      this.containerClosed();
      return;
    }
    if (b === 0x2c /* , */) {
      if (top.kind === 'obj') {
        if (top.st !== 'objAfterVal') {
          throw new JsonFormatError('对象中逗号只能出现在一个完整值之后');
        }
        top.st = 'objKey';
      } else {
        if (top.st !== 'arrAfterVal') {
          throw new JsonFormatError('数组中逗号只能出现在一个完整元素之后');
        }
        top.st = 'arrVal';
      }
      return;
    }
    if (b === 0x3a /* : */) {
      if (top.kind !== 'obj' || top.st !== 'objColon') {
        throw new JsonFormatError('对象键之后必须紧跟冒号');
      }
      return;
    }
    if (b === 0x22 /* " */) {
      const isKey = top.kind === 'obj' && (top.st === 'objEmpty' || top.st === 'objKey');
      if (!isKey && !this.valueAllowed(top)) {
        throw new JsonFormatError('当前位置不允许字符串值');
      }
      this.beginString(isKey);
      return;
    }
    if (b === 0x7b /* { */) {
      if (!this.valueAllowed(top)) {
        throw new JsonFormatError('当前位置不允许嵌套对象');
      }
      this.stack.push({ kind: 'obj', st: 'objEmpty' });
      return;
    }
    if (b === 0x5b /* [ */) {
      if (!this.valueAllowed(top)) {
        throw new JsonFormatError('当前位置不允许嵌套数组');
      }
      this.stack.push({ kind: 'arr', st: 'arrEmpty' });
      return;
    }
    if (b === 0x2d || (b >= 0x30 && b <= 0x39)) {
      if (!this.valueAllowed(top)) {
        throw new JsonFormatError('当前位置不允许数字值');
      }
      this.beginNumber(b);
      return;
    }
    if (b === 0x74 || b === 0x66 || b === 0x6e) {
      if (!this.valueAllowed(top)) {
        throw new JsonFormatError('当前位置不允许 true/false/null 值');
      }
      this.literal = String.fromCharCode(b);
      this.phase = 'literal';
      return;
    }
    throw new JsonFormatError(
      `JSON 结构位置出现非法字节 0x${b.toString(16)}（可能是清单末字节被改写）`,
    );
  }

  private beginString(isKey: boolean): void {
    this.phase = 'string';
    this.stringIsKey = isKey;
    this.keyBytes = isKey ? [] : null;
    this.utf8ContinuationLeft = 0;
  }

  private byteString(b: number): void {
    if (this.utf8ContinuationLeft > 0) {
      if ((b & 0xc0) !== 0x80) {
        throw new JsonFormatError('字符串内非法 UTF-8 续字节');
      }
      this.utf8ContinuationLeft--;
      return;
    }
    if (b === 0x22 /* " */) {
      this.endString();
      return;
    }
    if (b === 0x5c /* \ */) {
      this.phase = 'escape';
      return;
    }
    if (b < 0x20) {
      throw new JsonFormatError('JSON 字符串中存在未转义控制字符');
    }
    if (b >= 0x80) {
      if (b >= 0xc2 && b <= 0xdf) {
        this.utf8ContinuationLeft = 1;
      } else if (b >= 0xe0 && b <= 0xef) {
        this.utf8ContinuationLeft = 2;
      } else if (b >= 0xf0 && b <= 0xf4) {
        this.utf8ContinuationLeft = 3;
      } else {
        throw new JsonFormatError('字符串内非法 UTF-8 首字节');
      }
      return;
    }
    if (this.keyBytes) {
      this.keyBytes.push(b);
    }
  }

  private byteEscape(b: number): void {
    if (
      b === 0x22 ||
      b === 0x5c ||
      b === 0x2f ||
      b === 0x62 || // b
      b === 0x66 || // f
      b === 0x6e || // n
      b === 0x72 || // r
      b === 0x74 // t
    ) {
      this.phase = 'string';
      return;
    }
    if (b === 0x75 /* u */) {
      this.phase = 'uescape';
      this.unicodeHexLeft = 4;
      return;
    }
    throw new JsonFormatError('JSON 字符串中的非法转义序列');
  }

  private byteUnicodeEscape(b: number): void {
    if (hexValue(b) < 0) {
      throw new JsonFormatError('\\u 转义后必须跟 4 位十六进制');
    }
    this.unicodeHexLeft--;
    if (this.unicodeHexLeft === 0) {
      this.phase = 'string';
    }
  }

  private endString(): void {
    const key = this.keyBytes ? Buffer.from(this.keyBytes).toString('utf8') : null;
    this.keyBytes = null;
    if (this.stringIsKey) {
      const top = this.stack[this.stack.length - 1];
      if (!top || top.kind !== 'obj') {
        throw new JsonFormatError('键字符串不在对象内');
      }
      top.st = 'objColon';
      this.pendingKey = key;
      this.phase = 'between';
      return;
    }
    this.completeScalarValue();
  }

  private beginNumber(b: number): void {
    this.numBytes = [b];
    if (b === 0x2d) {
      this.numState = 'minus';
    } else if (b === 0x30) {
      this.numState = 'zero';
    } else {
      this.numState = 'digits';
    }
    this.phase = 'number';
  }

  private byteNumber(b: number): void {
    // 数字结束：当前字节是分隔符，先收尾数字，再把该字节交给结构状态处理。
    if (DELIMITERS.has(b)) {
      this.finishNumber();
      this.byteBetween(b);
      return;
    }
    const isDigit = b >= 0x30 && b <= 0x39;
    switch (this.numState) {
      case 'minus':
        if (b === 0x30) {
          this.numState = 'zero';
        } else if (b >= 0x31 && b <= 0x39) {
          this.numState = 'digits';
        } else {
          throw new JsonFormatError('非法数字：负号后必须是数字');
        }
        break;
      case 'zero':
        if (b === 0x2e) {
          this.numState = 'dot';
        } else if (b === 0x65 || b === 0x45) {
          this.numState = 'exp';
        } else {
          throw new JsonFormatError('非法数字：前导零后只能接 . 或指数');
        }
        break;
      case 'digits':
        if (isDigit) {
          break;
        }
        if (b === 0x2e) {
          this.numState = 'dot';
        } else if (b === 0x65 || b === 0x45) {
          this.numState = 'exp';
        } else {
          throw new JsonFormatError('非法数字 token');
        }
        break;
      case 'dot':
        if (isDigit) {
          this.numState = 'frac';
        } else {
          throw new JsonFormatError('小数点后必须有数字');
        }
        break;
      case 'frac':
        if (isDigit) {
          break;
        }
        if (b === 0x65 || b === 0x45) {
          this.numState = 'exp';
        } else {
          throw new JsonFormatError('小数部分后只能接指数或分隔符');
        }
        break;
      case 'exp':
        if (b === 0x2b || b === 0x2d) {
          this.numState = 'expSign';
        } else if (isDigit) {
          this.numState = 'expDigits';
        } else {
          throw new JsonFormatError('指数标记后必须有数字或符号');
        }
        break;
      case 'expSign':
        if (isDigit) {
          this.numState = 'expDigits';
        } else {
          throw new JsonFormatError('指数符号后必须有数字');
        }
        break;
      case 'expDigits':
        if (!isDigit) {
          throw new JsonFormatError('指数部分只能包含数字');
        }
        break;
    }
    this.numBytes.push(b);
  }

  private finishNumber(): void {
    const terminal =
      this.numState === 'zero' ||
      this.numState === 'digits' ||
      this.numState === 'frac' ||
      this.numState === 'expDigits';
    if (!terminal) {
      throw new JsonFormatError('JSON 数字 token 不完整');
    }
    if (
      this.stack.length === 1 &&
      this.stack[0]?.kind === 'obj' &&
      this.pendingKey === 'diskSize'
    ) {
      const value = Number(Buffer.from(this.numBytes).toString('ascii'));
      if (Number.isSafeInteger(value) && value >= 0) {
        this.diskSizeValue = value;
      }
    }
    this.numBytes = [];
    this.completeScalarValue();
  }

  private byteLiteral(b: number): void {
    this.literal += String.fromCharCode(b);
    const keyword = this.literal.startsWith('t')
      ? 'true'
      : this.literal.startsWith('f')
        ? 'false'
        : this.literal.startsWith('n')
          ? 'null'
          : null;
    if (!keyword || !keyword.startsWith(this.literal)) {
      throw new JsonFormatError(`非法 JSON 字面量: ${this.literal}`);
    }
    if (this.literal === keyword) {
      this.literal = '';
      this.completeScalarValue();
    }
  }

  /** 一个标量值（字符串 / 数字 / 字面量）完成后的上下文簿记。 */
  private completeScalarValue(): void {
    if (this.stack.length === 0) {
      this.phase = 'end';
      return;
    }
    const top = this.stack[this.stack.length - 1]!;
    top.st = top.kind === 'obj' ? 'objAfterVal' : 'arrAfterVal';
    if (top.kind === 'obj') {
      this.pendingKey = null;
    }
    this.phase = 'between';
  }

  /** 一个容器闭合：它本身是父容器中的一个值（或根值）。 */
  private containerClosed(): void {
    if (this.stack.length === 0) {
      this.phase = 'end';
      return;
    }
    const parent = this.stack[this.stack.length - 1]!;
    parent.st = parent.kind === 'obj' ? 'objAfterVal' : 'arrAfterVal';
    if (parent.kind === 'obj') {
      this.pendingKey = null;
    }
    this.phase = 'between';
  }
}
