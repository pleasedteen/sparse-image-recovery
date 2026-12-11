/**
 * HEAD 元数据流式校验器。
 *
 * HEAD 载荷是 UTF-8 JSON，可能非常大（例如 200 MiB 的生产清单）。服务端
 * 绝不能把它整体读入 Buffer 再做 TextDecoder/JSON.parse：200 MiB 的 Buffer
 * 与随之生成的 JS 字符串/对象会把进程 RSS 推高到数百 MiB。
 *
 * 本校验器逐字节（跨数据块保持状态）完成两件事，全程只占用常数内存：
 *   1. 严格校验 UTF-8（拒绝过长编码、代理项、> U+10FFFF、截断序列）；
 *   2. 严格校验 JSON 语法（对象/数组嵌套、字符串与转义、数字语法、
 *      字面量、逗号/冒号、文档结束后只允许空白），但不构建任何值；
 *   3. 顺带提取顶层数值字段 `diskSize`，供服务端与自身容量核对。
 *
 * 语法错误统一抛出 ProtocolError，HTTP 层映射为 400（归档错误）。
 */

import { ProtocolError } from './format.js';

type ContainerKind = 'object' | 'array';
type FrameState =
  | 'key-or-end' // object: 期望键或 }
  | 'colon' // object: 刚读完键，期望 :
  | 'value' // object: 期望值
  | 'comma-or-end' // 两种容器：期望 , 或闭合
  | 'value-or-end'; // array 起始：期望值或 ]

interface Frame {
  kind: ContainerKind;
  state: FrameState;
  key: string | null;
  /** 刚消费了 ','：此时不允许立即闭合（拒绝尾随逗号）。 */
  afterComma: boolean;
}

type Mode = 'normal' | 'string' | 'number' | 'literal';

type NumberState =
  | 'minus'
  | 'zero'
  | 'int'
  | 'dot'
  | 'frac'
  | 'exp'
  | 'exp-sign'
  | 'exp-digits';

const KEY_CAPTURE_LIMIT = 32;

function isWhitespace(b: number): boolean {
  return b === 0x20 || b === 0x09 || b === 0x0a || b === 0x0d;
}

function isDigit(b: number): boolean {
  return b >= 0x30 && b <= 0x39;
}

function isHex(b: number): boolean {
  return (b >= 0x30 && b <= 0x39) || (b >= 0x41 && b <= 0x46) || (b >= 0x61 && b <= 0x66);
}

export class HeadMetadataValidator {
  private readonly frames: Frame[] = [];
  private mode: Mode = 'normal';
  private rootState: 'value' | 'done' = 'value';
  private offset = 0;

  // string 状态
  private stringIsKey = false;
  private escapePending = false;
  private unicodeLeft = 0;
  private utf8Need = 0;
  private utf8Cp = 0;
  private utf8Min = 0;
  private keyBuf = '';
  private keyOverflow = false;

  // number 状态
  private numState: NumberState = 'int';
  private numText = '';
  private captureNumber = false;

  // literal 状态
  private literal = '';
  private literalIndex = 0;

  private diskSizeValue: number | null = null;
  private rootKind: 'none' | 'object' | 'array' | 'scalar' = 'none';

  /** 顶层 `diskSize` 字段（若存在且为数字），否则 null。 */
  get diskSize(): number | null {
    return this.diskSizeValue;
  }

  /** 顶层值是否为 JSON 对象（SAX1 元数据要求为对象）。 */
  get rootIsObject(): boolean {
    return this.rootKind === 'object';
  }

  write(buf: Buffer): void {
    let i = 0;
    while (i < buf.length) {
      const b = buf[i]!;
      if (this.mode === 'number') {
        if (this.numberByte(b)) {
          i++;
        }
        // 未消费：数字在分隔符处结束，交给 normal 分支重处理同一字节
        continue;
      }
      if (this.mode === 'string') {
        this.stringByte(b);
        this.offset++;
        i++;
        continue;
      }
      if (this.mode === 'literal') {
        this.literalByte(b);
        this.offset++;
        i++;
        continue;
      }
      if (isWhitespace(b)) {
        this.offset++;
        i++;
        continue;
      }
      this.processNormal(b);
      this.offset++;
      i++;
    }
  }

  /** 归档载荷读取完毕时调用，确认没有悬空的字符串/数字/字面量或未闭合容器。 */
  end(): void {
    if (this.mode === 'string') {
      this.fail('字符串未闭合');
    }
    if (this.mode === 'number' || this.mode === 'literal') {
      this.fail('值未写完');
    }
    if (this.utf8Need > 0) {
      this.fail('UTF-8 多字节序列被截断');
    }
    if (this.frames.length !== 0 || this.rootState !== 'done') {
      this.fail('JSON 文档不完整');
    }
  }

  private fail(message: string): never {
    throw new ProtocolError(
      `HEAD 元数据不是合法 JSON（字节偏移 ${this.offset}：${message}）`,
    );
  }

  // ---- normal 状态 -------------------------------------------------------

  private processNormal(b: number): void {
    if (this.rootState === 'done') {
      this.fail('顶层值之后出现多余内容');
    }
    const top = this.frames[this.frames.length - 1];
    if (top === undefined) {
      this.startValue(b);
      return;
    }
    if (top.kind === 'object') {
      switch (top.state) {
        case 'key-or-end':
          if (b === 0x22) {
            this.startString(true);
            return;
          }
          if (b === 0x7d) {
            if (top.afterComma) {
              this.fail('对象出现尾随逗号');
            }
            this.closeContainer();
            return;
          }
          this.fail('对象内期望键或 }');
        // eslint-disable-next-line no-fallthrough
        case 'colon':
          if (b === 0x3a) {
            top.state = 'value';
            return;
          }
          this.fail('对象键后期望 :');
        // eslint-disable-next-line no-fallthrough
        case 'value':
          this.startValue(b);
          return;
        case 'comma-or-end':
          if (b === 0x2c) {
            top.state = 'key-or-end';
            top.afterComma = true;
            return;
          }
          if (b === 0x7d) {
            this.closeContainer();
            return;
          }
          this.fail('对象成员之间期望 , 或 }');
        default:
          this.fail('内部状态异常');
      }
    }
    switch (top.state) {
      case 'value-or-end':
        if (b === 0x5d) {
          if (top.afterComma) {
            this.fail('数组出现尾随逗号');
          }
          this.closeContainer();
          return;
        }
        this.startValue(b);
        return;
      case 'value':
        this.startValue(b);
        return;
      case 'comma-or-end':
        if (b === 0x2c) {
          top.state = 'value';
          top.afterComma = true;
          return;
        }
        if (b === 0x5d) {
          this.closeContainer();
          return;
        }
        this.fail('数组元素之间期望 , 或 ]');
      default:
        this.fail('内部状态异常');
    }
  }

  private startValue(b: number): void {
    if (this.frames.length === 0) {
      this.rootKind = b === 0x7b ? 'object' : b === 0x5b ? 'array' : 'scalar';
    }
    if (b === 0x7b) {
      this.frames.push({ kind: 'object', state: 'key-or-end', key: null, afterComma: false });
      return;
    }
    if (b === 0x5b) {
      this.frames.push({ kind: 'array', state: 'value-or-end', key: null, afterComma: false });
      return;
    }
    if (b === 0x22) {
      this.startString(false);
      return;
    }
    if (b === 0x74) {
      this.startLiteral('true');
      return;
    }
    if (b === 0x66) {
      this.startLiteral('false');
      return;
    }
    if (b === 0x6e) {
      this.startLiteral('null');
      return;
    }
    if (b === 0x2d || isDigit(b)) {
      this.startNumber(b);
      return;
    }
    this.fail(`非法值起始字节 0x${b.toString(16)}`);
  }

  private closeContainer(): void {
    this.frames.pop();
    this.valueComplete();
  }

  private valueComplete(): void {
    if (this.frames.length === 0) {
      this.rootState = 'done';
      return;
    }
    const top = this.frames[this.frames.length - 1]!;
    if (top.kind === 'object') {
      if (top.state !== 'value') {
        this.fail('内部状态异常');
      }
      top.state = 'comma-or-end';
      return;
    }
    if (top.state !== 'value' && top.state !== 'value-or-end') {
      this.fail('内部状态异常');
    }
    top.state = 'comma-or-end';
  }

  // ---- string ------------------------------------------------------------

  private startString(isKey: boolean): void {
    this.mode = 'string';
    this.stringIsKey = isKey;
    this.escapePending = false;
    this.unicodeLeft = 0;
    this.utf8Need = 0;
    if (isKey) {
      this.keyBuf = '';
      this.keyOverflow = false;
    }
  }

  private stringByte(b: number): void {
    if (this.unicodeLeft > 0) {
      if (!isHex(b)) {
        this.fail('\\u 转义需要 4 位十六进制');
      }
      this.unicodeLeft--;
      return;
    }
    if (this.escapePending) {
      this.escapePending = false;
      if (b === 0x75) {
        this.unicodeLeft = 4;
        return;
      }
      if (
        b === 0x22 ||
        b === 0x5c ||
        b === 0x2f ||
        b === 0x62 ||
        b === 0x66 ||
        b === 0x6e ||
        b === 0x72 ||
        b === 0x74
      ) {
        if (this.stringIsKey) {
          this.keyOverflow = true;
        }
        return;
      }
      this.fail('非法字符串转义');
    }
    if (this.utf8Need > 0) {
      if ((b & 0xc0) !== 0x80) {
        this.fail('UTF-8 续字节不合法');
      }
      this.utf8Cp = (this.utf8Cp << 6) | (b & 0x3f);
      this.utf8Need--;
      if (this.utf8Need === 0) {
        const cp = this.utf8Cp;
        if (cp < this.utf8Min || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) {
          this.fail('UTF-8 码点不合法');
        }
      }
      return;
    }
    if (b === 0x5c) {
      this.escapePending = true;
      return;
    }
    if (b === 0x22) {
      this.endString();
      return;
    }
    if (b < 0x20) {
      this.fail('字符串中出现未转义控制字符');
    }
    if (b < 0x80) {
      if (this.stringIsKey) {
        this.appendKeyByte(b);
      }
      return;
    }
    if (this.stringIsKey) {
      // 多字节键不可能是 "diskSize"
      this.keyOverflow = true;
    }
    let need: number;
    let cp: number;
    let min: number;
    if (b >= 0xc2 && b <= 0xdf) {
      need = 1;
      cp = b & 0x1f;
      min = 0x80;
    } else if (b >= 0xe0 && b <= 0xef) {
      need = 2;
      cp = b & 0x0f;
      min = 0x800;
    } else if (b >= 0xf0 && b <= 0xf4) {
      need = 3;
      cp = b & 0x07;
      min = 0x10000;
    } else {
      this.fail('非法 UTF-8 起始字节');
    }
    this.utf8Need = need;
    this.utf8Cp = cp;
    this.utf8Min = min;
  }

  private appendKeyByte(b: number): void {
    if (this.keyOverflow) {
      return;
    }
    if (this.keyBuf.length >= KEY_CAPTURE_LIMIT) {
      this.keyOverflow = true;
      return;
    }
    this.keyBuf += String.fromCharCode(b);
  }

  private endString(): void {
    this.mode = 'normal';
    if (this.stringIsKey) {
      const top = this.frames[this.frames.length - 1]!;
      top.state = 'colon';
      top.key = this.keyOverflow ? null : this.keyBuf;
      return;
    }
    this.valueComplete();
  }

  // ---- number ------------------------------------------------------------

  private startNumber(b: number): void {
    this.mode = 'number';
    this.numText = '';
    this.captureNumber = this.isTopLevelDiskSizeValue();
    if (b === 0x2d) {
      this.numState = 'minus';
    } else if (b === 0x30) {
      this.numState = 'zero';
    } else {
      this.numState = 'int';
    }
    if (this.captureNumber) {
      this.numText = String.fromCharCode(b);
    }
  }

  /** 返回 true 表示该字节属于数字；false 表示数字结束、需重处理该字节。 */
  private numberByte(b: number): boolean {
    switch (this.numState) {
      case 'minus':
        if (b === 0x30) {
          this.numState = 'zero';
        } else if (isDigit(b)) {
          this.numState = 'int';
        } else {
          this.fail('负号后期望数字');
        }
        break;
      case 'zero':
        if (b === 0x2e) {
          this.numState = 'dot';
        } else if (b === 0x65 || b === 0x45) {
          this.numState = 'exp';
        } else {
          return this.finishNumber(b);
        }
        break;
      case 'int':
        if (isDigit(b)) {
          // 继续
        } else if (b === 0x2e) {
          this.numState = 'dot';
        } else if (b === 0x65 || b === 0x45) {
          this.numState = 'exp';
        } else {
          return this.finishNumber(b);
        }
        break;
      case 'dot':
        if (!isDigit(b)) {
          this.fail('小数点后期望数字');
        }
        this.numState = 'frac';
        break;
      case 'frac':
        if (isDigit(b)) {
          // 继续
        } else if (b === 0x65 || b === 0x45) {
          this.numState = 'exp';
        } else {
          return this.finishNumber(b);
        }
        break;
      case 'exp':
        if (b === 0x2b || b === 0x2d) {
          this.numState = 'exp-sign';
        } else if (isDigit(b)) {
          this.numState = 'exp-digits';
        } else {
          this.fail('指数符号后期望数字');
        }
        break;
      case 'exp-sign':
        if (!isDigit(b)) {
          this.fail('指数符号后期望数字');
        }
        this.numState = 'exp-digits';
        break;
      case 'exp-digits':
        if (isDigit(b)) {
          // 继续
        } else {
          return this.finishNumber(b);
        }
        break;
    }
    if (this.captureNumber && this.numText.length < 64) {
      this.numText += String.fromCharCode(b);
    }
    return true;
  }

  private finishNumber(_next: number): false {
    this.mode = 'normal';
    if (this.captureNumber) {
      const value = Number(this.numText);
      if (Number.isFinite(value)) {
        this.diskSizeValue = value;
      }
    }
    this.captureNumber = false;
    this.valueComplete();
    return false;
  }

  private isTopLevelDiskSizeValue(): boolean {
    if (this.frames.length !== 1) {
      return false;
    }
    const top = this.frames[0]!;
    return top.kind === 'object' && top.state === 'value' && top.key === 'diskSize';
  }

  // ---- literal -----------------------------------------------------------

  private startLiteral(text: string): void {
    this.mode = 'literal';
    this.literal = text;
    this.literalIndex = 1;
  }

  private literalByte(b: number): void {
    if (b !== this.literal.charCodeAt(this.literalIndex)) {
      this.fail(`字面量 ${this.literal} 不匹配`);
    }
    this.literalIndex++;
    if (this.literalIndex === this.literal.length) {
      this.mode = 'normal';
      this.valueComplete();
    }
  }
}
