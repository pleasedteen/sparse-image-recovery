/**
 * 增量 JSON 清单扫描器（SAX 风格，常驻内存与清单总大小无关）。
 *
 * 为什么需要它：HEAD 清单本身可能重达 224 MiB，且绝大部分体积是扩展字段
 * （例如一个超长字符串或超大数组）。`JSON.parse(整份字符串)` 会同时持有
 * 224 MiB Buffer、224 MiB JS 字符串与完整对象图，峰值 RSS 必然冲破
 * 192 MiB 预算。本扫描器逐块消费 UTF-8 解码后的文本：
 *
 *  - 按 RFC 8259 完整校验 JSON 语法，错误可以出现在最后一个字符
 *    （例如根对象最后的 '}' 被换成 'x'，或缺少闭合括号）；
 *  - 只提取根对象顶层的 diskSize / blockSize 标量供服务端校验；
 *  - 字符串内容、数字位、容器层级都不累计（仅保留 16 字符以内的键名
 *    与 32 字符以内的待提取数字），224 MiB 的扩展值只以 32 KiB 块流过。
 *
 * 扫描器本身不做 UTF-8 解码（由调用方用 TextDecoder({stream:true})
 * 处理跨块的多字节序列），也不持有输入块。
 */

import { ProtocolError } from './format.js';

export interface ManifestMeta {
  diskSize?: number;
  blockSize?: number;
}

type ObjectPhase =
  | 'expectKeyOrClose' // 刚进入对象（'{' 之后）：键或 '}'
  | 'expectKey' // 逗号之后：必须是键
  | 'expectColon' // 键结束：':'
  | 'expectValue' // 冒号之后：值
  | 'expectCommaOrClose'; // 值结束：',' 或 '}'

type ArrayPhase =
  | 'expectValueOrClose' // 刚进入数组（'[' 之后）：值或 ']'
  | 'expectValue' // 逗号之后：值
  | 'expectCommaOrClose'; // 值结束：',' 或 ']'

type Frame =
  | { container: 'object'; phase: ObjectPhase }
  | { container: 'array'; phase: ArrayPhase };

type LexMode =
  | 'struct' // 处于结构/空白位置
  | 'key' // 正在扫描对象键字符串正文
  | 'keyEsc' // 键字符串中刚遇到反斜杠
  | 'keyUni' // 键字符串中正在收集 \uXXXX
  | 'str' // 正在扫描字符串值正文
  | 'strEsc' // 值字符串中刚遇到反斜杠
  | 'strUni' // 值字符串中正在收集 \uXXXX
  | 'num' // 正在扫描数字
  | 'lit'; // 正在扫描 true/false/null

type NumPhase =
  | 'minus' // 已见 '-'，等待数字
  | 'zero' // 前导 0
  | 'int' // 非零整数位
  | 'dot' // 已见小数点，等待小数位
  | 'frac' // 小数位
  | 'e' // 已见 e/E，等待指数部分
  | 'expSign' // 已见指数符号，等待数字
  | 'exp'; // 指数数字位

const MAX_DEPTH = 100_000;
const INTERESTING_KEYS = new Set(['diskSize', 'blockSize']);
const SIMPLE_ESCAPES: Record<string, string> = {
  '"': '"',
  '\\': '\\',
  '/': '/',
  b: '\b',
  f: '\f',
  n: '\n',
  r: '\r',
  t: '\t',
};

function hexDigitValue(c: string): number {
  const code = c.charCodeAt(0);
  if (code >= 48 && code <= 57) return code - 48;
  if (code >= 65 && code <= 70) return code - 65 + 10;
  if (code >= 97 && code <= 102) return code - 97 + 10;
  return -1;
}

export class ManifestParser {
  private lex: LexMode = 'struct';
  private readonly frames: Frame[] = [];
  private rootDone = false;
  private charCount = 0;

  // 字符串转义 / \uXXXX 状态（键与值共用，靠 lex 区分）
  private unicodeLeft = 0;
  private unicodeValue = 0;

  // 根对象顶层有趣键的增量匹配（键名本身很短，截断到 16 字符即可）
  private keyTrack = false;
  private keyBuf = '';
  private pendingScalar: 'diskSize' | 'blockSize' | null = null;

  // 数字扫描状态；仅当数字正是待提取的顶层标量时才保留文本
  private numPhase: NumPhase = 'int';
  private numCaptureOn = false;
  private numCapture = '';

  // 字面量扫描
  private litWord = '';
  private litPos = 0;

  private readonly meta: ManifestMeta = {};

  /** 喂入一段已解码的 UTF-16 文本（可在任意字符边界分块）。 */
  push(text: string): void {
    for (let i = 0; i < text.length; i++) {
      this.feed(text[i]!);
    }
  }

  /** 全部字节喂完后调用：确认根值完整、无未闭合 token/容器。 */
  finish(): ManifestMeta {
    if (this.lex === 'num') {
      this.endNumber();
    } else if (this.lex === 'lit') {
      if (this.litPos !== this.litWord.length) {
        this.fail('字面量在清单结束时仍不完整');
      }
      this.lex = 'struct';
      this.completeValue();
    } else if (
      this.lex === 'key' ||
      this.lex === 'str' ||
      this.lex === 'keyEsc' ||
      this.lex === 'strEsc' ||
      this.lex === 'keyUni' ||
      this.lex === 'strUni'
    ) {
      this.fail('字符串在清单结束时仍未闭合');
    }
    if (this.frames.length > 0) {
      this.fail(`JSON 容器在清单结束时仍有 ${this.frames.length} 层未闭合`);
    }
    if (!this.rootDone) {
      this.fail('HEAD 清单为空或缺少完整 JSON 值');
    }
    return this.meta;
  }

  private fail(message: string): never {
    throw new ProtocolError(`清单 JSON 格式错误（字符偏移 ${this.charCount}）：${message}`);
  }

  private feed(c: string): void {
    this.charCount += 1;
    switch (this.lex) {
      case 'struct':
        this.feedStructural(c);
        break;
      case 'key':
        this.feedKeyBody(c);
        break;
      case 'keyEsc':
        this.feedKeyEscape(c);
        break;
      case 'keyUni':
        this.feedKeyUnicode(c);
        break;
      case 'str':
        this.feedStringBody(c);
        break;
      case 'strEsc':
        this.feedStringEscape(c);
        break;
      case 'strUni':
        this.feedStringUnicode(c);
        break;
      case 'num':
        this.feedNumber(c);
        break;
      case 'lit':
        this.feedLiteral(c);
        break;
    }
  }

  private feedStructural(c: string): void {
    // JSON 唯一允许的空白
    if (c === ' ' || c === '\t' || c === '\n' || c === '\r') {
      return;
    }
    if (this.rootDone) {
      this.fail('根 JSON 值结束后存在多余字符');
    }
    if (this.frames.length === 0) {
      this.startValue(c);
      return;
    }
    const top = this.frames[this.frames.length - 1]!;
    if (top.container === 'object') {
      switch (top.phase) {
        case 'expectKeyOrClose':
          if (c === '}') {
            this.closeContainer();
            return;
          }
          if (c === '"') {
            this.beginKey();
            return;
          }
          this.fail('对象成员必须以双引号键名开始');
        case 'expectKey':
          if (c === '"') {
            this.beginKey();
            return;
          }
          this.fail('逗号之后必须是对象键名字符串（不允许尾随逗号）');
        case 'expectColon':
          if (c === ':') {
            top.phase = 'expectValue';
            return;
          }
          this.fail("对象键名之后必须是 ':'");
        case 'expectValue':
          this.startValue(c);
          return;
        case 'expectCommaOrClose':
          if (c === ',') {
            top.phase = 'expectKey';
            return;
          }
          if (c === '}') {
            this.closeContainer();
            return;
          }
          this.fail("对象值之后必须是 ',' 或 '}'");
      }
    } else {
      switch (top.phase) {
        case 'expectValueOrClose':
          if (c === ']') {
            this.closeContainer();
            return;
          }
          this.startValue(c);
          return;
        case 'expectValue':
          this.startValue(c);
          return;
        case 'expectCommaOrClose':
          if (c === ',') {
            top.phase = 'expectValue';
            return;
          }
          if (c === ']') {
            this.closeContainer();
            return;
          }
          this.fail("数组元素之后必须是 ',' 或 ']'");
      }
    }
  }

  private beginKey(): void {
    this.lex = 'key';
    // 只有根对象（frames 中唯一且在栈底）的顶层键才需要提取
    this.keyTrack = this.frames.length === 1;
    this.keyBuf = '';
  }

  private feedKeyBody(c: string): void {
    if (c === '"') {
      this.lex = 'struct';
      if (this.keyTrack && INTERESTING_KEYS.has(this.keyBuf)) {
        this.pendingScalar = this.keyBuf as 'diskSize' | 'blockSize';
      }
      const top = this.frames[this.frames.length - 1];
      if (!top || top.container !== 'object') {
        this.fail('内部状态错误：键字符串不在对象帧中');
      }
      top.phase = 'expectColon';
      this.keyTrack = false;
      this.keyBuf = '';
      return;
    }
    if (c === '\\') {
      this.lex = 'keyEsc';
      return;
    }
    if (c.charCodeAt(0) < 0x20) {
      this.fail('键名中含有未转义的控制字符');
    }
    if (this.keyTrack && this.keyBuf.length < 16) {
      this.keyBuf += c;
    }
  }

  private feedKeyEscape(c: string): void {
    if (c === 'u') {
      this.lex = 'keyUni';
      this.unicodeLeft = 4;
      this.unicodeValue = 0;
      return;
    }
    const decoded = SIMPLE_ESCAPES[c];
    if (decoded === undefined) {
      this.fail(`键名中存在非法转义序列 \\${c}`);
    }
    this.lex = 'key';
    if (this.keyTrack && this.keyBuf.length < 16) {
      this.keyBuf += decoded;
    }
  }

  private feedKeyUnicode(c: string): void {
    const digit = hexDigitValue(c);
    if (digit < 0) {
      this.fail('\\u 转义后必须紧跟 4 位十六进制数字');
    }
    this.unicodeValue = (this.unicodeValue << 4) | digit;
    this.unicodeLeft -= 1;
    if (this.unicodeLeft === 0) {
      this.lex = 'key';
      if (this.keyTrack && this.keyBuf.length < 16) {
        this.keyBuf += String.fromCharCode(this.unicodeValue);
      }
    }
  }

  private feedStringBody(c: string): void {
    if (c === '"') {
      this.lex = 'struct';
      this.completeValue();
      return;
    }
    if (c === '\\') {
      this.lex = 'strEsc';
      return;
    }
    if (c.charCodeAt(0) < 0x20) {
      this.fail('字符串值中含有未转义的控制字符');
    }
  }

  private feedStringEscape(c: string): void {
    if (c === 'u') {
      this.lex = 'strUni';
      this.unicodeLeft = 4;
      this.unicodeValue = 0;
      return;
    }
    if (SIMPLE_ESCAPES[c] === undefined) {
      this.fail(`字符串中存在非法转义序列 \\${c}`);
    }
    this.lex = 'str';
  }

  private feedStringUnicode(c: string): void {
    const digit = hexDigitValue(c);
    if (digit < 0) {
      this.fail('\\u 转义后必须紧跟 4 位十六进制数字');
    }
    this.unicodeValue = (this.unicodeValue << 4) | digit;
    this.unicodeLeft -= 1;
    if (this.unicodeLeft === 0) {
      this.lex = 'str';
    }
  }

  private startValue(c: string): void {
    if (c === '{') {
      if (this.frames.length >= MAX_DEPTH) {
        this.fail(`JSON 嵌套深度超过上限 ${MAX_DEPTH}`);
      }
      this.frames.push({ container: 'object', phase: 'expectKeyOrClose' });
      return;
    }
    if (c === '[') {
      if (this.frames.length >= MAX_DEPTH) {
        this.fail(`JSON 嵌套深度超过上限 ${MAX_DEPTH}`);
      }
      this.frames.push({ container: 'array', phase: 'expectValueOrClose' });
      return;
    }
    if (c === '"') {
      this.lex = 'str';
      return;
    }
    if (c === '-' || (c >= '0' && c <= '9')) {
      this.lex = 'num';
      this.numPhase = c === '-' ? 'minus' : c === '0' ? 'zero' : 'int';
      this.numCaptureOn = this.pendingScalar !== null;
      this.numCapture = this.numCaptureOn ? c : '';
      return;
    }
    if (c === 't' || c === 'f' || c === 'n') {
      this.lex = 'lit';
      this.litWord = c === 't' ? 'true' : c === 'f' ? 'false' : 'null';
      this.litPos = 1; // 起始字符已经匹配
      return;
    }
    this.fail(`非法的 JSON 值起始字符 '${c}'`);
  }

  private feedNumber(c: string): void {
    // 数字被空白或结构分隔符终止：先收口数字，再让结构层处理该字符
    if (
      c === ' ' ||
      c === '\t' ||
      c === '\n' ||
      c === '\r' ||
      c === ',' ||
      c === '}' ||
      c === ']'
    ) {
      this.endNumber();
      this.lex = 'struct';
      this.feedStructural(c);
      return;
    }
    if (!this.absorbNumberChar(c)) {
      // 字符不能继续当前数字（如 01 的第二个数字、1.2.3 的第二个点）：
      // 结束已完整的数字，把当前字符交给结构层报错。
      this.endNumber();
      this.lex = 'struct';
      this.feedStructural(c);
      return;
    }
    if (this.numCaptureOn && this.numCapture.length < 32) {
      this.numCapture += c;
    }
  }

  /** 尝试把 c 吸收进当前数字状态；不能吸收时返回 false（不报错）。 */
  private absorbNumberChar(c: string): boolean {
    const code = c.charCodeAt(0);
    const isDigit = code >= 48 && code <= 57;
    switch (this.numPhase) {
      case 'minus':
        if (isDigit) {
          this.numPhase = c === '0' ? 'zero' : 'int';
          return true;
        }
        return false;
      case 'zero':
        if (c === '.') {
          this.numPhase = 'dot';
          return true;
        }
        if (c === 'e' || c === 'E') {
          this.numPhase = 'e';
          return true;
        }
        return false;
      case 'int':
        if (isDigit) {
          return true;
        }
        if (c === '.') {
          this.numPhase = 'dot';
          return true;
        }
        if (c === 'e' || c === 'E') {
          this.numPhase = 'e';
          return true;
        }
        return false;
      case 'dot':
        if (isDigit) {
          this.numPhase = 'frac';
          return true;
        }
        return false;
      case 'frac':
        if (isDigit) {
          return true;
        }
        if (c === 'e' || c === 'E') {
          this.numPhase = 'e';
          return true;
        }
        return false;
      case 'e':
        if (c === '+' || c === '-') {
          this.numPhase = 'expSign';
          return true;
        }
        if (isDigit) {
          this.numPhase = 'exp';
          return true;
        }
        return false;
      case 'expSign':
        if (isDigit) {
          this.numPhase = 'exp';
          return true;
        }
        return false;
      case 'exp':
        return isDigit;
    }
  }

  private endNumber(): void {
    if (
      this.numPhase !== 'zero' &&
      this.numPhase !== 'int' &&
      this.numPhase !== 'frac' &&
      this.numPhase !== 'exp'
    ) {
      this.fail('数字在清单结束前不完整');
    }
    if (this.numCaptureOn && this.pendingScalar !== null && this.numCapture.length > 0) {
      const value = Number(this.numCapture);
      if (Number.isFinite(value)) {
        this.meta[this.pendingScalar] = value;
      }
    }
    this.numCaptureOn = false;
    this.numCapture = '';
    this.completeValue();
  }

  private feedLiteral(c: string): void {
    if (this.litPos < this.litWord.length) {
      if (c !== this.litWord[this.litPos]) {
        this.fail(`非法字面量：期望 ${this.litWord} 的下一个字符`);
      }
      this.litPos += 1;
      return;
    }
    // 关键字已完整，当前字符是终止符：收口字面量后交给结构层
    this.lex = 'struct';
    this.completeValue();
    this.feedStructural(c);
  }

  /** 一个值（标量或容器）完整结束：所属容器进入“期望分隔符/闭合”阶段。 */
  private completeValue(): void {
    this.pendingScalar = null;
    const top = this.frames[this.frames.length - 1];
    if (!top) {
      this.rootDone = true;
      return;
    }
    top.phase = 'expectCommaOrClose';
  }

  private closeContainer(): void {
    this.frames.pop();
    this.pendingScalar = null;
    const parent = this.frames[this.frames.length - 1];
    if (!parent) {
      this.rootDone = true;
      return;
    }
    parent.phase = 'expectCommaOrClose';
  }
}
