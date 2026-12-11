/**
 * 流式 JSON 校验器。
 *
 * HEAD 的元数据清单可能高达数百 MiB，不能整体读入内存后再 JSON.parse。
 * 本类按块增量校验完整的 JSON 语法（对象/数组配对、字符串转义、数字与
 * 字面量），并在不保存整体文档的前提下顺带提取顶层对象的 `diskSize` 标量。
 *
 * 用法：
 *   const v = new StreamingJsonValidator();
 *   for await (const chunk of ...) v.update(chunk);
 *   const result = v.finish();          // { ok, error?, numbers }
 *
 * 任意时刻内存占用恒定（仅少量状态与有限的键/数字缓冲），与文档大小无关。
 */

const enum CtxKind {
  Object = 1,
  Array = 2,
}

const enum ObjPhase {
  KeyOrEnd = 0, // 对象刚打开，可接键或 '}'
  Key = 1, // 逗号之后，必须接键
  Colon = 2,
  Value = 3,
  CommaOrEnd = 4,
}

const enum ArrPhase {
  ValueOrEnd = 0, // 数组刚打开，可接值或 ']'
  Value = 1, // 逗号之后，必须接值
  CommaOrEnd = 2,
}

interface ObjCtx {
  kind: CtxKind.Object;
  phase: ObjPhase;
  key: string | null;
}

interface ArrCtx {
  kind: CtxKind.Array;
  phase: ArrPhase;
}

type Ctx = ObjCtx | ArrCtx;

const MAX_CAPTURED_TOKEN = 64;

const enum StringRole {
  None = 0,
  Key = 1,
  Value = 2,
}

const enum EscapeMode {
  None = 0,
  AfterBackslash = 1,
  Unicode = 2,
}

function isWhitespace(code: number): boolean {
  return code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d;
}

function isDigit(code: number): boolean {
  return code >= 0x30 && code <= 0x39;
}

function isLetter(code: number): boolean {
  return (code >= 0x41 && code <= 0x5a) || (code >= 0x61 && code <= 0x7a);
}

function isHex(code: number): boolean {
  return isDigit(code) || (code >= 0x41 && code <= 0x46) || (code >= 0x61 && code <= 0x66);
}

const NUMBER_RE = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;

export interface JsonValidationResult {
  ok: boolean;
  error?: string;
  /** 顶层对象中出现的数值型字段（目前仅保留 diskSize） */
  numbers: Record<string, number>;
}

export class StreamingJsonValidator {
  private readonly stack: Ctx[] = [];
  private topPhase: 'value' | 'end' = 'value';
  private error: string | null = null;

  private inString = false;
  private stringRole = StringRole.None;
  private escapeMode: EscapeMode = EscapeMode.None;
  private unicodeLeft = 0;
  private stringBuf = '';
  private stringOverflow = false;

  private inNumber = false;
  private numberBuf = '';

  private inLiteral = false;
  private literalBuf = '';

  private readonly numbers: Record<string, number> = {};

  update(chunk: Buffer): void {
    if (this.error !== null) {
      return; // 已失败：继续排空调用方数据即可，不再做无用扫描
    }
    let i = 0;
    const len = chunk.length;
    while (i < len) {
      // 大字符串值（HEAD 常见的超大 note/pad 字段）走快速扫描，逐字节循环会被
      // 数百 MiB 放大；只需查找结束引号、反斜杠或需要报错的控制字符。
      if (this.inString && this.escapeMode === EscapeMode.None && this.stringRole === StringRole.Value) {
        while (i < len) {
          const b = chunk[i]!;
          if (b === 0x22 || b === 0x5c || b < 0x20) {
            break;
          }
          i++;
        }
        if (i >= len) {
          return;
        }
      }
      this.consume(chunk[i]!);
      if (this.error !== null) {
        return;
      }
      i++;
    }
  }

  finish(): JsonValidationResult {
    if (this.error !== null) {
      return { ok: false, error: this.error, numbers: this.numbers };
    }
    if (this.inString) {
      return { ok: false, error: '字符串未闭合', numbers: this.numbers };
    }
    if (this.inLiteral) {
      this.finishLiteral();
    }
    if (this.error !== null) {
      return { ok: false, error: this.error, numbers: this.numbers };
    }
    if (this.inNumber) {
      this.finishNumber();
    }
    if (this.error !== null) {
      return { ok: false, error: this.error, numbers: this.numbers };
    }
    if (this.stack.length !== 0) {
      return { ok: false, error: '括号未配平', numbers: this.numbers };
    }
    if (this.topPhase !== 'end') {
      return { ok: false, error: '缺少顶层 JSON 值', numbers: this.numbers };
    }
    return { ok: true, numbers: this.numbers };
  }

  private fail(message: string): void {
    if (this.error === null) {
      this.error = message;
    }
  }

  private topValueExpected(): boolean {
    return this.topPhase === 'value';
  }

  private valueExpected(): boolean {
    if (this.stack.length === 0) {
      return this.topPhase === 'value';
    }
    const ctx = this.stack[this.stack.length - 1]!;
    return ctx.kind === CtxKind.Object ? ctx.phase === ObjPhase.Value : ctx.phase !== ArrPhase.CommaOrEnd;
  }

  private keyExpected(): boolean {
    if (this.stack.length === 0) {
      return false;
    }
    const ctx = this.stack[this.stack.length - 1]!;
    return (
      ctx.kind === CtxKind.Object &&
      (ctx.phase === ObjPhase.KeyOrEnd || ctx.phase === ObjPhase.Key)
    );
  }

  /** 一个完整的 JSON 值刚刚结束。 */
  private completeValue(): void {
    if (this.stack.length === 0) {
      if (this.topPhase !== 'value') {
        this.fail('出现多余的顶层 JSON 值');
        return;
      }
      this.topPhase = 'end';
      return;
    }
    const ctx = this.stack[this.stack.length - 1]!;
    if (ctx.kind === CtxKind.Object) {
      if (ctx.phase !== ObjPhase.Value) {
        this.fail('此处不应出现值');
        return;
      }
      ctx.phase = ObjPhase.CommaOrEnd;
    } else {
      if (ctx.phase === ArrPhase.CommaOrEnd) {
        this.fail('此处不应出现数组元素');
        return;
      }
      ctx.phase = ArrPhase.CommaOrEnd;
    }
  }

  private beginString(role: StringRole): void {
    this.inString = true;
    this.escapeMode = EscapeMode.None;
    this.stringRole = role;
    this.stringBuf = '';
    this.stringOverflow = false;
  }

  private endString(): void {
    this.inString = false;
    this.escapeMode = EscapeMode.None;
    const role = this.stringRole;
    this.stringRole = StringRole.None;
    if (role === StringRole.Key) {
      const ctx = this.stack[this.stack.length - 1];
      if (!ctx || ctx.kind !== CtxKind.Object) {
        this.fail('键出现位置非法');
        return;
      }
      ctx.key = this.stringOverflow ? null : this.stringBuf;
      ctx.phase = ObjPhase.Colon;
      this.stringBuf = '';
    } else {
      this.completeValue();
    }
  }

  private finishNumber(): void {
    this.inNumber = false;
    const text = this.numberBuf;
    this.numberBuf = '';
    if (!NUMBER_RE.test(text)) {
      this.fail(`非法数字: ${text.slice(0, 32)}`);
      return;
    }
    this.captureTopLevelNumber(text);
    this.completeValue();
  }

  private finishLiteral(): void {
    this.inLiteral = false;
    const text = this.literalBuf;
    this.literalBuf = '';
    if (text !== 'true' && text !== 'false' && text !== 'null') {
      this.fail(`非法字面量: ${text.slice(0, 16)}`);
      return;
    }
    this.completeValue();
  }

  private captureTopLevelNumber(text: string): void {
    if (this.stack.length !== 1) {
      return;
    }
    const ctx = this.stack[0]!;
    if (ctx.kind !== CtxKind.Object || ctx.phase !== ObjPhase.Value || ctx.key !== 'diskSize') {
      return;
    }
    const value = Number(text);
    if (Number.isFinite(value)) {
      this.numbers.diskSize = value;
    }
  }

  private consume(code: number): void {
    if (this.inString) {
      this.consumeInString(code);
      return;
    }
    if (this.inNumber) {
      if (
        isDigit(code) ||
        code === 0x2d ||
        code === 0x2b ||
        code === 0x2e ||
        code === 0x65 ||
        code === 0x45
      ) {
        this.appendNumberChar(code);
        return;
      }
      this.finishNumber();
      if (this.error !== null) {
        return;
      }
    }
    if (this.inLiteral) {
      if (isLetter(code)) {
        this.appendLiteralChar(code);
        return;
      }
      this.finishLiteral();
      if (this.error !== null) {
        return;
      }
    }
    if (isWhitespace(code)) {
      return;
    }
    this.consumeStructural(code);
  }

  private consumeInString(code: number): void {
    if (this.escapeMode === EscapeMode.AfterBackslash) {
      if (code === 0x75) {
        // 'u'
        this.escapeMode = EscapeMode.Unicode;
        this.unicodeLeft = 4;
        return;
      }
      if (
        code === 0x22 || // '"'
        code === 0x5c || // '\'
        code === 0x2f || // '/'
        code === 0x62 || // 'b'
        code === 0x66 || // 'f'
        code === 0x6e || // 'n'
        code === 0x72 || // 'r'
        code === 0x74 // 't'
      ) {
        this.escapeMode = EscapeMode.None;
        if (this.stringRole === StringRole.Key && !this.stringOverflow) {
          this.pushStringChar(code);
        }
        return;
      }
      this.fail('非法转义序列');
      return;
    }
    if (this.escapeMode === EscapeMode.Unicode) {
      if (!isHex(code)) {
        this.fail('非法 Unicode 转义');
        return;
      }
      this.unicodeLeft--;
      if (this.unicodeLeft === 0) {
        this.escapeMode = EscapeMode.None;
      }
      return;
    }
    if (code === 0x5c) {
      this.escapeMode = EscapeMode.AfterBackslash;
      return;
    }
    if (code === 0x22) {
      this.endString();
      return;
    }
    if (code < 0x20) {
      this.fail('字符串中包含未转义的控制字符');
      return;
    }
    if (this.stringRole === StringRole.Key && !this.stringOverflow) {
      this.pushStringChar(code);
    }
  }

  private consumeStructural(code: number): void {
    switch (code) {
      case 0x7b: {
        // '{'
        if (!this.valueExpected()) {
          this.fail('此处不应出现对象');
          return;
        }
        this.stack.push({ kind: CtxKind.Object, phase: ObjPhase.KeyOrEnd, key: null });
        return;
      }
      case 0x5b: {
        // '['
        if (!this.valueExpected()) {
          this.fail('此处不应出现数组');
          return;
        }
        this.stack.push({ kind: CtxKind.Array, phase: ArrPhase.ValueOrEnd });
        return;
      }
      case 0x7d: {
        // '}'
        const ctx = this.stack[this.stack.length - 1];
        if (
          !ctx ||
          ctx.kind !== CtxKind.Object ||
          (ctx.phase !== ObjPhase.KeyOrEnd && ctx.phase !== ObjPhase.CommaOrEnd)
        ) {
          this.fail('不配对的右花括号');
          return;
        }
        this.stack.pop();
        this.completeValue();
        return;
      }
      case 0x5d: {
        // ']'
        const ctx = this.stack[this.stack.length - 1];
        if (
          !ctx ||
          ctx.kind !== CtxKind.Array ||
          (ctx.phase !== ArrPhase.ValueOrEnd && ctx.phase !== ArrPhase.CommaOrEnd)
        ) {
          this.fail('不配对的右方括号');
          return;
        }
        this.stack.pop();
        this.completeValue();
        return;
      }
      case 0x2c: {
        // ','
        const ctx = this.stack[this.stack.length - 1];
        if (!ctx) {
          this.fail('顶层不应出现逗号');
          return;
        }
        if (ctx.kind === CtxKind.Object) {
          if (ctx.phase !== ObjPhase.CommaOrEnd) {
            this.fail('对象成员之间缺少值或多余的逗号');
            return;
          }
          ctx.phase = ObjPhase.Key;
          ctx.key = null;
        } else {
          if (ctx.phase !== ArrPhase.CommaOrEnd) {
            this.fail('数组元素之间缺少值或多余的逗号');
            return;
          }
          ctx.phase = ArrPhase.Value;
        }
        return;
      }
      case 0x3a: {
        // ':'
        const ctx = this.stack[this.stack.length - 1];
        if (!ctx || ctx.kind !== CtxKind.Object || ctx.phase !== ObjPhase.Colon) {
          this.fail('冒号出现位置非法');
          return;
        }
        ctx.phase = ObjPhase.Value;
        return;
      }
      case 0x22: {
        // '"'
        const isKey = this.keyExpected();
        if (!isKey && !this.valueExpected()) {
          this.fail('字符串出现位置非法');
          return;
        }
        this.beginString(isKey ? StringRole.Key : StringRole.Value);
        return;
      }
      default:
        break;
    }

    if (!this.valueExpected()) {
      this.fail(`意外的字符 0x${code.toString(16)}`);
      return;
    }
    if (code === 0x2d || isDigit(code)) {
      this.inNumber = true;
      this.numberBuf = String.fromCharCode(code);
      return;
    }
    if (code === 0x74 || code === 0x66 || code === 0x6e) {
      this.inLiteral = true;
      this.literalBuf = String.fromCharCode(code);
      return;
    }
    this.fail(`意外的字符 0x${code.toString(16)}`);
  }

  private pushStringChar(code: number): void {
    if (this.stringBuf.length >= MAX_CAPTURED_TOKEN) {
      this.stringOverflow = true;
      return;
    }
    this.stringBuf += String.fromCharCode(code);
  }

  private appendNumberChar(code: number): void {
    if (this.numberBuf.length < MAX_CAPTURED_TOKEN) {
      this.numberBuf += String.fromCharCode(code);
    } else {
      this.numberBuf += '!'; // 超长数字必然非法
    }
  }

  private appendLiteralChar(code: number): void {
    if (this.literalBuf.length < 8) {
      this.literalBuf += String.fromCharCode(code);
    } else {
      this.literalBuf += '!';
    }
  }
}
