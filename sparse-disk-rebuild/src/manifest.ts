/**
 * HEAD 清单的流式 JSON 校验器。
 *
 * HEAD 载荷可能高达 256 MiB（运维采集清单），不能先读入内存再 JSON.parse。
 * 本校验器逐块消费原始字节，只做语法状态机 + 极少量元数据提取（顶层
 * diskSize 数值），内存占用与载荷大小无关。
 *
 * 校验通过后原始字节仍由调用方按序落盘；上传回执直接回放这份原始文本，
 * 因此清单的全部字段（包括重复键、超过 2^53 的整数、键/列表顺序）都逐字节
 * 保留，不会经历 JSON.parse -> JSON.stringify 的信息损失。
 *
 * 支持完整 JSON 语法（对象、数组、字符串转义、UTF-8、数字文法），要求
 * 顶层是对象，并拒绝尾部多余内容。末尾括号类型不配对（例如对象以 ']'
 * 收尾）会给出明确的格式错误。
 */

import { ProtocolError } from './format.js';

/** JSON 空白字节查找表。 */
const IS_WS = new Uint8Array(256);
IS_WS[0x20] = 1;
IS_WS[0x09] = 1;
IS_WS[0x0a] = 1;
IS_WS[0x0d] = 1;

/** 字符串内部需要离开“快速跳过”路径的字节：控制字符、引号、反斜杠、非 ASCII。 */
const STR_STOP = new Uint8Array(256);
for (let b = 0; b < 0x20; b++) {
  STR_STOP[b] = 1;
}
STR_STOP[0x22] = 1; // "
STR_STOP[0x5c] = 1; // \
for (let b = 0x80; b < 0x100; b++) {
  STR_STOP[b] = 1;
}

const MAX_DEPTH = 128;
const MAX_KEY_LENGTH = 4096;
const MAX_NUMBER_LENGTH = 64;

const enum St {
  Start = 0, // 顶层值
  ArrFirst, // '[' 之后：值或 ']'
  ArrNext, // 数组逗号之后：必须有值
  ObjVal, // 对象冒号之后：必须有值
  ObjFirstKey, // '{' 之后：字符串键或 '}'
  ObjKey, // 对象逗号之后：必须有字符串键
  Colon, // 键之后：':'
  AfterValue, // 容器内值之后：',' 或闭合
  Str,
  StrEscape,
  StrUnicode,
  Num,
  Lit,
  Done,
}

type NumSub = 'start' | 'sign' | 'zero' | 'int' | 'dot' | 'frac' | 'e' | 'esign' | 'exp';

interface Frame {
  kind: 'obj' | 'arr';
  key: string;
}

export interface ManifestInfo {
  byteLength: number;
  /** 顶层数值型 diskSize；不存在或非数字时为 undefined */
  diskSize?: number;
}

export class ManifestValidator {
  private state: St = St.Start;
  private readonly stack: Frame[] = [];
  private offset = 0;
  private rootKind: 'obj' | 'arr' | 'scalar' | '' = '';

  private stringIsKey = false;
  private strBuf = '';
  private strOverflow = false;
  private utf8Need = 0;

  private lit = '';
  private litPos = 0;

  private numSub: NumSub = 'start';
  private numCapture = false;
  private numText = '';
  private numTooLong = false;

  private uniHex = 0;
  private uniCount = 0;

  private diskSize: number | undefined;

  write(chunk: Buffer): void {
    const n = chunk.length;
    let i = 0;
    while (i < n) {
      // 长字符串（尤其是清单里的巨大填充串）走快速跳过路径。
      if (this.state === St.Str && this.utf8Need === 0 && !this.stringIsKey) {
        let j = i;
        while (j < n && STR_STOP[chunk[j]!] === 0) {
          j++;
        }
        this.offset += j - i;
        i = j;
        if (i >= n) {
          return;
        }
      }
      const b = chunk[i++]!;
      this.offset++;
      this.step(b);
    }
  }

  end(): ManifestInfo {
    if (this.state === St.Num) {
      this.finishNumber();
    }
    if (this.state === St.Lit) {
      this.fail(`字面量 ${this.lit} 不完整`);
    }
    if (this.state !== St.Done) {
      this.fail('JSON 未闭合或内容不完整');
    }
    if (this.stack.length !== 0) {
      this.fail('JSON 容器未闭合');
    }
    if (this.rootKind !== 'obj') {
      this.fail('HEAD 元数据顶层必须是 JSON 对象');
    }
    return { byteLength: this.offset, diskSize: this.diskSize };
  }

  // ---- 主状态机 ----

  private step(b: number): void {
    switch (this.state) {
      case St.Str:
        this.stepString(b);
        return;
      case St.StrEscape:
        this.stepEscape(b);
        return;
      case St.StrUnicode:
        this.stepUnicode(b);
        return;
      case St.Num:
        this.stepNumber(b);
        return;
      case St.Lit:
        this.stepLiteral(b);
        return;
      case St.Done:
        if (!IS_WS[b]) {
          this.fail('JSON 值之后存在多余内容');
        }
        return;
      default:
        break;
    }

    if (IS_WS[b]) {
      return;
    }
    if (b >= 0x80) {
      this.fail('JSON 结构位置出现非 ASCII 字节');
    }

    switch (this.state) {
      case St.Start:
        this.valueStart(b);
        return;
      case St.ArrFirst:
        if (b === 0x5d /* ] */) {
          this.closeContainer('arr');
        } else {
          this.valueStart(b);
        }
        return;
      case St.ArrNext:
        if (b === 0x5d) {
          this.fail('数组不支持尾随逗号');
        }
        this.valueStart(b);
        return;
      case St.ObjVal:
        this.valueStart(b);
        return;
      case St.ObjFirstKey:
        if (b === 0x7d /* } */) {
          this.closeContainer('obj');
        } else if (b === 0x22) {
          this.beginString(true);
        } else {
          this.fail('对象键必须是字符串');
        }
        return;
      case St.ObjKey:
        if (b === 0x22) {
          this.beginString(true);
        } else if (b === 0x7d) {
          this.fail('对象不支持尾随逗号');
        } else {
          this.fail('对象键必须是字符串');
        }
        return;
      case St.Colon:
        if (b === 0x3a /* : */) {
          this.state = St.ObjVal;
        } else {
          this.fail('对象键之后应为冒号');
        }
        return;
      case St.AfterValue: {
        const frame = this.stack[this.stack.length - 1]!;
        if (frame.kind === 'obj') {
          if (b === 0x2c /* , */) {
            this.state = St.ObjKey;
          } else if (b === 0x7d) {
            this.closeContainer('obj');
          } else if (b === 0x5d) {
            this.fail('括号不配对：对象应以 } 结束');
          } else {
            this.fail('对象成员之间应为逗号');
          }
        } else {
          if (b === 0x2c) {
            this.state = St.ArrNext;
          } else if (b === 0x5d) {
            this.closeContainer('arr');
          } else if (b === 0x7d) {
            this.fail('括号不配对：数组应以 ] 结束');
          } else {
            this.fail('数组元素之间应为逗号');
          }
        }
        return;
      }
      default:
        this.fail('内部状态错误');
    }
  }

  // ---- 值 ----

  private valueStart(b: number): void {
    if (this.stack.length === 0 && this.rootKind === '') {
      this.rootKind =
        b === 0x7b ? 'obj' : b === 0x5b ? 'arr' : 'scalar';
    }
    switch (b) {
      case 0x7b /* { */:
        this.push('obj');
        this.state = St.ObjFirstKey;
        return;
      case 0x5b /* [ */:
        this.push('arr');
        this.state = St.ArrFirst;
        return;
      case 0x22 /* " */:
        this.beginString(false);
        return;
      case 0x2d /* - */:
      case 0x30:
      case 0x31:
      case 0x32:
      case 0x33:
      case 0x34:
      case 0x35:
      case 0x36:
      case 0x37:
      case 0x38:
      case 0x39:
        this.beginNumber(b);
        return;
      case 0x74 /* t */:
      case 0x66 /* f */:
      case 0x6e /* n */:
        this.beginLiteral(b);
        return;
      default:
        this.fail('此处应为 JSON 值');
    }
  }

  private push(kind: 'obj' | 'arr'): void {
    if (this.stack.length >= MAX_DEPTH) {
      this.fail(`JSON 嵌套深度超过 ${MAX_DEPTH}`);
    }
    this.stack.push({ kind, key: '' });
  }

  private closeContainer(kind: 'obj' | 'arr'): void {
    const frame = this.stack[this.stack.length - 1]!;
    if (frame.kind !== kind) {
      this.fail(
        frame.kind === 'obj' ? '括号不配对：对象应以 } 结束' : '括号不配对：数组应以 ] 结束',
      );
    }
    this.stack.pop();
    this.afterValue();
  }

  private afterValue(): void {
    this.state = this.stack.length === 0 ? St.Done : St.AfterValue;
  }

  // ---- 字符串 ----

  private beginString(isKey: boolean): void {
    this.stringIsKey = isKey;
    this.strBuf = '';
    this.strOverflow = false;
    this.utf8Need = 0;
    this.state = St.Str;
  }

  private stepString(b: number): void {
    if (this.utf8Need > 0) {
      if (b < 0x80 || b > 0xbf) {
        this.fail('字符串包含非法 UTF-8 序列');
      }
      this.utf8Need--;
      return;
    }
    if (b < 0x20) {
      this.fail('字符串包含未转义的控制字符');
    }
    if (b === 0x22 /* " */) {
      if (this.stringIsKey) {
        const frame = this.stack[this.stack.length - 1]!;
        frame.key = this.strBuf;
        this.state = St.Colon;
      } else {
        this.afterValue();
      }
      return;
    }
    if (b === 0x5c /* \ */) {
      this.state = St.StrEscape;
      return;
    }
    if (b < 0x80) {
      this.appendStringChar(b);
      return;
    }
    // 非 ASCII：无论是否键名，都放弃键名提取（diskSize 是纯 ASCII 键），
    // 这样任何含非 ASCII 的键都不可能被误认成保留键。
    if (this.stringIsKey) {
      this.strOverflow = true;
    }
    let need: number;
    if (b >= 0xc2 && b <= 0xdf) {
      need = 1;
    } else if (b >= 0xe0 && b <= 0xef) {
      need = 2;
    } else if (b >= 0xf0 && b <= 0xf4) {
      need = 3;
    } else {
      this.fail('字符串包含非法 UTF-8 前导字节');
      return;
    }
    this.utf8Need = need;
  }

  private appendStringChar(b: number): void {
    if (!this.stringIsKey || this.strOverflow) {
      return;
    }
    if (this.strBuf.length >= MAX_KEY_LENGTH) {
      this.strOverflow = true;
      return;
    }
    this.strBuf += String.fromCharCode(b);
  }

  private stepEscape(b: number): void {
    let decoded = -1;
    switch (b) {
      case 0x22:
        decoded = 0x22;
        break;
      case 0x5c:
        decoded = 0x5c;
        break;
      case 0x2f:
        decoded = 0x2f;
        break;
      case 0x62:
        decoded = 0x08;
        break;
      case 0x66:
        decoded = 0x0c;
        break;
      case 0x6e:
        decoded = 0x0a;
        break;
      case 0x72:
        decoded = 0x0d;
        break;
      case 0x74:
        decoded = 0x09;
        break;
      case 0x75 /* u */:
        this.uniHex = 0;
        this.uniCount = 0;
        this.state = St.StrUnicode;
        return;
      default:
        this.fail('字符串包含非法转义');
        return;
    }
    this.appendStringChar(decoded);
    this.state = St.Str;
  }

  private stepUnicode(b: number): void {
    const nibble = hexValue(b);
    if (nibble < 0) {
      this.fail('\\u 转义后应为 4 位十六进制数');
      return;
    }
    this.uniHex = (this.uniHex << 4) | nibble;
    this.uniCount++;
    if (this.uniCount === 4) {
      if (this.uniHex < 0x80) {
        this.appendStringChar(this.uniHex);
      } else if (this.stringIsKey) {
        this.strOverflow = true;
      }
      this.state = St.Str;
    }
  }

  // ---- 数字 ----

  private beginNumber(b: number): void {
    this.numSub = 'start';
    this.numCapture = this.isTopLevelDiskSizeValue();
    this.numText = '';
    this.numTooLong = false;
    this.state = St.Num;
    this.stepNumber(b);
  }

  private isTopLevelDiskSizeValue(): boolean {
    if (this.stack.length !== 1) {
      return false;
    }
    const frame = this.stack[0]!;
    return frame.kind === 'obj' && frame.key === 'diskSize';
  }

  private stepNumber(b: number): void {
    const digit = b >= 0x30 && b <= 0x39;
    switch (this.numSub) {
      case 'start':
        if (b === 0x2d) {
          this.numSub = 'sign';
        } else if (b === 0x30) {
          this.numSub = 'zero';
          this.captureNumberChar(b);
        } else if (digit) {
          this.numSub = 'int';
          this.captureNumberChar(b);
        } else {
          this.fail('数字必须以 - 或数字开头');
        }
        return;
      case 'sign':
        if (b === 0x30) {
          this.numSub = 'zero';
          this.captureNumberChar(b);
        } else if (digit) {
          this.numSub = 'int';
          this.captureNumberChar(b);
        } else {
          this.fail('负号之后应为数字');
        }
        return;
      case 'zero':
        if (b === 0x2e) {
          this.numSub = 'dot';
          this.captureNumberChar(b);
        } else if (b === 0x65 || b === 0x45) {
          this.numSub = 'e';
          this.captureNumberChar(b);
        } else {
          this.finishNumber();
          this.step(b);
        }
        return;
      case 'int':
        if (digit) {
          this.captureNumberChar(b);
        } else if (b === 0x2e) {
          this.numSub = 'dot';
          this.captureNumberChar(b);
        } else if (b === 0x65 || b === 0x45) {
          this.numSub = 'e';
          this.captureNumberChar(b);
        } else {
          this.finishNumber();
          this.step(b);
        }
        return;
      case 'dot':
        if (digit) {
          this.numSub = 'frac';
          this.captureNumberChar(b);
        } else {
          this.fail('小数点之后应为数字');
        }
        return;
      case 'frac':
        if (digit) {
          this.captureNumberChar(b);
        } else if (b === 0x65 || b === 0x45) {
          this.numSub = 'e';
          this.captureNumberChar(b);
        } else {
          this.finishNumber();
          this.step(b);
        }
        return;
      case 'e':
        if (b === 0x2b || b === 0x2d) {
          this.numSub = 'esign';
          this.captureNumberChar(b);
        } else if (digit) {
          this.numSub = 'exp';
          this.captureNumberChar(b);
        } else {
          this.fail('指数标记之后应为数字');
        }
        return;
      case 'esign':
        if (digit) {
          this.numSub = 'exp';
          this.captureNumberChar(b);
        } else {
          this.fail('指数符号之后应为数字');
        }
        return;
      case 'exp':
        if (digit) {
          this.captureNumberChar(b);
        } else {
          this.finishNumber();
          this.step(b);
        }
        return;
    }
  }

  private captureNumberChar(b: number): void {
    if (!this.numCapture) {
      return;
    }
    if (this.numText.length >= MAX_NUMBER_LENGTH) {
      this.numTooLong = true;
      return;
    }
    this.numText += String.fromCharCode(b);
  }

  private finishNumber(): void {
    if (!isFinalNumberState(this.numSub)) {
      this.fail('数字不完整');
      return;
    }
    if (this.numCapture && !this.numTooLong) {
      this.diskSize = Number(this.numText);
    }
    this.numCapture = false;
    this.afterValue();
  }

  // ---- 字面量 ----

  private beginLiteral(b: number): void {
    this.lit = b === 0x74 ? 'true' : b === 0x66 ? 'false' : 'null';
    this.litPos = 1;
    this.state = St.Lit;
    if (this.litPos === this.lit.length) {
      this.afterValue();
    }
  }

  private stepLiteral(b: number): void {
    if (b !== this.lit.charCodeAt(this.litPos)) {
      this.fail(`字面量 ${this.lit} 不匹配`);
      return;
    }
    this.litPos++;
    if (this.litPos === this.lit.length) {
      this.afterValue();
    }
  }

  private fail(message: string): never {
    throw new ProtocolError(
      `HEAD 元数据格式错误：${message}（字节偏移 ${this.offset}）`,
    );
  }
}

function isFinalNumberState(sub: NumSub): boolean {
  return sub === 'zero' || sub === 'int' || sub === 'frac' || sub === 'exp';
}

function hexValue(b: number): number {
  if (b >= 0x30 && b <= 0x39) {
    return b - 0x30;
  }
  if (b >= 0x61 && b <= 0x66) {
    return b - 0x61 + 10;
  }
  if (b >= 0x41 && b <= 0x46) {
    return b - 0x41 + 10;
  }
  return -1;
}
