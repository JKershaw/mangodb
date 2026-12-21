/**
 * String expression operators.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { assertSafeRegex } from '../../regex-guard.ts';
import { convertToString } from './type-conversion.ts';
import { isBSONRegExpLike, isObjectIdLike } from '../../bson-types.ts';

/**
 * Render a value the way the server prints BSON in error messages
 * (e.g. `{a: "x", b: [1, 2]}`; dates as ISO-8601, ObjectIds as hex).
 */
export function renderValue(value: unknown, nested = false): string {
  if (value === null) return 'null';
  if (value === undefined) return 'missing';
  if (typeof value === 'string') return nested ? JSON.stringify(value) : value;
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return `[${value.map((v) => renderValue(v, true)).join(', ')}]`;
  if (typeof value === 'object') {
    if (isObjectIdLike(value)) return value.toHexString();
    const entries = Object.entries(value as Record<string, unknown>).map(
      ([k, v]) => `${k}: ${renderValue(v, true)}`
    );
    return `{${entries.join(', ')}}`;
  }
  return String(value);
}

/**
 * Coerce a value to a string the way string operators such as $toUpper and
 * $substrCP do: null/missing become '', numbers and dates are formatted, and
 * any other type fails.
 */
function coerceToString(value: unknown): string {
  if (value === null || value === undefined) return '';
  if (typeof value === 'string') return value;
  if (typeof value === 'number') return String(value);
  if (value instanceof Date) return value.toISOString();
  throw new MongoServerError(
    `can't convert from BSON type ${getBSONTypeName(value)} to String`,
    16007
  );
}

export function evalConcat(
  args: unknown[],
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const values: string[] = [];
  for (const a of args) {
    const v = evaluate(a, doc, vars);
    if (v === null || v === undefined) {
      return null;
    }
    if (typeof v !== 'string') {
      throw new MongoServerError(`$concat only supports strings, not ${getBSONTypeName(v)}`, 16702);
    }
    values.push(v);
  }

  return values.join('');
}

export function evalToUpper(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string {
  return coerceToString(evaluate(args, doc)).toUpperCase();
}

export function evalToLower(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string {
  return coerceToString(evaluate(args, doc)).toLowerCase();
}

export function evalSubstrCP(
  args: unknown[],
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string {
  const [strExpr, startExpr, countExpr] = args;
  const str = evaluate(strExpr, doc);
  const start = evaluate(startExpr, doc) as number;
  const count = evaluate(countExpr, doc) as number;

  const s = coerceToString(str);
  return s.substring(start, start + count);
}

export function evalStrLenCP(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number {
  const value = evaluate(args, doc);

  if (typeof value !== 'string') {
    throw new MongoServerError(
      `$strLenCP requires a string argument, found: ${getBSONTypeName(value)}`,
      34471
    );
  }

  return value.length;
}

export function evalSplit(
  args: unknown[],
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string[] | null {
  const [strExpr, delimExpr] = args;
  const str = evaluate(strExpr, doc);
  const delim = evaluate(delimExpr, doc);

  if (str === null || str === undefined || delim === null || delim === undefined) {
    return null;
  }

  if (typeof str !== 'string') {
    throw new MongoServerError(
      `$split requires an expression that evaluates to a string as a first argument, found: ${getBSONTypeName(str)}`,
      40085
    );
  }

  const delimRegex = typeof delim === 'string' ? null : asRegex('$split', delim);
  if (typeof delim !== 'string' && delimRegex === null) {
    // MongoDB 8.3 takes a regular expression too (8.2: code 10503900, 'a string').
    throw new MongoServerError(
      `$split requires an expression that evaluates to a string or regular expression as a second argument, found: ${getBSONTypeName(delim)}`,
      40086
    );
  }

  if (delimRegex !== null) {
    return splitByRegex(str, delimRegex);
  }

  if (delim === '') {
    throw new MongoServerError('$split requires a non-empty separator', 40087);
  }

  return str.split(delim as string);
}

/**
 * A regular expression argument of $split/$replaceOne/$replaceAll as a JavaScript RegExp with the
 * global flag, or null when the value is not a regular expression (a JavaScript RegExp or a
 * BSONRegExp). The pattern goes through the same guard and compile step as $regexMatch.
 */
function asRegex(op: string, value: unknown): RegExp | null {
  if (value instanceof RegExp) return compileRegex(op, value.source, withGlobal(value.flags));
  if (isBSONRegExpLike(value)) return compileRegex(op, value.pattern, withGlobal(value.options));
  return null;
}

function withGlobal(flags: string): string {
  return flags.includes('g') ? flags : `${flags}g`;
}

/**
 * $split on a regular expression, as MongoDB 8.3 does it: the text before each match, then the
 * match's capture groups, then the rest. An empty match splits too (`abc` on `x*` is
 * `['', 'a', 'b', 'c', '']`), unlike JavaScript's `split`.
 */
function splitByRegex(str: string, re: RegExp): string[] {
  const pieces: string[] = [];
  let previousEnd = 0;
  for (const match of str.matchAll(re)) {
    pieces.push(str.slice(previousEnd, match.index));
    for (const capture of match.slice(1)) pieces.push(capture ?? '');
    previousEnd = match.index + match[0].length;
  }
  pieces.push(str.slice(previousEnd));
  return pieces;
}

/**
 * Validate $trim/$ltrim/$rtrim arguments. Returns null when the result is
 * null (null/missing input or chars), undefined for the default whitespace
 * set, or the chars string.
 */
function checkTrimArgs(
  op: string,
  input: unknown,
  charsExpr: unknown,
  doc: Document,
  evaluate: EvaluateExpressionFn
): string | null | undefined {
  if (input === null || input === undefined) {
    return null;
  }
  if (typeof input !== 'string') {
    throw new MongoServerError(
      `${op} requires its input to be a string, got ${renderValue(input)} (of type ${getBSONTypeName(input)}) instead.`,
      50699
    );
  }
  if (charsExpr === undefined) {
    return undefined;
  }
  const chars = evaluate(charsExpr, doc);
  if (chars === null || chars === undefined) {
    return null;
  }
  if (typeof chars !== 'string') {
    throw new MongoServerError(
      `${op} requires 'chars' to be a string, got ${renderValue(chars)} (of type ${getBSONTypeName(chars)}) instead.`,
      50700
    );
  }
  return chars;
}

export function evalTrim(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const spec = args as { input: unknown; chars?: unknown };
  const input = evaluate(spec.input, doc);
  const chars = checkTrimArgs('$trim', input, spec.chars, doc, evaluate);
  if (chars === null) {
    return null;
  }
  const str = input as string;

  if (chars !== undefined) {
    const charSet = new Set(chars.split(''));
    let start = 0;
    let end = str.length;
    while (start < end && charSet.has(str[start])) start++;
    while (end > start && charSet.has(str[end - 1])) end--;
    return str.substring(start, end);
  }

  return str.trim();
}

export function evalLTrim(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const spec = args as { input: unknown; chars?: unknown };
  const input = evaluate(spec.input, doc);
  const chars = checkTrimArgs('$ltrim', input, spec.chars, doc, evaluate);
  if (chars === null) {
    return null;
  }
  const str = input as string;

  if (chars !== undefined) {
    const charSet = new Set(chars.split(''));
    let start = 0;
    while (start < str.length && charSet.has(str[start])) start++;
    return str.substring(start);
  }

  return str.trimStart();
}

export function evalRTrim(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const spec = args as { input: unknown; chars?: unknown };
  const input = evaluate(spec.input, doc);
  const chars = checkTrimArgs('$rtrim', input, spec.chars, doc, evaluate);
  if (chars === null) {
    return null;
  }
  const str = input as string;

  if (chars !== undefined) {
    const charSet = new Set(chars.split(''));
    let end = str.length;
    while (end > 0 && charSet.has(str[end - 1])) end--;
    return str.substring(0, end);
  }

  return str.trimEnd();
}

export function evalToString(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const value = evaluate(args, doc);

  if (value === null || value === undefined) {
    return null;
  }

  // One rule for $toString and $convert to 'string' (type-conversion.ts).
  return convertToString(value);
}

export function evalIndexOfCP(
  args: unknown[],
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const [strExpr, substrExpr, startExpr, endExpr] = args;
  const str = evaluate(strExpr, doc);
  const substr = evaluate(substrExpr, doc);
  const start = startExpr !== undefined ? (evaluate(startExpr, doc) as number) : 0;
  const end = endExpr !== undefined ? (evaluate(endExpr, doc) as number) : undefined;

  if (str === null || str === undefined) {
    return null;
  }

  if (typeof str !== 'string') {
    throw new MongoServerError(
      `$indexOfCP requires a string as the first argument, found: ${getBSONTypeName(str)}`,
      40093
    );
  }

  if (typeof substr !== 'string') {
    throw new MongoServerError(
      `$indexOfCP requires a string as the second argument, found: ${getBSONTypeName(substr)}`,
      40094
    );
  }

  const searchStr = end !== undefined ? str.substring(0, end) : str;
  return searchStr.indexOf(substr, start);
}

/**
 * Validate the arguments shared by $regexFind/$regexFindAll/$regexMatch in
 * the server's order: regex, then options, then input. Returns null when the
 * result is null (null/missing input or regex).
 */
function checkRegexArgs(
  op: string,
  input: unknown,
  regex: unknown,
  options: unknown
): { regexStr: string; regexOptions: string } | null {
  let regexStr: string | null = null;
  let regexOptions = '';
  if (regex instanceof RegExp) {
    regexStr = regex.source;
    regexOptions = regex.flags;
  } else if (isBSONRegExpLike(regex)) {
    regexStr = regex.pattern;
    regexOptions = regex.options;
  } else if (typeof regex === 'string') {
    regexStr = regex;
  } else if (regex !== null && regex !== undefined) {
    throw new MongoServerError(`${op} needs 'regex' to be of type string or regex`, 51105);
  }
  if (options !== null && options !== undefined) {
    if (typeof options !== 'string') {
      throw new MongoServerError(`${op} needs 'options' to be of type string`, 51106);
    }
    regexOptions += options;
  }
  if (input !== null && input !== undefined && typeof input !== 'string') {
    throw new MongoServerError(`${op} needs 'input' to be of type string`, 51104);
  }
  if (input === null || input === undefined || regexStr === null) {
    return null;
  }
  return { regexStr, regexOptions };
}

/**
 * Compile a regex for $regexFind/$regexFindAll/$regexMatch. The server's
 * message carries the PCRE error text, which JavaScript cannot reproduce;
 * the code and prefix match. A pattern with a nested unbounded quantifier is refused first
 * (UnsafeRegexError, see src/regex-guard.ts).
 */
function compileRegex(op: string, source: string, flags: string): RegExp {
  assertSafeRegex(source, 51111, `Invalid Regex in ${op}: `);
  try {
    return new RegExp(source, flags);
  } catch (err) {
    throw new MongoServerError(`Invalid Regex in ${op}: ${(err as Error).message}`, 51111);
  }
}

/**
 * $regexFind - Returns info about first regex match.
 */
export function evalRegexFind(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): { match: string; idx: number; captures: string[] } | null {
  const spec = args as { input: unknown; regex: unknown; options?: unknown };
  const input = evaluate(spec.input, doc, vars);
  const regex = evaluate(spec.regex, doc, vars);
  const options = spec.options !== undefined ? evaluate(spec.options, doc, vars) : undefined;

  const parsed = checkRegexArgs('$regexFind', input, regex, options);
  if (parsed === null) {
    return null;
  }
  const { regexStr, regexOptions } = parsed;

  const re = compileRegex('$regexFind', regexStr, regexOptions.replace('g', ''));
  const match = re.exec(input as string);

  if (!match) {
    return null;
  }

  return {
    match: match[0],
    idx: match.index,
    captures: match.slice(1),
  };
}

/**
 * $regexFindAll - Returns array of all regex matches.
 */
export function evalRegexFindAll(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Array<{ match: string; idx: number; captures: string[] }> {
  const spec = args as { input: unknown; regex: unknown; options?: unknown };
  const input = evaluate(spec.input, doc, vars);
  const regex = evaluate(spec.regex, doc, vars);
  const options = spec.options !== undefined ? evaluate(spec.options, doc, vars) : undefined;

  const parsed = checkRegexArgs('$regexFindAll', input, regex, options);
  if (parsed === null) {
    return [];
  }
  const { regexStr } = parsed;
  let { regexOptions } = parsed;

  // Always use global flag for findAll
  if (!regexOptions.includes('g')) {
    regexOptions += 'g';
  }

  const re = compileRegex('$regexFindAll', regexStr, regexOptions);
  const results: Array<{ match: string; idx: number; captures: string[] }> = [];
  let match: RegExpExecArray | null;

  while ((match = re.exec(input as string)) !== null) {
    results.push({
      match: match[0],
      idx: match.index,
      captures: match.slice(1),
    });
  }

  return results;
}

/**
 * $regexMatch - Returns true if string matches regex.
 */
export function evalRegexMatch(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const spec = args as { input: unknown; regex: unknown; options?: unknown };
  const input = evaluate(spec.input, doc, vars);
  const regex = evaluate(spec.regex, doc, vars);
  const options = spec.options !== undefined ? evaluate(spec.options, doc, vars) : undefined;

  const parsed = checkRegexArgs('$regexMatch', input, regex, options);
  if (parsed === null) {
    return false;
  }
  const { regexStr, regexOptions } = parsed;

  const re = compileRegex('$regexMatch', regexStr, regexOptions);
  return re.test(input as string);
}

/**
 * $replaceOne/$replaceAll argument check: each of input, find and
 * replacement must be a string or null/missing (which makes the result null).
 * `find` may also be a regular expression (MongoDB 8.3).
 */
function checkReplaceArg(op: string, name: string, value: unknown, code: number): void {
  if (value === null || value === undefined || typeof value === 'string') return;
  if (name === 'find' && (value instanceof RegExp || isBSONRegExpLike(value))) return;
  throw new MongoServerError(
    `${op} requires that '${name}' be a string${name === 'find' ? ' or regular expression' : ''}, found: ${renderValue(value)}`,
    code
  );
}

/**
 * $replaceOne - Replaces first occurrence of a search string or regular expression. The
 * replacement is literal: `$1` is not a back-reference.
 */
export function evalReplaceOne(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const spec = args as { input: unknown; find: unknown; replacement: unknown };
  const input = evaluate(spec.input, doc, vars);
  const find = evaluate(spec.find, doc, vars);
  const replacement = evaluate(spec.replacement, doc, vars);

  checkReplaceArg('$replaceOne', 'input', input, 10503904);
  checkReplaceArg('$replaceOne', 'find', find, 10503903);
  checkReplaceArg('$replaceOne', 'replacement', replacement, 10503902);

  if (typeof input !== 'string' || find === null || find === undefined) return null;
  if (typeof replacement !== 'string') return null;

  // A function, so `$&`, `$1` and `$$` in the replacement stay literal as they do on the server.
  if (typeof find === 'string') return input.replace(find, () => replacement);
  const re = asRegex('$replaceOne', find) as RegExp;
  const match = new RegExp(re.source, re.flags.replace('g', '')).exec(input);
  if (match === null) return input;
  return input.slice(0, match.index) + replacement + input.slice(match.index + match[0].length);
}

/**
 * $replaceAll - Replaces all occurrences of a search string or regular expression. The
 * replacement is literal, and an empty match is replaced too (`abc` on `x*` with `-` is
 * `-a-b-c-`).
 */
export function evalReplaceAll(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const spec = args as { input: unknown; find: unknown; replacement: unknown };
  const input = evaluate(spec.input, doc, vars);
  const find = evaluate(spec.find, doc, vars);
  const replacement = evaluate(spec.replacement, doc, vars);

  checkReplaceArg('$replaceAll', 'input', input, 10503904);
  checkReplaceArg('$replaceAll', 'find', find, 10503903);
  checkReplaceArg('$replaceAll', 'replacement', replacement, 10503902);

  if (typeof input !== 'string' || find === null || find === undefined) return null;
  if (typeof replacement !== 'string') return null;

  if (typeof find === 'string') return input.split(find).join(replacement);
  return input.replace(asRegex('$replaceAll', find) as RegExp, () => replacement);
}

/**
 * $strcasecmp - Case-insensitive string comparison.
 * Returns: -1 if str1 < str2, 0 if equal, 1 if str1 > str2
 */
export function evalStrcasecmp(
  args: unknown[],
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number {
  const [str1Expr, str2Expr] = args;
  const str1 = evaluate(str1Expr, doc, vars);
  const str2 = evaluate(str2Expr, doc, vars);

  const s1 = coerceToString(str1);
  const s2 = coerceToString(str2);

  const lower1 = s1.toLowerCase();
  const lower2 = s2.toLowerCase();

  if (lower1 < lower2) return -1;
  if (lower1 > lower2) return 1;
  return 0;
}

/**
 * $strLenBytes - Returns the number of UTF-8 encoded bytes in the string.
 */
export function evalStrLenBytes(
  args: unknown,
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number {
  const value = evaluate(args, doc);

  if (typeof value !== 'string') {
    throw new MongoServerError(
      `$strLenBytes requires a string argument, found: ${getBSONTypeName(value)}`,
      34473
    );
  }

  // Calculate UTF-8 byte length
  return new TextEncoder().encode(value).length;
}

/**
 * $indexOfBytes - Returns the byte index of first occurrence.
 */
export function evalIndexOfBytes(
  args: unknown[],
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const [strExpr, substrExpr, startExpr, endExpr] = args;
  const str = evaluate(strExpr, doc);
  const substr = evaluate(substrExpr, doc);
  const start = startExpr !== undefined ? (evaluate(startExpr, doc) as number) : 0;
  const end = endExpr !== undefined ? (evaluate(endExpr, doc) as number) : undefined;

  if (str === null || str === undefined) {
    return null;
  }

  if (typeof str !== 'string') {
    throw new MongoServerError(
      `$indexOfBytes requires a string as the first argument, found: ${getBSONTypeName(str)}`,
      40091
    );
  }

  if (typeof substr !== 'string') {
    throw new MongoServerError(
      `$indexOfBytes requires a string as the second argument, found: ${getBSONTypeName(substr)}`,
      40092
    );
  }

  // Convert to bytes
  const strBytes = new TextEncoder().encode(str);
  const substrBytes = new TextEncoder().encode(substr);

  const searchEnd = end !== undefined ? Math.min(end, strBytes.length) : strBytes.length;

  for (let i = start; i <= searchEnd - substrBytes.length; i++) {
    let found = true;
    for (let j = 0; j < substrBytes.length; j++) {
      if (strBytes[i + j] !== substrBytes[j]) {
        found = false;
        break;
      }
    }
    if (found) {
      return i;
    }
  }

  return -1;
}

/**
 * $substrBytes - Returns substring by byte positions.
 */
export function evalSubstrBytes(
  args: unknown[],
  doc: Document,
  _vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string {
  const [strExpr, startExpr, countExpr] = args;
  const str = evaluate(strExpr, doc);
  const start = evaluate(startExpr, doc) as number;
  const count = evaluate(countExpr, doc) as number;

  const strBytes = new TextEncoder().encode(coerceToString(str));
  const subBytes = strBytes.slice(start, start + count);
  return new TextDecoder().decode(subBytes);
}
