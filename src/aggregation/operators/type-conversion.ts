/**
 * Type conversion expression operators. Each has a parse function (the contract is at the top
 * of `operators/index.ts`): the argument count (50723 for `$toInt` and its siblings, 16020 for
 * `$type` and `$isNumber`) and the shape of `$convert`'s named parameters. What stays in the
 * handler needs a value: whether it converts, and `$convert`'s `to` (a constant `to` that names
 * no type is the optimizer's, MAN-48, and a field's is read per document).
 */
import { ObjectId } from 'bson';
import {
  isBSONRegExpLike,
  isBinaryLike,
  isBinaryValue,
  isDecimal128Like,
  isDoubleLike,
  isInt32Like,
  isLongLike,
  isMaxKeyLike,
  isMinKeyLike,
  isObjectIdLike,
  isTimestampLike,
} from '../../bson-types.ts';
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { parseDateString } from '../date-string.ts';
import { argumentList, namedArguments, operand, type Operand } from '../operand.ts';
import { expressionParseError } from '../stage-errors.ts';
import { parseUnary, type UnaryParsed } from './arithmetic.ts';

/** `{$toInt: x}` or `{$toInt: [x]}`: exactly one argument (50723 otherwise). */
export function parseConversion(op: string, args: unknown): UnaryParsed {
  const list = argumentList(args);
  if (list.length !== 1) {
    throw expressionParseError(`${op} requires a single argument, got ${list.length}`, 50723);
  }
  return { value: operand(list[0]) };
}
export const parseToInt = (args: unknown): UnaryParsed => parseConversion('$toInt', args);
export const parseToDouble = (args: unknown): UnaryParsed => parseConversion('$toDouble', args);
export const parseToBool = (args: unknown): UnaryParsed => parseConversion('$toBool', args);
export const parseToDate = (args: unknown): UnaryParsed => parseConversion('$toDate', args);
export const parseToLong = (args: unknown): UnaryParsed => parseConversion('$toLong', args);
export const parseToDecimal = (args: unknown): UnaryParsed => parseConversion('$toDecimal', args);
export const parseToObjectId = (args: unknown): UnaryParsed => parseConversion('$toObjectId', args);
export const parseType = (args: unknown): UnaryParsed => parseUnary('$type', args);
export const parseIsNumber = (args: unknown): UnaryParsed => parseUnary('$isNumber', args);

const NO_ON_ERROR = ' in $convert with no onError value';

/** A conversion failure ($convert's onError replaces these). */
function conversionFailure(message: string): MongoServerError {
  return new MongoServerError(`${message}${NO_ON_ERROR}`, 241);
}

function unsupported(value: unknown, target: string): MongoServerError {
  return conversionFailure(`Unsupported conversion from ${getBSONTypeName(value)} to ${target}`);
}

function parseFailure(value: string, reason: string): MongoServerError {
  return new MongoServerError(`Failed to parse number '${value}'${NO_ON_ERROR}: ${reason}`, 241);
}

function checkHex(value: string): void {
  if (/^[+-]?0[xX]/.test(value)) {
    throw new MongoServerError(`Illegal hexadecimal input${NO_ON_ERROR}: ${value}`, 241);
  }
}

/** Parse a string to an int (32-bit) or long (64-bit) the way the server does. */
function parseIntegerString(value: string, bits: 32 | 64): number {
  if (/^[+-]?$/.test(value)) {
    throw parseFailure(value, 'No digits');
  }
  checkHex(value);
  if (!/^[+-]?\d+$/.test(value)) {
    throw parseFailure(value, 'Did not consume whole string.');
  }
  const parsed = BigInt(value);
  const limit = 1n << BigInt(bits - 1);
  if (parsed < -limit || parsed >= limit) {
    throw parseFailure(value, 'Overflow');
  }
  return Number(parsed);
}

/** Parse a string to a double the way the server (strtod) does. */
function parseDoubleString(value: string): number {
  if (value === '') {
    throw parseFailure(value, 'Empty string');
  }
  checkHex(value);
  if (/^\s/.test(value)) {
    throw parseFailure(value, 'Leading whitespace');
  }
  // MongoDB 8.3 (8.2 said 'Did not consume any digits' for the first and ended the second
  // with a full stop): no number at the start is 'Invalid number', a number followed by
  // anything else is 'Did not consume whole string'.
  const special = /^([+-]?)(infinity|inf|nan)/i.exec(value);
  if (special) {
    if (special[0].length !== value.length) {
      throw parseFailure(value, 'Did not consume whole string');
    }
    if (special[2].toLowerCase() === 'nan') return NaN;
    return special[1] === '-' ? -Infinity : Infinity;
  }
  const prefix = /^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?/.exec(value);
  if (!prefix) {
    throw parseFailure(value, 'Invalid number');
  }
  if (prefix[0].length !== value.length) {
    throw parseFailure(value, 'Did not consume whole string');
  }
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) {
    throw parseFailure(value, 'Out of range');
  }
  return parsed;
}

/** Parse a string to a decimal (represented as a JS number). */
function parseDecimalString(value: string): number {
  if (value === '') {
    throw parseFailure(value, 'Empty string');
  }
  checkHex(value);
  const match = /^([+-]?)(?:((?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)|(inf|infinity)|(nan))$/i.exec(
    value
  );
  if (!match) {
    throw parseFailure(value, 'Failed to parse string to decimal');
  }
  if (match[4]) return NaN;
  if (match[3]) return match[1] === '-' ? -Infinity : Infinity;
  return Number(value);
}

/** Format a double like C++ ostream's default (%g, 6 significant digits). */
function formatDouble(value: number): string {
  if (value === 0 || !Number.isFinite(value)) return String(value);
  const exponent = Math.floor(Math.log10(Math.abs(value)));
  if (exponent < -5 || exponent >= 6) {
    const [mantissa, exp] = value.toExponential(5).split('e');
    const trimmed = mantissa.includes('.') ? mantissa.replace(/\.?0+$/, '') : mantissa;
    const sign = exp.startsWith('-') ? '-' : '+';
    return `${trimmed}e${sign}${exp.replace(/^[+-]/, '').padStart(2, '0')}`;
  }
  const fixed = value.toPrecision(6);
  return fixed.includes('.') ? fixed.replace(/\.?0+$/, '') : fixed;
}

/** Truncate a number to an int or long, failing on NaN, infinity or overflow. */
function numberToInteger(value: number, bits: 32 | 64): number {
  if (Number.isNaN(value)) {
    throw conversionFailure('Attempt to convert NaN value to integer type');
  }
  if (!Number.isFinite(value)) {
    throw conversionFailure('Attempt to convert infinity value to integer type');
  }
  const truncated = Math.trunc(value);
  const limit = 2 ** (bits - 1);
  if (truncated < -limit || truncated >= limit) {
    throw new MongoServerError(
      `Conversion would overflow target type${NO_ON_ERROR}: ${formatDouble(value)}`,
      241
    );
  }
  return truncated;
}

function convertToInt(value: unknown): number {
  if (typeof value === 'number') return numberToInteger(value, 32);
  if (typeof value === 'boolean') return value ? 1 : 0;
  if (typeof value === 'string') return parseIntegerString(value, 32);
  throw unsupported(value, 'int');
}

function convertToLong(value: unknown): number {
  if (typeof value === 'number') return numberToInteger(value, 64);
  if (typeof value === 'boolean') return value ? 1 : 0;
  if (typeof value === 'string') return parseIntegerString(value, 64);
  if (value instanceof Date) return value.getTime();
  throw unsupported(value, 'long');
}

function convertToDouble(value: unknown, target: 'double' | 'decimal'): number {
  if (typeof value === 'number') return value;
  if (typeof value === 'boolean') return value ? 1 : 0;
  if (typeof value === 'string') {
    return target === 'double' ? parseDoubleString(value) : parseDecimalString(value);
  }
  if (value instanceof Date) return value.getTime();
  throw unsupported(value, target);
}

function convertToBool(value: unknown): boolean {
  if (typeof value === 'number') return value !== 0;
  if (typeof value === 'boolean') return value;
  return true;
}

function convertToDate(value: unknown): Date {
  if (value instanceof Date) return value;
  if (typeof value === 'number') {
    // A 32-bit int has no date conversion; doubles (and longs) do.
    if (Number.isInteger(value) && value >= -(2 ** 31) && value < 2 ** 31) {
      throw unsupported(value, 'date');
    }
    return new Date(numberToInteger(value, 64));
  }
  if (typeof value === 'string') {
    return parseDateString(value);
  }
  if (isObjectIdLike(value)) return value.getTimestamp();
  throw unsupported(value, 'date');
}

function convertToObjectId(value: unknown): ObjectId {
  if (isObjectIdLike(value)) return value as ObjectId;
  if (typeof value === 'string') {
    const fail = (reason: string) =>
      new MongoServerError(`Failed to parse objectId '${value}'${NO_ON_ERROR}: ${reason}`, 241);
    if (value.length !== 24) {
      throw fail(`Invalid string length for parsing to OID, expected 24 but found ${value.length}`);
    }
    const bad = /[^0-9a-fA-F]/.exec(value);
    if (bad) {
      throw fail(`Invalid character found in hex string: ${bad[0]}`);
    }
    return new ObjectId(value);
  }
  throw unsupported(value, 'objectId');
}

export function convertToString(value: unknown): string {
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (value instanceof Date) return value.toISOString();
  if (isObjectIdLike(value)) return value.toHexString();
  // MongoDB 8.3 writes an object or an array as JSON (8.2: code 241, 'Unsupported conversion').
  if (Array.isArray(value) || isPlainObjectValue(value)) return toServerJson(value);
  throw unsupported(value, 'string');
}

function isPlainObjectValue(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    !(value instanceof Date) &&
    !(value instanceof RegExp) &&
    !isBinaryValue(value) &&
    !isObjectIdLike(value) &&
    !isDecimal128Like(value) &&
    !isLongLike(value) &&
    !isTimestampLike(value) &&
    !isBSONRegExpLike(value) &&
    !isMinKeyLike(value) &&
    !isMaxKeyLike(value) &&
    !isInt32Like(value) &&
    !isDoubleLike(value)
  );
}

/**
 * A double as the server writes it inside JSON: the shortest digits that read back, plain
 * unless the decimal exponent is below -4 or at least 16, and then `1e+16` / `1e-05` (an
 * exponent of at least two digits, with its sign). Integers have no `.0`, and -0 is `-0`.
 */
function jsonDouble(n: number): string {
  if (Object.is(n, -0)) return '-0';
  const [mantissa, exponent] = n.toExponential().split('e');
  const exp = Number(exponent);
  if (exp >= -4 && exp < 16) return String(n);
  return `${mantissa}e${exp < 0 ? '-' : '+'}${String(Math.abs(exp)).padStart(2, '0')}`;
}

/**
 * The text `$toString` and `$convert` give an object or an array on MongoDB 8.3: JSON with no
 * spaces, field names written as they are (not escaped), strings escaped as JSON, and the BSON
 * types that JSON has no form for written as strings: a date as ISO text, an ObjectId as hex, a
 * binary as base64, NaN and the infinities as `"NaN"`, `"Infinity"`, `"-Infinity"`, a regular
 * expression as `"/pattern/options"`, a timestamp as `"Timestamp(t, i)"`, MinKey and MaxKey as
 * their names. A Long and an Int32 are numbers, and a Decimal128 is its decimal text.
 */
function toServerJson(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'boolean') return String(value);
  if (typeof value === 'number') {
    return Number.isFinite(value) ? jsonDouble(value) : JSON.stringify(String(value));
  }
  if (typeof value === 'bigint') return String(value);
  if (value instanceof Date) return JSON.stringify(value.toISOString());
  if (isObjectIdLike(value)) return JSON.stringify(value.toHexString());
  if (isLongLike(value) || isDecimal128Like(value)) return String(value);
  if (isInt32Like(value) || isDoubleLike(value)) return toServerJson(value.value);
  if (isBinaryValue(value)) {
    return JSON.stringify(
      Buffer.from(isBinaryLike(value) ? value.buffer.subarray(0, value.position) : value).toString(
        'base64'
      )
    );
  }
  if (isTimestampLike(value)) return JSON.stringify(`Timestamp(${value.t}, ${value.i})`);
  if (value instanceof RegExp) return JSON.stringify(`/${value.source}/${value.flags}`);
  if (isBSONRegExpLike(value)) return JSON.stringify(`/${value.pattern}/${value.options}`);
  if (isMinKeyLike(value)) return '"MinKey"';
  if (isMaxKeyLike(value)) return '"MaxKey"';
  if (Array.isArray(value)) return `[${value.map(toServerJson).join(',')}]`;
  const fields = Object.entries(value as Record<string, unknown>).map(
    ([key, v]) => `"${key}":${toServerJson(v)}`
  );
  return `{${fields.join(',')}}`;
}

/** Run a single-argument conversion operator ($toInt etc.) on its parsed operand. */
function convertOrNull<T>(
  parsed: UnaryParsed,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn,
  convert: (value: unknown) => T
): T | null {
  const value = evaluate(parsed.value.expr, doc, vars);
  if (value === null || value === undefined) {
    return null;
  }
  return convert(value);
}

export function evalToInt(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  return convertOrNull(parseToInt(args), doc, vars, evaluate, convertToInt);
}

export function evalToDouble(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  return convertOrNull(parseToDouble(args), doc, vars, evaluate, (v) =>
    convertToDouble(v, 'double')
  );
}

export function evalToBool(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean | null {
  return convertOrNull(parseToBool(args), doc, vars, evaluate, convertToBool);
}

export function evalToDate(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Date | null {
  return convertOrNull(parseToDate(args), doc, vars, evaluate, convertToDate);
}

export function evalType(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string {
  // A missing field evaluates to undefined (an empty array is a value, `[]`), so the one
  // evaluation tells "missing" from "array" and there is no second lookup (MAN-76).
  const value = evaluate(parseType(args).value.expr, doc, vars);

  if (value === undefined) {
    return 'missing';
  }

  if (value === null) {
    return 'null';
  }

  if (typeof value === 'boolean') {
    return 'bool';
  }

  if (typeof value === 'number') {
    return 'double';
  }

  if (typeof value === 'string') {
    return 'string';
  }

  if (value instanceof Date) {
    return 'date';
  }

  if (Array.isArray(value)) {
    return 'array';
  }

  if (isObjectIdLike(value)) return 'objectId';

  if (typeof value === 'object') {
    return 'object';
  }

  return 'unknown';
}

/**
 * $isNumber - Returns true if the expression resolves to a number (int, long, double, decimal).
 */
export function evalIsNumber(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const value = evaluate(parseIsNumber(args).value.expr, doc, vars);
  return typeof value === 'number' && !isNaN(value);
}

/**
 * $toLong - Converts a value to a long (64-bit integer).
 * In JavaScript, we use Number and truncate to integer.
 */
export function evalToLong(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  return convertOrNull(parseToLong(args), doc, vars, evaluate, convertToLong);
}

/**
 * $toDecimal - Converts a value to a decimal (in JS, a number).
 */
export function evalToDecimal(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  return convertOrNull(parseToDecimal(args), doc, vars, evaluate, (v) =>
    convertToDouble(v, 'decimal')
  );
}

/**
 * $toObjectId - Converts a string to an ObjectId.
 */
export function evalToObjectId(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): ObjectId | null {
  return convertOrNull(parseToObjectId(args), doc, vars, evaluate, convertToObjectId);
}

/** BSON type names by numeric type code, as $convert's 'to' accepts them. */
const TYPE_CODES: Record<number, string> = {
  [-1]: 'minKey',
  0: 'missing',
  1: 'double',
  2: 'string',
  3: 'object',
  4: 'array',
  5: 'binData',
  6: 'undefined',
  7: 'objectId',
  8: 'bool',
  9: 'date',
  10: 'null',
  11: 'regex',
  12: 'dbPointer',
  13: 'javascript',
  14: 'symbol',
  15: 'javascriptWithScope',
  16: 'int',
  17: 'timestamp',
  18: 'long',
  19: 'decimal',
  127: 'maxKey',
};
const TYPE_NAMES = new Set(Object.values(TYPE_CODES));

const CONVERT_ARGS = new Set(['input', 'to', 'onError', 'onNull', 'format', 'byteOrder', 'base']);

const CONVERTERS: Record<string, (value: unknown) => unknown> = {
  double: (v) => convertToDouble(v, 'double'),
  decimal: (v) => convertToDouble(v, 'decimal'),
  string: convertToString,
  objectId: convertToObjectId,
  bool: convertToBool,
  date: convertToDate,
  int: convertToInt,
  long: convertToLong,
};

/** Resolve $convert's evaluated 'to' value to a BSON type name. */
function resolveTargetType(to: unknown): string {
  if (typeof to === 'string') {
    if (!TYPE_NAMES.has(to)) {
      throw new MongoServerError(`Unknown type name: ${to}`, 2);
    }
    return to;
  }
  if (typeof to === 'number') {
    if (!Number.isInteger(to)) {
      throw new MongoServerError("In $convert, numeric 'to' argument is not an integer", 9);
    }
    const name = TYPE_CODES[to];
    if (name === undefined) {
      throw new MongoServerError(
        `In $convert, numeric value for 'to' does not correspond to a BSON type: ${to}`,
        9
      );
    }
    return name;
  }
  // The server reads an object 'to' as {type, subtype}; report its 'type'.
  const shown =
    to !== null && typeof to === 'object' && !Array.isArray(to) && !(to instanceof Date)
      ? (to as { type?: unknown }).type
      : to;
  throw new MongoServerError(
    `$convert's 'to' argument must be a string or number, but is ${getBSONTypeName(shown)}`,
    9
  );
}

/** The operands of `$convert`, in the order the arguments were written. */
export interface ConvertParsed {
  input: Operand;
  to: Operand;
  onError?: Operand;
  onNull?: Operand;
  format?: Operand;
  byteOrder?: Operand;
  base?: Operand;
}

/**
 * `{$convert: {input, to, onError?, onNull?, format?, byteOrder?, base?}}`. The server reads
 * the names in the order written, so an unknown one is refused where it stands; a missing
 * `input` and then a missing `to` come after.
 */
export function parseConvert(args: unknown): ConvertParsed {
  const spec = namedArguments(args);
  if (spec === undefined) {
    throw expressionParseError(
      `$convert expects an object of named arguments but found: ${getBSONTypeName(args)}`,
      9
    );
  }
  const parsed: Record<string, Operand> = {};
  for (const [key, value] of Object.entries(spec)) {
    if (!CONVERT_ARGS.has(key)) {
      throw expressionParseError(`$convert found an unknown argument: ${key}`, 9);
    }
    if (value !== undefined) parsed[key] = operand(value);
  }
  if (parsed.input === undefined) {
    throw expressionParseError("Missing 'input' parameter to $convert", 9);
  }
  if (parsed.to === undefined) {
    throw expressionParseError("Missing 'to' parameter to $convert", 9);
  }
  return parsed as unknown as ConvertParsed;
}

/**
 * $convert - Generic type conversion operator.
 * Supports: string, bool, int, long, double, decimal, date, objectId
 */
export function evalConvert(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const spec = parseConvert(args);

  const toValue = evaluate(spec.to.expr, doc, vars);
  if (toValue === null || toValue === undefined) {
    return null;
  }
  const targetType = resolveTargetType(toValue);

  const inputValue = evaluate(spec.input.expr, doc, vars);
  if (inputValue === null || inputValue === undefined) {
    return spec.onNull !== undefined ? evaluate(spec.onNull.expr, doc, vars) : null;
  }

  try {
    const converter = CONVERTERS[targetType];
    if (converter) {
      return converter(inputValue);
    }
    if (getBSONTypeName(inputValue) === targetType) {
      return inputValue;
    }
    throw unsupported(inputValue, targetType);
  } catch (error) {
    if (spec.onError !== undefined && error instanceof MongoServerError && error.code === 241) {
      return evaluate(spec.onError.expr, doc, vars);
    }
    throw error;
  }
}
