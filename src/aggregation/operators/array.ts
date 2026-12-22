/**
 * Array expression operators.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { compareValues, getOwn, setOwn } from '../../document-utils.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { isObjectIdLike } from '../../bson-types.ts';
import { expressionParseError, formatBson } from '../stage-errors.ts';
import {
  operand,
  bound,
  checkVariableName,
  argumentList,
  boundedOperands,
  type Operand,
} from '../operand.ts';
import {
  parseUnary,
  parseBinary,
  parseVariadic,
  type UnaryParsed,
  type BinaryParsed,
  type VariadicParsed,
} from './arithmetic.ts';
import { isDoubleLike, isInt32Like, isLongLike, isDecimal128Like } from '../../bson-types.ts';

const INT32_MIN = -2147483648;
const INT32_MAX = 2147483647;

function isNullish(value: unknown): value is null | undefined {
  return value === null || value === undefined;
}

/** True for a number the server could convert to a 32-bit int without loss. */
function isInt32Representable(value: number): boolean {
  return Number.isInteger(value) && value >= INT32_MIN && value <= INT32_MAX;
}

/** A server-side document (not an array, date, ObjectId, ...). */
export function isPlainDocument(value: unknown): value is Record<string, unknown> {
  return getBSONTypeName(value) === 'object';
}

/**
 * Format a double the way the server prints one in error messages (C++
 * stream default: `%g` with 6 significant digits).
 */
function formatDouble(x: number): string {
  if (Number.isNaN(x)) return 'nan';
  if (!Number.isFinite(x)) return x > 0 ? 'inf' : '-inf';
  if (x === 0) return Object.is(x, -0) ? '-0' : '0';
  const stripZeros = (str: string) => (str.includes('.') ? str.replace(/\.?0+$/, '') : str);
  const [mantissa, expStr] = x.toExponential(5).split('e');
  const exp = Number(expStr);
  if (exp < -4 || exp >= 6) {
    const sign = exp < 0 ? '-' : '+';
    return `${stripZeros(mantissa)}e${sign}${String(Math.abs(exp)).padStart(2, '0')}`;
  }
  return stripZeros(x.toFixed(5 - exp));
}

/**
 * Render a value the way the server prints one inside error messages
 * (mongo::Value's stream output): strings quoted, documents as `{a: 1}`,
 * arrays as `[1, 2]`, missing as `MISSING`. Integers outside the int32 range
 * are sent by the driver as doubles, so they print as doubles.
 */
export function formatValueForError(value: unknown): string {
  if (value === undefined) return 'MISSING';
  if (value === null) return 'null';
  if (typeof value === 'string') return `"${value}"`;
  if (typeof value === 'boolean') return String(value);
  if (typeof value === 'number') {
    return isInt32Representable(value) ? String(value) : formatDouble(value);
  }
  if (typeof value === 'bigint') return String(value);
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return `[${value.map(formatValueForError).join(', ')}]`;
  if (typeof value === 'object') {
    if (isObjectIdLike(value)) return value.toHexString();
    const fields = Object.entries(value as Record<string, unknown>).map(
      ([k, v]) => `${k}: ${formatValueForError(v)}`
    );
    return `{${fields.join(', ')}}`;
  }
  return String(value);
}

/** `{$size: x}`. */
export const parseSize = (args: unknown): UnaryParsed => parseUnary('$size', args);

export function evalSize(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number {
  const value = evaluate(parseSize(args).value.expr, doc, vars);

  if (!Array.isArray(value)) {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(
      `The argument to $size must be an array, but was of type: ${typeName}`,
      17124
    );
  }

  return value.length;
}

/** `{$arrayElemAt: [array, index]}`. */
export const parseArrayElemAt = (args: unknown): BinaryParsed => parseBinary('$arrayElemAt', args);

export function evalArrayElemAt(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const parsed = parseArrayElemAt(args);
  const arr = evaluate(parsed.left.expr, doc, vars);
  const idx = evaluate(parsed.right.expr, doc, vars);

  if (isNullish(arr) || isNullish(idx)) {
    return null;
  }

  if (!Array.isArray(arr)) {
    throw new MongoServerError(
      `$arrayElemAt's first argument must be an array, but is ${getBSONTypeName(arr)}`,
      28689
    );
  }
  if (typeof idx !== 'number') {
    throw new MongoServerError(
      `$arrayElemAt's second argument must be a numeric value, but is ${getBSONTypeName(idx)}`,
      28690
    );
  }
  if (!isInt32Representable(idx)) {
    throw new MongoServerError(
      `$arrayElemAt's second argument must be representable as a 32-bit integer: ${formatValueForError(idx)}`,
      28691
    );
  }

  let actualIdx = idx;
  if (idx < 0) {
    actualIdx = arr.length + idx;
  }

  if (actualIdx < 0 || actualIdx >= arr.length) {
    return undefined;
  }

  return arr[actualIdx];
}

export interface SliceParsed {
  array: Operand;
  /** The count (two arguments) or the position (three). */
  second: Operand;
  /** The count, when a position was given. */
  third?: Operand;
}

/** `{$slice: [array, n]}` or `{$slice: [array, position, n]}` (28667 otherwise). */
export function parseSlice(args: unknown): SliceParsed {
  const [array, second, third] = boundedOperands('$slice', args, 2, 3);
  return third === undefined ? { array, second } : { array, second, third };
}

export function evalSlice(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const parsed = parseSlice(args);
  const arr = evaluate(parsed.array.expr, doc, vars);
  const second = evaluate(parsed.second.expr, doc, vars);

  if (isNullish(arr) || isNullish(second)) {
    return null;
  }

  if (!Array.isArray(arr)) {
    throw new MongoServerError(
      `First argument to $slice must be an array, but is of type: ${getBSONTypeName(arr)}`,
      28724
    );
  }
  if (typeof second !== 'number') {
    throw new MongoServerError(
      `Second argument to $slice must be a numeric value, but is of type: ${getBSONTypeName(second)}`,
      28725
    );
  }
  if (!isInt32Representable(second)) {
    throw new MongoServerError(
      `Second argument to $slice can't be represented as a 32-bit integer: ${formatValueForError(second)}`,
      28726
    );
  }

  if (parsed.third === undefined) {
    const n = second;
    if (n >= 0) {
      return arr.slice(0, n);
    } else {
      return arr.slice(n);
    }
  } else {
    const position = second;
    const third = evaluate(parsed.third.expr, doc, vars);
    if (isNullish(third)) {
      return null;
    }
    if (typeof third !== 'number') {
      throw new MongoServerError(
        `Third argument to $slice must be numeric, but is of type: ${getBSONTypeName(third)}`,
        28727
      );
    }
    if (!isInt32Representable(third)) {
      throw new MongoServerError(
        `Third argument to $slice can't be represented as a 32-bit integer: ${formatValueForError(third)}`,
        28728
      );
    }
    if (third <= 0) {
      throw new MongoServerError(
        `Third argument to $slice must be positive: ${formatValueForError(third)}`,
        28729
      );
    }
    const n = third;

    let startIdx = position;
    if (position < 0) {
      startIdx = Math.max(0, arr.length + position);
    }

    return arr.slice(startIdx, startIdx + n);
  }
}

/** `{$concatArrays: [a, b, ...]}`: any number of arguments. */
export const parseConcatArrays = (args: unknown): VariadicParsed => parseVariadic(args);

export function evalConcatArrays(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const arrays = parseConcatArrays(args).values.map((a) => evaluate(a.expr, doc, vars));

  for (const arr of arrays) {
    if (arr === null || arr === undefined) {
      return null;
    }
    if (!Array.isArray(arr)) {
      const typeName = getBSONTypeName(arr);
      throw new MongoServerError(`$concatArrays only supports arrays, not ${typeName}`, 28664);
    }
  }

  return (arrays as unknown[][]).flat();
}

/**
 * The name `$map` and `$filter` bind, from their `as` parameter: `this` when absent. The
 * server reads anything but a string as an empty name.
 */
function parseAs(args: Record<string, unknown>): string {
  if (!('as' in args)) return 'this';
  const name = typeof args.as === 'string' ? args.as : '';
  checkVariableName(name, 'write');
  return name;
}

function isObjectArgument(args: unknown): args is Record<string, unknown> {
  return typeof args === 'object' && args !== null && !Array.isArray(args);
}

export interface FilterParsed {
  input: Operand;
  /** Binds `as` (`this` by default). */
  cond: Operand;
  /** Accepted, as the server does, and not yet acted on (see `evalFilter`). */
  limit?: Operand;
}

/** `{$filter: {input, as, cond, limit}}`. */
export function parseFilter(args: unknown): FilterParsed {
  if (!isObjectArgument(args)) {
    throw expressionParseError('$filter only supports an object as its argument', 28646);
  }
  for (const key of Object.keys(args)) {
    if (key !== 'input' && key !== 'as' && key !== 'cond' && key !== 'limit') {
      throw expressionParseError(`Unrecognized parameter to $filter: ${key}`, 28647);
    }
  }
  if (!('input' in args)) throw expressionParseError("Missing 'input' parameter to $filter", 28648);
  if (!('cond' in args)) throw expressionParseError("Missing 'cond' parameter to $filter", 28650);
  const name = parseAs(args);
  const parsed: FilterParsed = {
    input: operand(args.input),
    cond: operand(args.cond, [name]),
  };
  if ('limit' in args) parsed.limit = operand(args.limit);
  return parsed;
}

export function evalFilter(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const parsed = parseFilter(args);
  const input = evaluate(parsed.input.expr, doc, vars);

  if (input === null || input === undefined) {
    return null;
  }

  if (!Array.isArray(input)) {
    const typeName = getBSONTypeName(input);
    throw new MongoServerError(`input to $filter must be an array not ${typeName}`, 28651);
  }

  const result: unknown[] = [];
  for (const item of input) {
    if (evaluate(parsed.cond.expr, doc, bound(vars, parsed.cond, [item]))) {
      result.push(item);
    }
  }

  return result;
}

export interface MapParsed {
  input: Operand;
  /** Binds `as` (`this` by default). */
  in: Operand;
}

/** `{$map: {input, as, in}}`. */
export function parseMap(args: unknown): MapParsed {
  if (!isObjectArgument(args)) {
    throw expressionParseError('$map only supports an object as its argument', 16878);
  }
  for (const key of Object.keys(args)) {
    if (key !== 'input' && key !== 'as' && key !== 'in') {
      throw expressionParseError(`Unrecognized parameter to $map: ${key}`, 16879);
    }
  }
  if (!('input' in args)) throw expressionParseError("Missing 'input' parameter to $map", 16880);
  if (!('in' in args)) throw expressionParseError("Missing 'in' parameter to $map", 16882);
  return { input: operand(args.input), in: operand(args.in, [parseAs(args)]) };
}

export function evalMap(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const parsed = parseMap(args);
  const input = evaluate(parsed.input.expr, doc, vars);

  if (input === null || input === undefined) {
    return null;
  }

  if (!Array.isArray(input)) {
    const typeName = getBSONTypeName(input);
    throw new MongoServerError(`input to $map must be an array not ${typeName}`, 16883);
  }

  const result: unknown[] = [];
  for (const item of input) {
    result.push(evaluate(parsed.in.expr, doc, bound(vars, parsed.in, [item])));
  }

  return result;
}

export interface ReduceParsed {
  input: Operand;
  initialValue: Operand;
  /** Binds `value` (the accumulator) and `this` (the element). */
  in: Operand;
}

/** `{$reduce: {input, initialValue, in}}`; operands in the order written. */
export function parseReduce(args: unknown): ReduceParsed {
  if (!isObjectArgument(args)) {
    throw expressionParseError(
      `$reduce requires an object as an argument, found: ${getBSONTypeName(args)}`,
      40075
    );
  }
  const parsed: Partial<ReduceParsed> = {};
  for (const [key, value] of Object.entries(args)) {
    if (key === 'input') parsed.input = operand(value);
    else if (key === 'initialValue') parsed.initialValue = operand(value);
    else if (key === 'in') parsed.in = operand(value, ['value', 'this']);
    else throw expressionParseError(`$reduce found an unknown argument: ${key}`, 40076);
  }
  if (!parsed.input) throw expressionParseError("$reduce requires 'input' to be specified", 40077);
  if (!parsed.initialValue) {
    throw expressionParseError("$reduce requires 'initialValue' to be specified", 40078);
  }
  if (!parsed.in) throw expressionParseError("$reduce requires 'in' to be specified", 40079);
  return parsed as ReduceParsed;
}

export function evalReduce(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const parsed = parseReduce(args);
  const input = evaluate(parsed.input.expr, doc, vars);
  const initialValue = evaluate(parsed.initialValue.expr, doc, vars);

  if (input === null || input === undefined) {
    return null;
  }

  if (!Array.isArray(input)) {
    throw new MongoServerError(
      `$reduce requires that 'input' be an array, found: ${formatValueForError(input)}`,
      40080
    );
  }

  if (input.length === 0) {
    return initialValue;
  }

  let value = initialValue;
  for (const item of input) {
    value = evaluate(parsed.in.expr, doc, bound(vars, parsed.in, [value, item]));
  }

  return value;
}

/** `{$in: [element, array]}`. */
export const parseIn = (args: unknown): BinaryParsed => parseBinary('$in', args);

export function evalIn(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const parsed = parseIn(args);
  const element = evaluate(parsed.left.expr, doc, vars);
  const arr = evaluate(parsed.right.expr, doc, vars);

  if (!Array.isArray(arr)) {
    const typeName = getBSONTypeName(arr);
    throw new MongoServerError(
      `$in requires an array as a second argument, found: ${typeName}`,
      40081
    );
  }

  for (const item of arr) {
    if (compareValues(element, item) === 0) {
      return true;
    }
  }

  return false;
}

/** `{$first: array}`. */
export const parseFirst = (args: unknown): UnaryParsed => parseUnary('$first', args);
/** `{$last: array}`. */
export const parseLast = (args: unknown): UnaryParsed => parseUnary('$last', args);

/**
 * $first - Returns the first element of an array.
 */
export function evalFirst(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const arr = evaluate(parseFirst(args).value.expr, doc, vars);

  if (arr === null || arr === undefined) {
    return null;
  }

  if (!Array.isArray(arr)) {
    const typeName = getBSONTypeName(arr);
    throw new MongoServerError(`$first's argument must be an array, but is ${typeName}`, 28689);
  }

  if (arr.length === 0) {
    return undefined;
  }

  return arr[0];
}

/**
 * $last - Returns the last element of an array.
 */
export function evalLast(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const arr = evaluate(parseLast(args).value.expr, doc, vars);

  if (arr === null || arr === undefined) {
    return null;
  }

  if (!Array.isArray(arr)) {
    const typeName = getBSONTypeName(arr);
    throw new MongoServerError(`$last's argument must be an array, but is ${typeName}`, 28689);
  }

  if (arr.length === 0) {
    return undefined;
  }

  return arr[arr.length - 1];
}

/**
 * $indexOfArray - Returns the index of first occurrence of a value in an array.
 */
export interface IndexOfArrayParsed {
  array: Operand;
  search: Operand;
  start?: Operand;
  end?: Operand;
}

/** `{$indexOfArray: [array, search, start?, end?]}`: two to four arguments (28667). */
export function parseIndexOfArray(args: unknown): IndexOfArrayParsed {
  const [array, search, start, end] = boundedOperands('$indexOfArray', args, 2, 4);
  return { array, search, start, end };
}

export function evalIndexOfArray(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const parsed = parseIndexOfArray(args);
  const arr = evaluate(parsed.array.expr, doc, vars);
  const search = evaluate(parsed.search.expr, doc, vars);

  if (arr === null || arr === undefined) {
    return null;
  }

  if (!Array.isArray(arr)) {
    const typeName = getBSONTypeName(arr);
    throw new MongoServerError(
      `$indexOfArray requires an array as a first argument, found: ${typeName}`,
      40090
    );
  }

  const indexArg = (index: Operand, which: 'starting' | 'ending'): number => {
    const value = evaluate(index.expr, doc, vars);
    if (typeof value !== 'number' || !isInt32Representable(value)) {
      throw new MongoServerError(
        `$indexOfArrayrequires an integral ${which} index, found a value of type: ${getBSONTypeName(value)}, with value: ${formatValueForError(value)}`,
        9711600
      );
    }
    if (value < 0) {
      throw new MongoServerError(
        `$indexOfArray requires a nonnegative ${which} index, found: ${value}`,
        9711601
      );
    }
    return value;
  };

  let start = 0;
  let end = arr.length;

  if (parsed.start !== undefined) {
    start = indexArg(parsed.start, 'starting');
  }

  if (parsed.end !== undefined) {
    end = indexArg(parsed.end, 'ending');
  }

  for (let i = start; i < Math.min(end, arr.length); i++) {
    if (compareValues(arr[i], search) === 0) {
      return i;
    }
  }

  return -1;
}

/**
 * $isArray - Determines if the operand is an array.
 */
export const parseIsArray = (args: unknown): UnaryParsed => parseUnary('$isArray', args);

export function evalIsArray(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  return Array.isArray(evaluate(parseIsArray(args).value.expr, doc, vars));
}

/**
 * $range - Returns an array of integers in a sequence.
 */
export interface RangeParsed {
  start: Operand;
  end: Operand;
  step?: Operand;
}

/** `{$range: [start, end, step?]}`: two or three arguments (28667). */
export function parseRange(args: unknown): RangeParsed {
  const [start, end, step] = boundedOperands('$range', args, 2, 3);
  return { start, end, step };
}

export function evalRange(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number[] {
  const parsed = parseRange(args);
  const startVal = evaluate(parsed.start.expr, doc, vars);
  const endVal = evaluate(parsed.end.expr, doc, vars);

  if (typeof startVal !== 'number') {
    throw new MongoServerError(
      `$range requires a numeric starting value, found value of type: ${getBSONTypeName(startVal)}`,
      34443
    );
  }
  if (!isInt32Representable(startVal)) {
    throw new MongoServerError(
      `$range requires a starting value that can be represented as a 32-bit integer, found value: ${formatValueForError(startVal)}`,
      34444
    );
  }
  if (typeof endVal !== 'number') {
    throw new MongoServerError(
      `$range requires a numeric ending value, found value of type: ${getBSONTypeName(endVal)}`,
      34445
    );
  }
  if (!isInt32Representable(endVal)) {
    throw new MongoServerError(
      `$range requires an ending value that can be represented as a 32-bit integer, found value: ${formatValueForError(endVal)}`,
      34446
    );
  }

  let step = 1;
  if (parsed.step !== undefined) {
    const stepVal = evaluate(parsed.step.expr, doc, vars);
    if (typeof stepVal !== 'number') {
      throw new MongoServerError(
        `$range requires a numeric step value, found value of type:${getBSONTypeName(stepVal)}`,
        34447
      );
    }
    if (!isInt32Representable(stepVal)) {
      throw new MongoServerError(
        `$range requires a step value that can be represented as a 32-bit integer, found value: ${formatValueForError(stepVal)}`,
        34448
      );
    }
    if (stepVal === 0) {
      throw new MongoServerError('$range requires a non-zero step value', 34449);
    }
    step = stepVal;
  }
  const start = startVal;
  const end = endVal;

  const result: number[] = [];

  if (step > 0) {
    for (let i = start; i < end; i += step) {
      result.push(i);
    }
  } else {
    for (let i = start; i > end; i += step) {
      result.push(i);
    }
  }

  return result;
}

/**
 * $reverseArray - Returns an array with the elements in reverse order.
 */
export const parseReverseArray = (args: unknown): UnaryParsed => parseUnary('$reverseArray', args);

export function evalReverseArray(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const arr = evaluate(parseReverseArray(args).value.expr, doc, vars);

  if (arr === null || arr === undefined) {
    return null;
  }

  if (!Array.isArray(arr)) {
    const typeName = getBSONTypeName(arr);
    throw new MongoServerError(
      `The argument to $reverseArray must be an array, but was of type: ${typeName}`,
      34435
    );
  }

  return [...arr].reverse();
}

/**
 * $arrayToObject - Converts an array of key-value pairs to an object.
 */
export const parseArrayToObject = (args: unknown): UnaryParsed =>
  parseUnary('$arrayToObject', args);

export function evalArrayToObject(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Record<string, unknown> | null {
  const arr = evaluate(parseArrayToObject(args).value.expr, doc, vars);

  if (arr === null || arr === undefined) {
    return null;
  }

  if (!Array.isArray(arr)) {
    const typeName = getBSONTypeName(arr);
    throw new MongoServerError(`$arrayToObject requires an array input, found: ${typeName}`, 40386);
  }

  const result: Record<string, unknown> = {};
  if (arr.length === 0) {
    return result;
  }

  const firstType = getBSONTypeName(arr[0]);
  if (firstType !== 'array' && firstType !== 'object') {
    throw new MongoServerError(
      `Unrecognised input type format for $arrayToObject: ${firstType}`,
      40398
    );
  }

  for (const item of arr) {
    const itemType = getBSONTypeName(item);
    if (itemType !== firstType) {
      throw new MongoServerError(
        '$arrayToObject requires a consistent input format. Elements must' +
          'all be arrays or all be objects. ' +
          `${firstType === 'array' ? 'Array' : 'Object'} was detected, now found: ${itemType}`,
        firstType === 'array' ? 40396 : 40391
      );
    }
    if (Array.isArray(item)) {
      // Format: [[k1, v1], [k2, v2]]
      if (item.length !== 2) {
        throw new MongoServerError(
          `$arrayToObject requires an array of size 2 arrays,found array of size: ${item.length}`,
          40397
        );
      }
      const [k, v] = item;
      if (typeof k !== 'string') {
        throw new MongoServerError(
          '$arrayToObject requires an array of key-value pairs, where the key must be of ' +
            `type string. Found key type: ${getBSONTypeName(k)}`,
          40395
        );
      }
      if (k.includes('\0')) {
        throw new MongoServerError('Key field cannot contain an embedded null byte', 4940400);
      }
      setOwn(result, k, v);
    } else {
      // Format: [{k: "key1", v: "value1"}, {k: "key2", v: "value2"}]
      const obj = item as Record<string, unknown>;
      const nKeys = Object.keys(obj).length;
      if (nKeys !== 2) {
        throw new MongoServerError(
          `$arrayToObject requires an object keys of 'k' and 'v'. Found incorrect number of keys:${nKeys}`,
          40392
        );
      }
      if (!('k' in obj) || !('v' in obj)) {
        throw new MongoServerError(
          "$arrayToObject requires an object with keys 'k' and 'v'. Missing either or both " +
            `keys from: ${formatValueForError(obj)}`,
          40393
        );
      }
      if (typeof obj.k !== 'string') {
        throw new MongoServerError(
          "$arrayToObject requires an object with keys 'k' and 'v', where the value of 'k' " +
            `must be of type string. Found type: ${getBSONTypeName(obj.k)}`,
          40394
        );
      }
      if (obj.k.includes('\0')) {
        throw new MongoServerError('Key field cannot contain an embedded null byte', 4940401);
      }
      setOwn(result, obj.k, obj.v);
    }
  }

  return result;
}

/**
 * $objectToArray - Converts an object to an array of key-value pairs.
 */
export const parseObjectToArray = (args: unknown): UnaryParsed =>
  parseUnary('$objectToArray', args);

export function evalObjectToArray(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Array<{ k: string; v: unknown }> | null {
  const obj = evaluate(parseObjectToArray(args).value.expr, doc, vars);

  if (obj === null || obj === undefined) {
    return null;
  }

  if (!isPlainDocument(obj)) {
    throw new MongoServerError(
      `$objectToArray requires a document input, found: ${getBSONTypeName(obj)}`,
      40390
    );
  }

  return Object.entries(obj as Record<string, unknown>).map(([k, v]) => ({ k, v }));
}

export interface ZipParsed {
  inputs: Operand[];
  useLongestLength: boolean;
  /** Present only with `useLongestLength: true`; one per input. */
  defaults?: Operand[];
}

/**
 * `{$zip: {inputs, useLongestLength?, defaults?}}`. The server reads the named parameters in
 * the order written, so the first wrong one is the error (34461-34464), then the missing or
 * inconsistent ones (34465-34467). `useLongestLength` reports its type as `object` whatever
 * it was given (probed: a string, a number and null all read `found object`).
 */
export function parseZip(args: unknown): ZipParsed {
  if (!isObjectArgument(args)) {
    throw expressionParseError(
      `$zip only supports an object as an argument, found ${getBSONTypeName(args)}`,
      34460
    );
  }
  const parsed: Partial<ZipParsed> = {};
  let useLongestLength = false;
  for (const [key, value] of Object.entries(args)) {
    if (key === 'inputs') {
      if (!Array.isArray(value)) {
        throw expressionParseError(
          `inputs must be an array of expressions, found ${getBSONTypeName(value)}`,
          34461
        );
      }
      parsed.inputs = value.map((input) => operand(input));
    } else if (key === 'defaults') {
      if (!Array.isArray(value)) {
        throw expressionParseError(
          `defaults must be an array of expressions, found ${getBSONTypeName(value)}`,
          34462
        );
      }
      parsed.defaults = value.map((fallback) => operand(fallback));
    } else if (key === 'useLongestLength') {
      if (typeof value !== 'boolean') {
        throw expressionParseError('useLongestLength must be a bool, found object', 34463);
      }
      useLongestLength = value;
    } else {
      throw expressionParseError(`$zip found an unknown argument: ${key}`, 34464);
    }
  }
  if (parsed.inputs === undefined || parsed.inputs.length === 0) {
    throw expressionParseError('$zip requires at least one input array', 34465);
  }
  if (parsed.defaults !== undefined) {
    if (!useLongestLength) {
      throw expressionParseError('cannot specify defaults unless useLongestLength is true', 34466);
    }
    if (parsed.defaults.length !== parsed.inputs.length) {
      throw expressionParseError('defaults and inputs must have the same length', 34467);
    }
  }
  return { ...parsed, inputs: parsed.inputs, useLongestLength };
}

/**
 * $zip - Merge two arrays element-wise.
 */
export function evalZip(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[][] | null {
  const spec = parseZip(args);
  const inputs = spec.inputs.map((input) => evaluate(input.expr, doc, vars));

  // Check for null/undefined
  for (const arr of inputs) {
    if (arr === null || arr === undefined) {
      return null;
    }
    if (!Array.isArray(arr)) {
      throw new MongoServerError(
        `$zip found a non-array expression in input: ${formatValueForError(arr)}`,
        34468
      );
    }
  }

  const arrays = inputs as unknown[][];
  const defaults = spec.defaults?.map((d) => evaluate(d.expr, doc, vars));

  const lengths = arrays.map((arr) => arr.length);
  const outputLength = spec.useLongestLength ? Math.max(...lengths) : Math.min(...lengths);

  const result: unknown[][] = [];
  for (let i = 0; i < outputLength; i++) {
    const row: unknown[] = [];
    for (let j = 0; j < arrays.length; j++) {
      if (i < arrays[j].length) {
        row.push(arrays[j][i]);
      } else if (defaults && j < defaults.length) {
        row.push(defaults[j]);
      } else {
        row.push(null);
      }
    }
    result.push(row);
  }

  return result;
}

/** A sort direction as a number, whatever BSON type carried it; `undefined` for a non-number. */
function numericValue(value: unknown): number | undefined {
  if (typeof value === 'number') return value;
  if (typeof value === 'bigint') return Number(value);
  if (isInt32Like(value) || isDoubleLike(value)) return value.valueOf();
  if (isLongLike(value)) return value.toNumber();
  if (isDecimal128Like(value)) return Number(value.toString());
  return undefined;
}

const SORT_BY_INVALID =
  'The $sort is invalid: use 1/-1 to sort the whole element, or {field:1/-1} to sort embedded fields';

/** `{$sortArray}`'s `sortBy`: a direction for the whole element, or fields with directions. */
export type SortArraySpec = 1 | -1 | { field: string; direction: 1 | -1 }[];

/** The `sortBy` of `$sortArray`, with the server's checks; the pattern errors are `BadValue`. */
function parseSortBy(sortBy: unknown): SortArraySpec {
  const direction = numericValue(sortBy);
  if (direction !== undefined) {
    if (direction !== 1 && direction !== -1) {
      throw expressionParseError('The $sort element value must be either 1 or -1', 2942506);
    }
    return direction;
  }
  if (!isPlainDocument(sortBy)) throw expressionParseError(SORT_BY_INVALID, 2942507);
  const entries = Object.entries(sortBy);
  if (entries.length === 0) {
    throw expressionParseError(
      'BadValue: The sort pattern is empty when it should be a set of fields.',
      2942505
    );
  }
  return entries.map(([field, value]) => {
    const dir = numericValue(value);
    if (dir !== 1 && dir !== -1) {
      throw expressionParseError(
        'BadValue: The sort element value must be either 1 or -1',
        2942505
      );
    }
    if (field === '') {
      throw expressionParseError('BadValue: The sort field cannot be empty', 2942505);
    }
    if (field.split('.').some((part) => part === '')) {
      throw expressionParseError(
        `BadValue: The sort field is a dotted field but has an empty part: ${field}`,
        2942505
      );
    }
    return { field, direction: dir };
  });
}

export interface SortArrayParsed {
  input: Operand;
  sortBy: SortArraySpec;
}

/**
 * `{$sortArray: {input, sortBy}}`. `sortBy` is data, not an expression, and is checked where
 * it is written (probed: `{sortBy: 0}` without `input` is 2942506, not 2942502); then a
 * missing `input` (2942502), then a missing `sortBy` (2942503).
 */
export function parseSortArray(args: unknown): SortArrayParsed {
  if (!isObjectArgument(args)) {
    throw expressionParseError(
      `$sortArray requires an object as an argument, found: ${getBSONTypeName(args)}`,
      2942500
    );
  }
  let input: Operand | undefined;
  let sortBy: SortArraySpec | undefined;
  for (const [key, value] of Object.entries(args)) {
    if (key === 'input') input = operand(value);
    else if (key === 'sortBy') sortBy = parseSortBy(value);
    else throw expressionParseError(`$sortArray found an unknown argument: ${key}`, 2942501);
  }
  if (input === undefined) {
    throw expressionParseError("$sortArray requires 'input' to be specified", 2942502);
  }
  if (sortBy === undefined) {
    throw expressionParseError("$sortArray requires 'sortBy' to be specified", 2942503);
  }
  return { input, sortBy };
}

/**
 * $sortArray - Sort an array by specified criteria.
 */
export function evalSortArray(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const spec = parseSortArray(args);
  const input = evaluate(spec.input.expr, doc, vars);

  if (input === null || input === undefined) {
    return null;
  }

  if (!Array.isArray(input)) {
    const typeName = getBSONTypeName(input);
    throw new MongoServerError(
      `The input argument to $sortArray must be an array, but was of type: ${typeName}`,
      2942504
    );
  }

  const sorted = [...input];
  const sortBy = spec.sortBy;

  if (typeof sortBy === 'number') {
    // Sort primitives
    sorted.sort((a, b) => {
      const cmp = compareValues(a, b);
      return sortBy === 1 ? cmp : -cmp;
    });
  } else {
    // Sort by fields
    sorted.sort((a, b) => {
      for (const { field, direction } of sortBy) {
        const aObj = a as Record<string, unknown>;
        const bObj = b as Record<string, unknown>;
        // Own fields only, as everywhere a caller's field name is read (MAN-60).
        const aVal = field.split('.').reduce((obj: unknown, key) => getOwn(obj, key), aObj);
        const bVal = field.split('.').reduce((obj: unknown, key) => getOwn(obj, key), bObj);
        const cmp = compareValues(aVal, bVal);
        if (cmp !== 0) {
          return direction === 1 ? cmp : -cmp;
        }
      }
      return 0;
    });
  }

  return sorted;
}

/**
 * Helper function to check if two values are equal for set operations.
 * Uses compareValues for deep equality.
 */
function setContains(set: unknown[], value: unknown): boolean {
  for (const item of set) {
    if (compareValues(item, value) === 0) {
      return true;
    }
  }
  return false;
}

/**
 * $setUnion - Returns the union of all input arrays (unique values).
 */
export const parseSetUnion = (args: unknown): VariadicParsed => parseVariadic(args);

export function evalSetUnion(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const arrays = parseSetUnion(args).values.map((a) => evaluate(a.expr, doc, vars));

  // Check for null/undefined
  for (const arr of arrays) {
    if (arr === null || arr === undefined) {
      return null;
    }
    if (!Array.isArray(arr)) {
      const typeName = getBSONTypeName(arr);
      throw new MongoServerError(
        `All operands of $setUnion must be arrays. One argument is of type: ${typeName}`,
        17043
      );
    }
  }

  const result: unknown[] = [];
  for (const arr of arrays as unknown[][]) {
    for (const item of arr) {
      if (!setContains(result, item)) {
        result.push(item);
      }
    }
  }

  return result;
}

/**
 * $setIntersection - Returns elements common to all input arrays.
 */
export const parseSetIntersection = (args: unknown): VariadicParsed => parseVariadic(args);

export function evalSetIntersection(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const arrays = parseSetIntersection(args).values.map((a) => evaluate(a.expr, doc, vars));

  // Check for null/undefined
  for (const arr of arrays) {
    if (arr === null || arr === undefined) {
      return null;
    }
    if (!Array.isArray(arr)) {
      const typeName = getBSONTypeName(arr);
      throw new MongoServerError(
        `All operands of $setIntersection must be arrays. One argument is of type: ${typeName}`,
        17047
      );
    }
  }

  if (arrays.length === 0) {
    return [];
  }

  // Start with unique elements from first array
  const firstArray = arrays[0] as unknown[];
  const uniqueFirst: unknown[] = [];
  for (const item of firstArray) {
    if (!setContains(uniqueFirst, item)) {
      uniqueFirst.push(item);
    }
  }

  // Filter to only elements that exist in ALL arrays
  const result = uniqueFirst.filter((item) => {
    for (let i = 1; i < arrays.length; i++) {
      if (!setContains(arrays[i] as unknown[], item)) {
        return false;
      }
    }
    return true;
  });

  return result;
}

/**
 * $setDifference - Returns elements in first array but not in second.
 */
export const parseSetDifference = (args: unknown): BinaryParsed =>
  parseBinary('$setDifference', args);

export function evalSetDifference(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] | null {
  const parsed = parseSetDifference(args);
  const first = evaluate(parsed.left.expr, doc, vars);
  const second = evaluate(parsed.right.expr, doc, vars);

  if (first === null || first === undefined || second === null || second === undefined) {
    return null;
  }

  if (!Array.isArray(first)) {
    throw new MongoServerError(
      `both operands of $setDifference must be arrays. First argument is of type: ${getBSONTypeName(first)}`,
      17048
    );
  }
  if (!Array.isArray(second)) {
    throw new MongoServerError(
      `both operands of $setDifference must be arrays. Second argument is of type: ${getBSONTypeName(second)}`,
      17049
    );
  }

  // Get unique elements from first that are not in second
  const result: unknown[] = [];
  for (const item of first) {
    if (!setContains(second, item) && !setContains(result, item)) {
      result.push(item);
    }
  }

  return result;
}

/**
 * $setEquals - Returns true if all input arrays have the same distinct elements.
 */
/** `{$setEquals: [a, b, ...]}`: two or more arguments (17045). */
export function parseSetEquals(args: unknown): VariadicParsed {
  const list = argumentList(args);
  if (list.length < 2) {
    throw expressionParseError(
      `$setEquals needs at least two arguments had: ${list.length}`,
      17045
    );
  }
  return parseVariadic(list);
}

export function evalSetEquals(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const arrays = parseSetEquals(args).values.map((a) => evaluate(a.expr, doc, vars));

  // null/missing operands are errors too (unlike most set operators)
  for (let i = 0; i < arrays.length; i++) {
    const arr = arrays[i];
    if (!Array.isArray(arr)) {
      throw new MongoServerError(
        `All operands of $setEquals must be arrays. ${i + 1}-th argument is of type: ${getBSONTypeName(arr)}`,
        17044
      );
    }
  }

  // Get unique elements from first array
  const firstSet: unknown[] = [];
  for (const item of arrays[0] as unknown[]) {
    if (!setContains(firstSet, item)) {
      firstSet.push(item);
    }
  }

  // Compare each array's unique elements with the first
  for (let i = 1; i < arrays.length; i++) {
    const currentSet: unknown[] = [];
    for (const item of arrays[i] as unknown[]) {
      if (!setContains(currentSet, item)) {
        currentSet.push(item);
      }
    }

    // Check same size
    if (firstSet.length !== currentSet.length) {
      return false;
    }

    // Check all elements in firstSet exist in currentSet
    for (const item of firstSet) {
      if (!setContains(currentSet, item)) {
        return false;
      }
    }
  }

  return true;
}

/**
 * $setIsSubset - Returns true if first array is a subset of second.
 */
export const parseSetIsSubset = (args: unknown): BinaryParsed => parseBinary('$setIsSubset', args);

export function evalSetIsSubset(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const parsed = parseSetIsSubset(args);
  const first = evaluate(parsed.left.expr, doc, vars);
  const second = evaluate(parsed.right.expr, doc, vars);

  // MongoDB throws errors for null/non-array inputs
  if (!Array.isArray(first)) {
    throw new MongoServerError(
      `both operands of $setIsSubset must be arrays. First argument is of type: ${getBSONTypeName(first)}`,
      17046
    );
  }
  if (!Array.isArray(second)) {
    throw new MongoServerError(
      `both operands of $setIsSubset must be arrays. Second argument is of type: ${getBSONTypeName(second)}`,
      17042
    );
  }

  // Check if every element in first exists in second
  for (const item of first) {
    if (!setContains(second, item)) {
      return false;
    }
  }

  return true;
}

/**
 * $allElementsTrue - Returns true if all elements in the array are truthy.
 */
export const parseAllElementsTrue = (args: unknown): UnaryParsed =>
  parseUnary('$allElementsTrue', args);

export function evalAllElementsTrue(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const arr = evaluate(parseAllElementsTrue(args).value.expr, doc, vars);

  if (!Array.isArray(arr)) {
    throw new MongoServerError(
      `$allElementsTrue's argument must be an array, but is ${getBSONTypeName(arr)}`,
      17040
    );
  }

  // Empty array returns true (vacuous truth)
  if (arr.length === 0) {
    return true;
  }

  for (const item of arr) {
    // Falsy values in MongoDB: false, 0, null, undefined
    if (item === false || item === 0 || item === null || item === undefined) {
      return false;
    }
  }

  return true;
}

/**
 * $anyElementTrue - Returns true if any element in the array is truthy.
 */
export const parseAnyElementTrue = (args: unknown): UnaryParsed =>
  parseUnary('$anyElementTrue', args);

export function evalAnyElementTrue(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const arr = evaluate(parseAnyElementTrue(args).value.expr, doc, vars);

  if (!Array.isArray(arr)) {
    throw new MongoServerError(
      `$anyElementTrue's argument must be an array, but is ${getBSONTypeName(arr)}`,
      17041
    );
  }

  // Empty array returns false
  if (arr.length === 0) {
    return false;
  }

  for (const item of arr) {
    // Truthy if not: false, 0, null, undefined
    if (item !== false && item !== 0 && item !== null && item !== undefined) {
      return true;
    }
  }

  return false;
}

type NOperator = '$firstN' | '$lastN' | '$minN' | '$maxN';

export interface NSpecParsed {
  n: Operand;
  input: Operand;
}

/**
 * `{$firstN: {n, input}}` (and `$lastN`, `$minN`, `$maxN`): an object (5787801, or 5787900 for
 * `$minN`/`$maxN`), no other name (5787901), then `n` (5787906) and `input` (5787907).
 */
function parseNSpec(op: NOperator, args: unknown): NSpecParsed {
  if (!isPlainDocument(args)) {
    throw expressionParseError(
      `specification must be an object; found ${op}: ${formatBson(args)}`,
      op === '$firstN' || op === '$lastN' ? 5787801 : 5787900
    );
  }
  for (const key of Object.keys(args)) {
    if (key !== 'n' && key !== 'input') {
      throw expressionParseError(`Unknown argument for 'n' operator: ${key}`, 5787901);
    }
  }
  if (args.n === undefined) throw expressionParseError("Missing value for 'n'", 5787906);
  if (args.input === undefined) throw expressionParseError("Missing value for 'input'", 5787907);
  return { n: operand(args.n), input: operand(args.input) };
}
export const parseFirstN = (args: unknown): NSpecParsed => parseNSpec('$firstN', args);
export const parseLastN = (args: unknown): NSpecParsed => parseNSpec('$lastN', args);
export const parseMinN = (args: unknown): NSpecParsed => parseNSpec('$minN', args);
export const parseMaxN = (args: unknown): NSpecParsed => parseNSpec('$maxN', args);

/** Evaluate a parsed `{ n, input }` spec, with the server's checks on the values. */
function evalNSpec(
  parsed: NSpecParsed,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): { n: number; input: unknown[] } {
  const n = evaluate(parsed.n.expr, doc, vars);
  if (typeof n !== 'number') {
    throw new MongoServerError(
      `Value for 'n' must be of integral type, but found ${formatValueForError(n)}`,
      5787902
    );
  }
  if (!Number.isInteger(n)) {
    throw new MongoServerError(
      `Value for 'n' must be of integral type, but found ${formatValueForError(n)}`,
      5787903
    );
  }
  if (Math.abs(n) >= 2 ** 63) {
    throw new MongoServerError(
      `Can't coerce out of range value ${formatValueForError(n)} to long`,
      31109
    );
  }
  if (n <= 0) {
    throw new MongoServerError(`'n' must be greater than 0, found ${n}`, 5787908);
  }

  const input = evaluate(parsed.input.expr, doc, vars);
  if (!Array.isArray(input)) {
    throw new MongoServerError('Input must be an array', 5788200);
  }
  return { n, input };
}

/**
 * $firstN - Returns the first N elements from an array.
 *
 * Syntax:
 *   { $firstN: { n: <expression>, input: <expression> } }
 */
export function evalFirstN(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] {
  const { n, input } = evalNSpec(parseFirstN(args), doc, vars, evaluate);
  return input.slice(0, n);
}

/**
 * $lastN - Returns the last N elements from an array.
 *
 * Syntax:
 *   { $lastN: { n: <expression>, input: <expression> } }
 */
export function evalLastN(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] {
  const { n, input } = evalNSpec(parseLastN(args), doc, vars, evaluate);
  if (n >= input.length) {
    return [...input];
  }
  return input.slice(-n);
}

/**
 * $minN - Returns the N smallest values from an array.
 *
 * Syntax:
 *   { $minN: { n: <expression>, input: <expression> } }
 */
export function evalMinN(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] {
  const { n, input } = evalNSpec(parseMinN(args), doc, vars, evaluate);
  // Sort a copy and take first n
  const sorted = [...input].sort((a, b) => compareValues(a, b));
  return sorted.slice(0, n);
}

/**
 * $maxN - Returns the N largest values from an array.
 *
 * Syntax:
 *   { $maxN: { n: <expression>, input: <expression> } }
 */
export function evalMaxN(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown[] {
  const { n, input } = evalNSpec(parseMaxN(args), doc, vars, evaluate);
  // Sort a copy in descending order and take first n
  const sorted = [...input].sort((a, b) => compareValues(b, a));
  return sorted.slice(0, n);
}
