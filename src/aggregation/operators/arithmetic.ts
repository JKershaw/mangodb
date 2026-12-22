/**
 * Arithmetic expression operators. Each has a parse function (the contract is at the top of
 * `operators/index.ts`) that holds the argument checks the server makes when it parses the
 * command, and names the operands; the handler parses, then evaluates. What stays in the
 * handler needs a value: the type of an operand, a zero divisor or modulus, a non-positive
 * logarithm argument, the precision of `$round` and `$trunc`.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { isLeafValue } from '../../bson-types.ts';
import { expressionParseError } from '../stage-errors.ts';
import { argumentList, exactOperands, operand, type Operand } from '../operand.ts';

/**
 * Format a number the way the server prints a double in error messages.
 */
export function formatServerNumber(value: number): string {
  if (Number.isNaN(value)) return 'nan';
  if (value === Infinity) return 'inf';
  if (value === -Infinity) return '-inf';
  return String(value);
}

function isNullish(value: unknown): boolean {
  return value === null || value === undefined;
}

export interface UnaryParsed {
  value: Operand;
}
export interface BinaryParsed {
  left: Operand;
  right: Operand;
}
export interface VariadicParsed {
  values: Operand[];
}
export interface PrecisionParsed {
  value: Operand;
  /** Absent when the precision is not given: 0. */
  place?: Operand;
}

/** `{$op: x}` or `{$op: [x]}`: exactly one argument. */
export function parseUnary(op: string, args: unknown): UnaryParsed {
  return { value: exactOperands(op, args, 1)[0] };
}

/** `{$op: [a, b]}`: exactly two arguments, in the order the server parses them. */
export function parseBinary(op: string, args: unknown): BinaryParsed {
  const [left, right] = exactOperands(op, args, 2);
  return { left, right };
}

/** `{$op: [a, b, ...]}` or `{$op: a}`: any number of arguments; a bare argument is one. */
export function parseVariadic(args: unknown): VariadicParsed {
  return { values: argumentList(args).map((arg) => operand(arg)) };
}

/** `{$round: x}` or `{$round: [x, place]}`: one or two arguments (28667). */
export function parsePrecision(op: string, args: unknown): PrecisionParsed {
  const list = argumentList(args);
  if (list.length < 1 || list.length > 2) {
    throw expressionParseError(
      `Expression ${op} takes at least 1 arguments, and at most 2, but ${list.length} were passed in.`,
      28667
    );
  }
  return {
    value: operand(list[0]),
    place: list.length === 2 ? operand(list[1]) : undefined,
  };
}

export const parseAdd = parseVariadic;
export const parseMultiply = parseVariadic;
export const parseSubtract = (args: unknown): BinaryParsed => parseBinary('$subtract', args);
export const parseDivide = (args: unknown): BinaryParsed => parseBinary('$divide', args);
export const parseMod = (args: unknown): BinaryParsed => parseBinary('$mod', args);
export const parsePow = (args: unknown): BinaryParsed => parseBinary('$pow', args);
export const parseLog = (args: unknown): BinaryParsed => parseBinary('$log', args);
export const parseAbs = (args: unknown): UnaryParsed => parseUnary('$abs', args);
export const parseCeil = (args: unknown): UnaryParsed => parseUnary('$ceil', args);
export const parseFloor = (args: unknown): UnaryParsed => parseUnary('$floor', args);
export const parseExp = (args: unknown): UnaryParsed => parseUnary('$exp', args);
export const parseLn = (args: unknown): UnaryParsed => parseUnary('$ln', args);
export const parseLog10 = (args: unknown): UnaryParsed => parseUnary('$log10', args);
export const parseSqrt = (args: unknown): UnaryParsed => parseUnary('$sqrt', args);
export const parseRound = (args: unknown): PrecisionParsed => parsePrecision('$round', args);
export const parseTrunc = (args: unknown): PrecisionParsed => parsePrecision('$trunc', args);

/**
 * `{$rand: {}}` (or `[]`): an object or array with nothing in it. Anything that is not an
 * object is 10065; an object or array with a member is 3040501.
 */
export function parseRand(args: unknown): Record<string, never> {
  const isObject = typeof args === 'object' && args !== null && !isLeafValue(args);
  if (!isObject) {
    throw expressionParseError('invalid parameter: expected an object ($rand)', 10065);
  }
  if (Array.isArray(args) ? args.length > 0 : Object.keys(args).length > 0) {
    throw expressionParseError('$rand does not currently accept arguments', 3040501);
  }
  return {};
}

export function evalAdd(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | Date | null {
  const values = parseAdd(args).values.map((v) => evaluate(v.expr, doc, vars));

  // The server walks operands in order: a null returns null, a bad type
  // fails at the point it is reached.
  let sum = 0;
  let date: Date | null = null;
  for (const v of values) {
    if (isNullish(v)) {
      return null;
    }
    if (v instanceof Date) {
      if (date) {
        throw new MongoServerError('only one date allowed in an $add expression', 16612);
      }
      date = v;
    } else if (typeof v === 'number') {
      sum += v;
    } else {
      throw new MongoServerError(
        `$add only supports numeric or date types, not ${getBSONTypeName(v)}`,
        14
      );
    }
  }
  if (date) {
    return new Date(date.getTime() + Math.round(sum));
  }
  return sum;
}

export function evalSubtract(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | Date | null {
  const { left, right } = parseSubtract(args);
  const arg1 = evaluate(left.expr, doc, vars);
  const arg2 = evaluate(right.expr, doc, vars);

  if (isNullish(arg1) || isNullish(arg2)) {
    return null;
  }

  if (typeof arg1 === 'number' && typeof arg2 === 'number') {
    return arg1 - arg2;
  }
  if (arg1 instanceof Date) {
    if (arg2 instanceof Date) {
      return arg1.getTime() - arg2.getTime();
    }
    if (typeof arg2 === 'number') {
      return new Date(arg1.getTime() - Math.round(arg2));
    }
    throw new MongoServerError(`can't $subtract ${getBSONTypeName(arg2)} from Date`, 14);
  }

  throw new MongoServerError(
    `can't $subtract ${getBSONTypeName(arg2)} from ${getBSONTypeName(arg1)}`,
    14
  );
}

export function evalMultiply(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const values = parseMultiply(args).values.map((v) => evaluate(v.expr, doc, vars));

  let product = 1;
  for (const v of values) {
    if (isNullish(v)) {
      return null;
    }
    if (typeof v !== 'number') {
      throw new MongoServerError(
        `$multiply only supports numeric types, not ${getBSONTypeName(v)}`,
        14
      );
    }
    product *= v;
  }
  return product;
}

export function evalDivide(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const { left, right } = parseDivide(args);
  const dividend = evaluate(left.expr, doc, vars);
  const divisor = evaluate(right.expr, doc, vars);

  if (dividend === null || dividend === undefined || divisor === null || divisor === undefined) {
    return null;
  }

  if (typeof dividend !== 'number' || typeof divisor !== 'number') {
    throw new MongoServerError(
      `$divide only supports numeric types, not ${getBSONTypeName(dividend)} and ${getBSONTypeName(divisor)}`,
      14
    );
  }

  if (divisor === 0) {
    throw new MongoServerError("can't $divide by zero", 2);
  }

  return dividend / divisor;
}

export function evalAbs(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = evaluate(parseAbs(args).value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$abs only supports numeric types, not ${typeName}`, 28765);
  }

  return Math.abs(value);
}

export function evalCeil(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = evaluate(parseCeil(args).value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$ceil only supports numeric types, not ${typeName}`, 28765);
  }

  return Math.ceil(value);
}

export function evalFloor(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = evaluate(parseFloor(args).value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$floor only supports numeric types, not ${typeName}`, 28765);
  }

  return Math.floor(value);
}

/**
 * Banker's rounding (round half to even).
 */
function bankersRound(value: number, decimalPlaces: number): number {
  const multiplier = Math.pow(10, decimalPlaces);
  const shifted = value * multiplier;
  const floor = Math.floor(shifted);
  const decimal = shifted - floor;

  if (Math.abs(decimal - 0.5) < 1e-10) {
    if (floor % 2 === 0) {
      return floor / multiplier;
    } else {
      return (floor + 1) / multiplier;
    }
  }

  return Math.round(shifted) / multiplier;
}

/**
 * Validate the precision argument of $round / $trunc. Returns null when the
 * precision is null or missing (the result is then null).
 */
function evaluatePrecision(opName: string, place: unknown): number | null {
  if (isNullish(place)) {
    return null;
  }
  if (typeof place !== 'number') {
    throw new MongoServerError(
      `can't convert from BSON type ${getBSONTypeName(place)} to long`,
      16004
    );
  }
  if (!Number.isInteger(place)) {
    throw new MongoServerError(`precision argument to  ${opName} must be a integral value`, 51082);
  }
  if (place < -20 || place > 100) {
    throw new MongoServerError(
      `cannot apply ${opName} with precision value ${place} value must be in [-20, 100]`,
      51083
    );
  }
  return place;
}

export function evalRound(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const parsed = parseRound(args);
  const value = evaluate(parsed.value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$round only supports numeric types, not ${typeName}`, 51081);
  }

  const place = evaluatePrecision(
    '$round',
    parsed.place ? evaluate(parsed.place.expr, doc, vars) : 0
  );
  if (place === null) {
    return null;
  }

  return bankersRound(value, place);
}

export function evalMod(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const { left, right } = parseMod(args);
  const dividend = evaluate(left.expr, doc, vars);
  const divisor = evaluate(right.expr, doc, vars);

  if (dividend === null || dividend === undefined || divisor === null || divisor === undefined) {
    return null;
  }

  if (typeof dividend !== 'number' || typeof divisor !== 'number') {
    const dividendType = getBSONTypeName(dividend);
    const divisorType = getBSONTypeName(divisor);
    throw new MongoServerError(
      `$mod only supports numeric types, not ${dividendType} and ${divisorType}`,
      16611
    );
  }

  if (divisor === 0) {
    throw new MongoServerError("can't $mod by zero", 16610);
  }

  return dividend % divisor;
}

/**
 * $rand - Returns a random float between 0 (inclusive) and 1 (exclusive).
 * Syntax: { $rand: {} }
 *
 * Each invocation generates a new random value.
 */
export function evalRand(
  args: unknown,
  _doc: Document,
  _vars: VariableContext | undefined,
  _evaluate: EvaluateExpressionFn
): number {
  // $rand takes no arguments (empty object) and returns a random float in [0, 1)
  parseRand(args);
  return Math.random();
}

/**
 * $exp - Raises Euler's number (e) to the specified exponent.
 */
export function evalExp(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = evaluate(parseExp(args).value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$exp only supports numeric types, not ${typeName}`, 28765);
  }

  return Math.exp(value);
}

/**
 * $ln - Calculates the natural logarithm (ln) of a number.
 */
export function evalLn(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = evaluate(parseLn(args).value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$ln only supports numeric types, not ${typeName}`, 28765);
  }

  if (value <= 0) {
    throw new MongoServerError(
      `$ln's argument must be a positive number, but is ${formatServerNumber(value)}`,
      28766
    );
  }

  return Math.log(value);
}

/**
 * $log - Calculates the log of a number in the specified base.
 */
export function evalLog(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const { left, right } = parseLog(args);
  const number = evaluate(left.expr, doc, vars);
  const base = evaluate(right.expr, doc, vars);

  if (number === null || number === undefined || base === null || base === undefined) {
    return null;
  }

  if (typeof number !== 'number') {
    throw new MongoServerError(
      `$log's argument must be numeric, not ${getBSONTypeName(number)}`,
      28756
    );
  }

  if (typeof base !== 'number') {
    throw new MongoServerError(`$log's base must be numeric, not ${getBSONTypeName(base)}`, 28757);
  }

  if (number <= 0) {
    throw new MongoServerError(
      `$log's argument must be a positive number, but is ${formatServerNumber(number)}`,
      28758
    );
  }

  if (base <= 0 || base === 1) {
    throw new MongoServerError(
      `$log's base must be a positive number not equal to 1, but is ${formatServerNumber(base)}`,
      28759
    );
  }

  return Math.log(number) / Math.log(base);
}

/**
 * $log10 - Calculates the base-10 logarithm of a number.
 */
export function evalLog10(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = evaluate(parseLog10(args).value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$log10 only supports numeric types, not ${typeName}`, 28765);
  }

  if (value <= 0) {
    throw new MongoServerError(
      `$log10's argument must be a positive number, but is ${formatServerNumber(value)}`,
      28761
    );
  }

  return Math.log10(value);
}

/**
 * $pow - Raises a number to the specified exponent.
 */
export function evalPow(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const { left, right } = parsePow(args);
  const base = evaluate(left.expr, doc, vars);
  const exponent = evaluate(right.expr, doc, vars);

  if (base === null || base === undefined || exponent === null || exponent === undefined) {
    return null;
  }

  if (typeof base !== 'number') {
    throw new MongoServerError(`$pow's base must be numeric, not ${getBSONTypeName(base)}`, 28762);
  }

  if (typeof exponent !== 'number') {
    throw new MongoServerError(
      `$pow's exponent must be numeric, not ${getBSONTypeName(exponent)}`,
      28763
    );
  }

  if (base === 0 && exponent < 0) {
    throw new MongoServerError('$pow cannot take a base of 0 and a negative exponent', 28764);
  }

  return Math.pow(base, exponent);
}

/**
 * $sqrt - Calculates the square root of a number.
 */
export function evalSqrt(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = evaluate(parseSqrt(args).value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$sqrt only supports numeric types, not ${typeName}`, 28765);
  }

  if (value < 0) {
    throw new MongoServerError("$sqrt's argument must be greater than or equal to 0", 28714);
  }

  return Math.sqrt(value);
}

/**
 * $trunc - Truncates a number to a whole integer or to a specified decimal place.
 */
export function evalTrunc(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const parsed = parseTrunc(args);
  const value = evaluate(parsed.value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(`$trunc only supports numeric types, not ${typeName}`, 51081);
  }

  const place = evaluatePrecision(
    '$trunc',
    parsed.place ? evaluate(parsed.place.expr, doc, vars) : 0
  );
  if (place === null) {
    return null;
  }

  if (place === 0) {
    return Math.trunc(value);
  }

  // Truncate to specified decimal places
  const multiplier = Math.pow(10, place);
  return Math.trunc(value * multiplier) / multiplier;
}
