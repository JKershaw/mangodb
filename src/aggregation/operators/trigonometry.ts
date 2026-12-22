/**
 * Trigonometry expression operators. Each has a parse function (the contract is at the top of
 * `operators/index.ts`): the argument count is the only thing the server checks when it parses
 * (16020), and the operand's children. What stays in the handler needs a value: its type and
 * its range (`$asin` of 5, `$acosh` of 0).
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { formatServerNumber, parseBinary, parseUnary, type UnaryParsed } from './arithmetic.ts';

export const parseSin = (args: unknown) => parseUnary('$sin', args);
export const parseCos = (args: unknown) => parseUnary('$cos', args);
export const parseTan = (args: unknown) => parseUnary('$tan', args);
export const parseAsin = (args: unknown) => parseUnary('$asin', args);
export const parseAcos = (args: unknown) => parseUnary('$acos', args);
export const parseAtan = (args: unknown) => parseUnary('$atan', args);
export const parseAtan2 = (args: unknown) => parseBinary('$atan2', args);
export const parseSinh = (args: unknown) => parseUnary('$sinh', args);
export const parseCosh = (args: unknown) => parseUnary('$cosh', args);
export const parseTanh = (args: unknown) => parseUnary('$tanh', args);
export const parseAsinh = (args: unknown) => parseUnary('$asinh', args);
export const parseAcosh = (args: unknown) => parseUnary('$acosh', args);
export const parseAtanh = (args: unknown) => parseUnary('$atanh', args);
export const parseDegreesToRadians = (args: unknown) => parseUnary('$degreesToRadians', args);
export const parseRadiansToDegrees = (args: unknown) => parseUnary('$radiansToDegrees', args);

/**
 * Parse a single-argument operator, evaluate its operand and check it is a number.
 * Returns the evaluated value or null if null/undefined.
 * Throws if not a number.
 */
function validateNumericArg(
  parsed: UnaryParsed,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn,
  operatorName: string
): number | null {
  const value = evaluate(parsed.value.expr, doc, vars);

  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value !== 'number') {
    const typeName = getBSONTypeName(value);
    throw new MongoServerError(
      `${operatorName} only supports numeric types, not ${typeName}`,
      28765
    );
  }

  return value;
}

/**
 * $sin - Returns the sine of a value in radians.
 */
export function evalSin(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseSin(args), doc, vars, evaluate, '$sin');

  if (value === null) {
    return null;
  }

  // NaN returns NaN
  if (Number.isNaN(value)) {
    return NaN;
  }

  // Infinity throws error in MongoDB
  if (!Number.isFinite(value)) {
    throw new MongoServerError(
      `cannot apply $sin to ${formatServerNumber(value)}, value must be in (-inf,inf)`,
      50989
    );
  }

  return Math.sin(value);
}

/**
 * $cos - Returns the cosine of a value in radians.
 */
export function evalCos(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseCos(args), doc, vars, evaluate, '$cos');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  if (!Number.isFinite(value)) {
    throw new MongoServerError(
      `cannot apply $cos to ${formatServerNumber(value)}, value must be in (-inf,inf)`,
      50989
    );
  }

  return Math.cos(value);
}

/**
 * $tan - Returns the tangent of a value in radians.
 */
export function evalTan(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseTan(args), doc, vars, evaluate, '$tan');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  if (!Number.isFinite(value)) {
    throw new MongoServerError(
      `cannot apply $tan to ${formatServerNumber(value)}, value must be in (-inf,inf)`,
      50989
    );
  }

  return Math.tan(value);
}

/**
 * $asin - Returns the arc sine (inverse sine) in radians.
 * Input must be in range [-1, 1].
 */
export function evalAsin(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseAsin(args), doc, vars, evaluate, '$asin');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  // MongoDB throws for values outside [-1, 1]
  if (value < -1 || value > 1) {
    throw new MongoServerError(
      `cannot apply $asin to ${formatServerNumber(value)}, value must be in [-1,1]`,
      50989
    );
  }

  return Math.asin(value);
}

/**
 * $acos - Returns the arc cosine (inverse cosine) in radians.
 * Input must be in range [-1, 1].
 */
export function evalAcos(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseAcos(args), doc, vars, evaluate, '$acos');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  // MongoDB throws for values outside [-1, 1]
  if (value < -1 || value > 1) {
    throw new MongoServerError(
      `cannot apply $acos to ${formatServerNumber(value)}, value must be in [-1,1]`,
      50989
    );
  }

  return Math.acos(value);
}

/**
 * $atan - Returns the arc tangent (inverse tangent) in radians.
 */
export function evalAtan(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseAtan(args), doc, vars, evaluate, '$atan');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  return Math.atan(value);
}

/**
 * $atan2 - Returns the arc tangent of y/x in radians.
 * Takes two arguments: [y, x]
 */
export function evalAtan2(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const { left, right } = parseAtan2(args);
  const y = evaluate(left.expr, doc, vars);
  const x = evaluate(right.expr, doc, vars);

  if (y === null || y === undefined || x === null || x === undefined) {
    return null;
  }

  if (typeof y !== 'number') {
    const typeName = getBSONTypeName(y);
    throw new MongoServerError(`$atan2 only supports numeric types, not ${typeName}`, 51044);
  }

  if (typeof x !== 'number') {
    const typeName = getBSONTypeName(x);
    throw new MongoServerError(`$atan2 only supports numeric types, not ${typeName}`, 51045);
  }

  if (Number.isNaN(y) || Number.isNaN(x)) {
    return NaN;
  }

  return Math.atan2(y, x);
}

/**
 * $sinh - Returns the hyperbolic sine.
 */
export function evalSinh(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseSinh(args), doc, vars, evaluate, '$sinh');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  return Math.sinh(value);
}

/**
 * $cosh - Returns the hyperbolic cosine.
 */
export function evalCosh(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseCosh(args), doc, vars, evaluate, '$cosh');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  return Math.cosh(value);
}

/**
 * $tanh - Returns the hyperbolic tangent.
 */
export function evalTanh(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseTanh(args), doc, vars, evaluate, '$tanh');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  return Math.tanh(value);
}

/**
 * $asinh - Returns the inverse hyperbolic sine.
 */
export function evalAsinh(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseAsinh(args), doc, vars, evaluate, '$asinh');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  return Math.asinh(value);
}

/**
 * $acosh - Returns the inverse hyperbolic cosine.
 * Input must be >= 1.
 */
export function evalAcosh(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseAcosh(args), doc, vars, evaluate, '$acosh');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  // MongoDB throws for values < 1
  if (value < 1) {
    throw new MongoServerError(
      `cannot apply $acosh to ${formatServerNumber(value)}, value must be in [1,inf]`,
      50989
    );
  }

  return Math.acosh(value);
}

/**
 * $atanh - Returns the inverse hyperbolic tangent.
 * Input must be in range [-1, 1].
 */
export function evalAtanh(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(parseAtanh(args), doc, vars, evaluate, '$atanh');

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  // MongoDB throws for values outside [-1, 1]
  if (value < -1 || value > 1) {
    throw new MongoServerError(
      `cannot apply $atanh to ${formatServerNumber(value)}, value must be in [-1,1]`,
      50989
    );
  }

  return Math.atanh(value);
}

/**
 * $degreesToRadians - Converts degrees to radians.
 */
export function evalDegreesToRadians(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(
    parseDegreesToRadians(args),
    doc,
    vars,
    evaluate,
    '$degreesToRadians'
  );

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  if (!Number.isFinite(value)) {
    // Return Infinity with same sign
    return value;
  }

  return value * (Math.PI / 180);
}

/**
 * $radiansToDegrees - Converts radians to degrees.
 */
export function evalRadiansToDegrees(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = validateNumericArg(
    parseRadiansToDegrees(args),
    doc,
    vars,
    evaluate,
    '$radiansToDegrees'
  );

  if (value === null) {
    return null;
  }

  if (Number.isNaN(value)) {
    return NaN;
  }

  if (!Number.isFinite(value)) {
    // Return Infinity with same sign
    return value;
  }

  return value * (180 / Math.PI);
}
