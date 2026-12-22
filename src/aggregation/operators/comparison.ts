/**
 * Comparison and boolean expression operators. Each has a parse function (the contract is at
 * the top of `operators/index.ts`) holding the argument-count check the server makes when it
 * parses the command, and naming the operands; the handler parses, then evaluates.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { compareValues } from '../../document-utils.ts';
import { argumentList, operand } from '../operand.ts';
import { parseBinary, parseUnary } from './arithmetic.ts';
import type { BinaryParsed, UnaryParsed, VariadicParsed } from './arithmetic.ts';

export const parseGt = (args: unknown): BinaryParsed => parseBinary('$gt', args);
export const parseGte = (args: unknown): BinaryParsed => parseBinary('$gte', args);
export const parseLt = (args: unknown): BinaryParsed => parseBinary('$lt', args);
export const parseLte = (args: unknown): BinaryParsed => parseBinary('$lte', args);
export const parseEq = (args: unknown): BinaryParsed => parseBinary('$eq', args);
export const parseNe = (args: unknown): BinaryParsed => parseBinary('$ne', args);
export const parseCmp = (args: unknown): BinaryParsed => parseBinary('$cmp', args);
export const parseNot = (args: unknown): UnaryParsed => parseUnary('$not', args);

/** `$and` and `$or`: any number of operands; a bare argument is one operand, as on the server. */
function parseBoolean(args: unknown): VariadicParsed {
  return { values: argumentList(args).map((arg) => operand(arg)) };
}
export const parseAnd = parseBoolean;
export const parseOr = parseBoolean;

/** Evaluate a binary operator's two operands, left first. */
function evalPair(
  parsed: BinaryParsed,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): [unknown, unknown] {
  return [evaluate(parsed.left.expr, doc, vars), evaluate(parsed.right.expr, doc, vars)];
}

export function evalGt(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const [left, right] = evalPair(parseGt(args), doc, vars, evaluate);
  return compareValues(left, right) > 0;
}

export function evalGte(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const [left, right] = evalPair(parseGte(args), doc, vars, evaluate);
  return compareValues(left, right) >= 0;
}

export function evalLt(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const [left, right] = evalPair(parseLt(args), doc, vars, evaluate);
  return compareValues(left, right) < 0;
}

export function evalLte(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const [left, right] = evalPair(parseLte(args), doc, vars, evaluate);
  return compareValues(left, right) <= 0;
}

export function evalEq(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const [left, right] = evalPair(parseEq(args), doc, vars, evaluate);
  return compareValues(left, right) === 0;
}

export function evalNe(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  const [left, right] = evalPair(parseNe(args), doc, vars, evaluate);
  return compareValues(left, right) !== 0;
}

/**
 * $cmp - Compares two values and returns -1, 0, or 1.
 * Returns -1 if first < second, 0 if equal, 1 if first > second.
 */
export function evalCmp(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number {
  const [left, right] = evalPair(parseCmp(args), doc, vars, evaluate);
  const cmp = compareValues(left, right);
  if (cmp < 0) return -1;
  if (cmp > 0) return 1;
  return 0;
}

/**
 * Helper to determine truthiness for boolean operators.
 * In MongoDB, all values are truthy except: false, null, undefined, 0.
 */
function isTruthy(value: unknown): boolean {
  if (value === false || value === null || value === undefined || value === 0) {
    return false;
  }
  return true;
}

/**
 * $and - Returns true if all expressions evaluate to true.
 */
export function evalAnd(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  for (const { expr } of parseAnd(args).values) {
    const val = evaluate(expr, doc, vars);
    if (!isTruthy(val)) {
      return false;
    }
  }
  return true;
}

/**
 * $or - Returns true if any expression evaluates to true.
 */
export function evalOr(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  for (const { expr } of parseOr(args).values) {
    const val = evaluate(expr, doc, vars);
    if (isTruthy(val)) {
      return true;
    }
  }
  return false;
}

/**
 * $not - Returns the boolean opposite of its argument expression.
 */
export function evalNot(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): boolean {
  // $not takes a single expression, which may come in as an array with one element
  const val = evaluate(parseNot(args).value.expr, doc, vars);
  return !isTruthy(val);
}
