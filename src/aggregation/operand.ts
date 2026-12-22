/**
 * The parts of the expression parse contract that operators use (the contract itself is
 * written at the top of `operators/index.ts`): `Operand`, the way a handler binds the
 * variables its parse function declared, and the server's rules for a variable's name.
 *
 * Nothing here knows the operator registry, so an operator file can import it.
 */
import type { VariableContext } from './types.ts';
import { isLeafValue } from '../bson-types.ts';
import { expressionParseError } from './stage-errors.ts';

/**
 * A child expression of an operator, and the variables the operator binds for it.
 * `binds` is in order: the handler gives `bound` one value per name, the walk adds the
 * same names to the scope it descends with. The names an operand binds exist nowhere
 * else, so the evaluator cannot honour a binder the walk does not know.
 */
export class Operand {
  readonly expr: unknown;
  readonly binds: readonly string[];
  /**
   * A rule on this operand that the server applies once the whole operator is parsed: the
   * walk runs it after every operand of the operator has been walked, so an error inside
   * another operand (an unknown operator, an undefined variable) is raised first, as on the
   * server. Only `$setField`'s `field` has one; see `constantOperand`.
   */
  readonly check?: (expr: unknown) => void;

  constructor(expr: unknown, binds: readonly string[] = [], check?: (expr: unknown) => void) {
    this.expr = expr;
    this.binds = binds;
    this.check = check;
  }
}

/** Wrap a child expression; `binds` names the variables the operator binds inside it. */
export function operand(expr: unknown, binds: readonly string[] = []): Operand {
  return new Operand(expr, binds);
}

/**
 * Wrap a child expression that must be a constant (`$setField`'s `field`). `check` is the
 * one definition of the rule: the walk calls it after the operator's operands are parsed
 * (the expression is then known to be well formed and in scope), and the handler calls it
 * before it uses the value, so a variable that is only known to be defined at run time is
 * refused there.
 */
export function constantOperand(expr: unknown, check: (expr: unknown) => void): Operand {
  return new Operand(expr, [], check);
}

/** The variables in scope inside `inner`: `vars` plus one value for each name it binds. */
export function bound(
  vars: VariableContext | undefined,
  inner: Operand,
  values: readonly unknown[]
): VariableContext {
  if (values.length !== inner.binds.length) {
    throw new Error(
      `internal: operand binds ${inner.binds.length} variable(s), ${values.length} value(s) given`
    );
  }
  const scope: VariableContext = { ...vars };
  inner.binds.forEach((name, i) => {
    scope[name] = values[i];
  });
  return scope;
}

/**
 * Every `Operand` a parse function returned, in the order its fields were set. A result is
 * a plain object whose values are operands, arrays of them, or plain objects holding them
 * (`$switch`'s branches); anything else in it is data and is not visited.
 */
export function operandsOf(parsed: unknown): Operand[] {
  const out: Operand[] = [];
  const visit = (value: unknown): void => {
    if (value instanceof Operand) out.push(value);
    else if (Array.isArray(value)) value.forEach(visit);
    else if (value !== null && typeof value === 'object') Object.values(value).forEach(visit);
  };
  visit(parsed);
  return out;
}

/**
 * The server's argument-count error (16020), spelled once. `passed` is how many arguments the
 * operator was given: an array's length, or 1 for anything else.
 */
export function arityError(op: string, expected: number, passed: number) {
  return expressionParseError(
    `Expression ${op} takes exactly ${expected} arguments. ${passed} were passed in.`,
    16020
  );
}

/** The argument of a named-parameter operator, when it is an object (not a BSON value). */
export function namedArguments(args: unknown): Record<string, unknown> | undefined {
  return typeof args === 'object' && args !== null && !Array.isArray(args) && !isLeafValue(args)
    ? (args as Record<string, unknown>)
    : undefined;
}

/** An operator's argument list: `[a, b]` is two arguments, anything else (`a`) is one. */
export function argumentList(args: unknown): unknown[] {
  return Array.isArray(args) ? args : [args];
}

/** The operands of an operator that takes exactly `expected` arguments (16020 otherwise). */
export function exactOperands(op: string, args: unknown, expected: number): Operand[] {
  const list = argumentList(args);
  if (list.length !== expected) throw arityError(op, expected, list.length);
  return list.map((arg) => operand(arg));
}

/**
 * The operands of an operator that takes between `min` and `max` arguments (28667 otherwise).
 * The result is as long as `max`: an argument that was not given is `undefined`, so a caller
 * destructures it. A bare argument is a one-element list.
 */
export function boundedOperands(
  op: string,
  args: unknown,
  min: number,
  max: number
): (Operand | undefined)[] & Operand[] {
  const list = argumentList(args);
  if (list.length < min || list.length > max) {
    throw expressionParseError(
      `Expression ${op} takes at least ${min} arguments, and at most ${max}, but ${list.length} were passed in.`,
      28667
    );
  }
  const operands: (Operand | undefined)[] = list.map((arg) => operand(arg));
  while (operands.length < max) operands.push(undefined);
  return operands as (Operand | undefined)[] & Operand[];
}

const isAsciiLower = (code: number) => code >= 0x61 && code <= 0x7a;
const isAsciiUpper = (code: number) => code >= 0x41 && code <= 0x5a;
const isAsciiDigit = (code: number) => code >= 0x30 && code <= 0x39;

/**
 * The server's rules for a variable's name, raised as a parse error (FailedToParse, 9).
 *
 * - `write` (a name `$let`, `$map`, `$filter` define): starts with a lowercase ASCII letter
 *   or a non-ASCII character. `CURRENT` may be rebound.
 * - `read` (`$$name`): the same, but an upper-case letter may start it, which is how the
 *   system variables are spelled. Whether the name exists is the walk's scope check.
 *
 * The rest is ASCII letters, digits, `_` or non-ASCII characters.
 */
export function checkVariableName(name: string, use: 'read' | 'write'): void {
  if (use === 'write' && name === 'CURRENT') return;
  if (name.length === 0) {
    throw expressionParseError('empty variable names are not allowed', 9);
  }
  const first = name.charCodeAt(0);
  const startsValidly =
    isAsciiLower(first) || first > 0x7f || (use === 'read' && isAsciiUpper(first));
  if (!startsValidly) {
    throw expressionParseError(
      `'${name}' starts with an invalid character for a user variable name`,
      9
    );
  }
  for (const ch of name.slice(1)) {
    const code = ch.charCodeAt(0);
    if (
      !(isAsciiLower(code) || isAsciiUpper(code) || isAsciiDigit(code) || ch === '_' || code > 0x7f)
    ) {
      throw expressionParseError(
        `'${name}' contains an invalid character for a variable name: '${ch}'`,
        9
      );
    }
  }
}
