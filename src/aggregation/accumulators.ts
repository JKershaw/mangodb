/**
 * Accumulators: the one engine behind `$group`, `$bucket`, `$bucketAuto`, `$setWindowFields`
 * (one per frame) and the `$sum`/`$avg`/`$min`/`$max`/`$stdDevPop`/`$stdDevSamp` expression
 * operators. A second implementation of any of them drifts (MAN-77: the window code compared
 * `$min`/`$max` only within one `typeof`).
 *
 * It also owns the accumulators' argument rules (MAN-94, the parse contract of
 * `operators/index.ts`): `parseAccumulator` is the one place that knows what an accumulator
 * argument may be, `createAccumulator` calls it, and the command-level walk
 * (`prepareExpressions` in `cursor.ts`, through `parseGroupSpec`'s `visit`) calls the same functions
 * without a document.
 */
import type { Document } from '../types.ts';
import type { VariableContext } from './types.ts';
import { compare } from '../bson-types.ts';
import { valuesEqual, assignOwn } from '../document-utils.ts';
import { evaluateExpression } from './expression.ts';
import { Operand, operand } from './operand.ts';
import { expressionParseError, formatBson, isPlainObject, stageError } from './stage-errors.ts';

export interface Accumulator {
  /** Evaluate the accumulator's argument for `doc` (with the system variables) and add it. */
  accumulate(doc: Document, vars?: VariableContext): void;
  /** Add an already evaluated value; `undefined` is a missing field. */
  add(value: unknown): void;
  getResult(): unknown;
}

/** An accumulator with an argument expression: `accumulate` is `add` of its value. */
abstract class ExpressionAccumulator implements Accumulator {
  protected expr: unknown;

  constructor(argument: Operand | undefined) {
    this.expr = argument?.expr;
  }

  accumulate(doc: Document, vars?: VariableContext): void {
    this.add(evaluateExpression(this.expr, doc, vars));
  }

  abstract add(value: unknown): void;
  abstract getResult(): unknown;
}

class SumAccumulator extends ExpressionAccumulator {
  private sum = 0;

  add(value: unknown): void {
    if (typeof value === 'number') {
      this.sum += value;
    }
  }

  getResult(): number {
    return this.sum;
  }
}

class AvgAccumulator extends ExpressionAccumulator {
  private sum = 0;
  private count = 0;

  add(value: unknown): void {
    if (typeof value === 'number') {
      this.sum += value;
      this.count++;
    }
  }

  getResult(): number | null {
    return this.count > 0 ? this.sum / this.count : null;
  }
}

/** $min and $max: null and missing are skipped; arrays are compared whole, in the BSON order. */
class ExtremeAccumulator extends ExpressionAccumulator {
  private best: unknown = undefined;
  private sign: 1 | -1;

  constructor(argument: Operand | undefined, sign: 1 | -1) {
    super(argument);
    this.sign = sign;
  }

  add(value: unknown): void {
    if (value === null || value === undefined) return;
    if (this.best === undefined || compare(value, this.best) * this.sign > 0) {
      this.best = value;
    }
  }

  getResult(): unknown {
    return this.best === undefined ? null : this.best;
  }
}

class FirstAccumulator extends ExpressionAccumulator {
  private first: unknown = undefined;
  private hasValue = false;

  add(value: unknown): void {
    if (!this.hasValue) {
      this.first = value;
      this.hasValue = true;
    }
  }

  getResult(): unknown {
    return this.first;
  }
}

class LastAccumulator extends ExpressionAccumulator {
  private last: unknown = undefined;

  add(value: unknown): void {
    this.last = value;
  }

  getResult(): unknown {
    return this.last;
  }
}

class PushAccumulator extends ExpressionAccumulator {
  private values: unknown[] = [];

  add(value: unknown): void {
    // A missing field adds nothing, as on the server; [] and null are values and are pushed.
    if (value !== undefined) this.values.push(value);
  }

  getResult(): unknown[] {
    return this.values;
  }
}

class AddToSetAccumulator extends ExpressionAccumulator {
  private values: unknown[] = [];

  add(value: unknown): void {
    if (value === undefined) return; // a missing field adds nothing
    if (!this.values.some((v) => valuesEqual(v, value))) {
      this.values.push(value);
    }
  }

  getResult(): unknown[] {
    return this.values;
  }
}

/**
 * $count accumulator - counts the number of documents in a group.
 * Note: This is the accumulator form, not the $count stage.
 */
class CountAccumulator implements Accumulator {
  private count = 0;

  accumulate(): void {
    this.count++;
  }

  add(): void {
    this.count++;
  }

  getResult(): number {
    return this.count;
  }
}

/**
 * $mergeObjects accumulator - merges documents into a single document.
 */
class MergeObjectsAccumulator extends ExpressionAccumulator {
  private result: Record<string, unknown> = {};

  add(value: unknown): void {
    if (
      value !== null &&
      value !== undefined &&
      typeof value === 'object' &&
      !Array.isArray(value)
    ) {
      assignOwn(this.result, value);
    }
  }

  getResult(): Record<string, unknown> {
    return this.result;
  }
}

/**
 * $stdDevPop and $stdDevSamp: numbers only; `sample` divides by n - 1. NaN and Infinity are
 * numbers: they count towards n and make the result NaN, as on the server.
 */
class StdDevAccumulator extends ExpressionAccumulator {
  private values: number[] = [];
  private sample: boolean;

  constructor(argument: Operand | undefined, sample: boolean) {
    super(argument);
    this.sample = sample;
  }

  add(value: unknown): void {
    if (typeof value === 'number') {
      this.values.push(value);
    }
  }

  getResult(): number | null {
    const n = this.values.length;
    if (n === 0 || (this.sample && n < 2)) {
      return null;
    }

    const mean = this.values.reduce((a, b) => a + b, 0) / n;
    const squaredDiffs = this.values.map((v) => Math.pow(v - mean, 2));
    const variance = squaredDiffs.reduce((a, b) => a + b, 0) / (this.sample ? n - 1 : n);
    return Math.sqrt(variance);
  }
}

/** The accumulators `$group` (and `$bucket`, `$bucketAuto`) run. */
const GROUP_ACCUMULATORS: ReadonlySet<string> = new Set([
  '$sum',
  '$avg',
  '$min',
  '$max',
  '$first',
  '$last',
  '$push',
  '$addToSet',
  '$count',
  '$mergeObjects',
  '$stdDevPop',
  '$stdDevSamp',
]);

/**
 * The window functions that are accumulators: the `$group` ones the window code also runs
 * (`$mergeObjects` is not a window function).
 */
export const WINDOW_ACCUMULATORS: ReadonlySet<string> = new Set(
  [...GROUP_ACCUMULATORS].filter((op) => op !== '$mergeObjects')
);

/** Where an accumulator is written: `$group` and `$bucket` output, or `$setWindowFields`. */
export type AccumulatorForm = 'group' | 'window';

/** An accumulator's operator and its argument (`undefined` for `$count`, which has none). */
export interface ParsedAccumulator {
  op: string;
  argument: Operand | undefined;
}

/**
 * The argument rules of an accumulator, probed on a server (the order is the server's):
 *
 * - in `$group` an array is refused before the name is looked up (40237, `{$bogus: [1, 2]}`
 *   too); a window function takes one operand, which may be an array expression;
 * - an unknown name is 15952;
 * - `$count` takes only `{}` (14 in `$group`; code 9 in a window), and reads nothing else;
 * - any other accumulator takes ONE expression, which the walk parses (an object is an
 *   object literal there).
 *
 * Value-dependent behaviour (what a non-number does to `$sum`) stays in the accumulators.
 */
export function parseAccumulator(
  op: string,
  arg: unknown,
  form: AccumulatorForm = 'group'
): ParsedAccumulator {
  if (form === 'group' && Array.isArray(arg)) {
    throw expressionParseError(`The ${op} accumulator is a unary operator`, 40237);
  }
  if (!GROUP_ACCUMULATORS.has(op)) {
    throw expressionParseError(`unknown group operator '${op}'`, 15952);
  }
  if (op === '$count') {
    if (!isPlainObject(arg) || Object.keys(arg).length > 0) {
      throw form === 'group'
        ? expressionParseError('$count takes no arguments, i.e. $count:{}', 14)
        : stageError('$count only accepts an empty object as input', 9);
    }
    return { op, argument: undefined };
  }
  return { op, argument: operand(arg) };
}

/**
 * One field of a `$group` specification or of `$bucket`/`$bucketAuto` `output`: an object
 * whose one key is the accumulator. These shape errors are the stage's own, and come in key
 * order with the accumulator's.
 */
export function parseAccumulatorField(field: string, spec: unknown): ParsedAccumulator {
  const keys = isPlainObject(spec) ? Object.keys(spec) : [];
  if (!keys[0]?.startsWith('$')) {
    throw stageError(`The field '${field}' must be an accumulator object`, 40234);
  }
  if (keys.length !== 1) {
    throw stageError(
      `The field '${field}' must specify one accumulator: ${field}: ${formatBson(spec)}`,
      40238
    );
  }
  return parseAccumulator(keys[0], (spec as Record<string, unknown>)[keys[0]]);
}

/** A field of a group or output specification, parsed. */
export interface AccumulatorField {
  field: string;
  accumulator: ParsedAccumulator;
}

/**
 * Parse the accumulator fields of `$bucket`/`$bucketAuto` `output`. `visit` receives each
 * argument expression right after its own field parses, so a walk that parses the
 * expressions raises errors in the key order the server does.
 */
export function parseAccumulatorFields(
  output: Record<string, unknown>,
  visit?: (expr: unknown) => void
): AccumulatorField[] {
  const fields: AccumulatorField[] = [];
  for (const [field, spec] of Object.entries(output)) {
    const accumulator = parseAccumulatorField(field, spec);
    fields.push({ field, accumulator });
    if (accumulator.argument) visit?.(accumulator.argument.expr);
  }
  return fields;
}

/**
 * Parse a `$group` specification: its fields in key order, `_id` where it stands (`visit`
 * receives its expression), and the missing-`_id` error after the last field, as the server
 * does (an accumulator error in the spec comes before it).
 */
export function parseGroupSpec(
  spec: Record<string, unknown>,
  visit?: (expr: unknown) => void
): AccumulatorField[] {
  const fields: AccumulatorField[] = [];
  for (const [field, value] of Object.entries(spec)) {
    if (field === '_id') {
      visit?.(value);
      continue;
    }
    const accumulator = parseAccumulatorField(field, value);
    fields.push({ field, accumulator });
    if (accumulator.argument) visit?.(accumulator.argument.expr);
  }
  if (!('_id' in spec)) {
    throw stageError('a group specification must include an _id', 15955);
  }
  return fields;
}

/** The accumulator a parsed one describes. */
export function accumulatorFor({ op, argument }: ParsedAccumulator): Accumulator {
  switch (op) {
    case '$sum':
      return new SumAccumulator(argument);
    case '$avg':
      return new AvgAccumulator(argument);
    case '$min':
      return new ExtremeAccumulator(argument, -1);
    case '$max':
      return new ExtremeAccumulator(argument, 1);
    case '$first':
      return new FirstAccumulator(argument);
    case '$last':
      return new LastAccumulator(argument);
    case '$push':
      return new PushAccumulator(argument);
    case '$addToSet':
      return new AddToSetAccumulator(argument);
    case '$count':
      return new CountAccumulator();
    case '$mergeObjects':
      return new MergeObjectsAccumulator(argument);
    case '$stdDevPop':
      return new StdDevAccumulator(argument, false);
    case '$stdDevSamp':
      return new StdDevAccumulator(argument, true);
    default:
      throw new Error(`internal: ${op} was parsed as an accumulator`);
  }
}

/** Parse and build: for a caller that has the operator and its argument but not a parse. */
export function createAccumulator(
  op: string,
  expr: unknown,
  form: AccumulatorForm = 'group'
): Accumulator {
  return accumulatorFor(parseAccumulator(op, expr, form));
}
