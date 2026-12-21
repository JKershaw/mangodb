/**
 * Accumulators: the one engine behind `$group`, `$bucket`, `$bucketAuto`, `$setWindowFields`
 * (one per frame) and the `$sum`/`$avg`/`$min`/`$max`/`$stdDevPop`/`$stdDevSamp` expression
 * operators. A second implementation of any of them drifts (MAN-77: the window code compared
 * `$min`/`$max` only within one `typeof`).
 */
import type { Document } from '../types.ts';
import type { VariableContext } from './types.ts';
import { compare } from '../bson-types.ts';
import { valuesEqual, assignOwn } from '../document-utils.ts';
import { evaluateExpression } from './expression.ts';
import { MongoServerError } from '../errors.ts';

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

  constructor(expr: unknown) {
    this.expr = expr;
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

  constructor(expr: unknown, sign: 1 | -1) {
    super(expr);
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

  constructor(expr: unknown, sample: boolean) {
    super(expr);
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

export function createAccumulator(op: string, expr: unknown): Accumulator {
  switch (op) {
    case '$sum':
      return new SumAccumulator(expr);
    case '$avg':
      return new AvgAccumulator(expr);
    case '$min':
      return new ExtremeAccumulator(expr, -1);
    case '$max':
      return new ExtremeAccumulator(expr, 1);
    case '$first':
      return new FirstAccumulator(expr);
    case '$last':
      return new LastAccumulator(expr);
    case '$push':
      return new PushAccumulator(expr);
    case '$addToSet':
      return new AddToSetAccumulator(expr);
    case '$count':
      return new CountAccumulator();
    case '$mergeObjects':
      return new MergeObjectsAccumulator(expr);
    case '$stdDevPop':
      return new StdDevAccumulator(expr, false);
    case '$stdDevSamp':
      return new StdDevAccumulator(expr, true);
    default:
      throw new MongoServerError(`unknown group operator '${op}'`, 15952);
  }
}
