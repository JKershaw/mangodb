/**
 * `$sum`, `$avg`, `$min`, `$max`, `$stdDevPop` and `$stdDevSamp` as expression operators.
 *
 * They are the `$group` accumulators (`../accumulators.ts`), fed the operand values, so the two
 * cannot mean different things (MAN-77). The server's rule, probed on mongod 8.2.4: evaluate the
 * operands; if there is exactly one and it is an array, aggregate its elements; otherwise
 * aggregate the operands themselves (an array among several operands is one value: ignored by
 * `$sum`/`$avg`/`$stdDev*`, compared whole by `$min`/`$max`). The argument is a list of operands,
 * or a single operand. There is no arity error: `{$sum: []}` is 0 and `{$min: []}` is null.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { createAccumulator } from '../accumulators.ts';

function evalAccumulator(
  op: string,
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const operands = Array.isArray(args) ? args : [args];
  const values = operands.map((operand) => evaluate(operand, doc, vars));
  const accumulator = createAccumulator(op, null);
  for (const value of values.length === 1 && Array.isArray(values[0]) ? values[0] : values) {
    accumulator.add(value);
  }
  return accumulator.getResult();
}

type Handler = (
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
) => unknown;

const handler =
  (op: string): Handler =>
  (args, doc, vars, evaluate) =>
    evalAccumulator(op, args, doc, vars, evaluate);

export const evalSum = handler('$sum');
export const evalAvg = handler('$avg');
export const evalMin = handler('$min');
export const evalMax = handler('$max');
export const evalStdDevPop = handler('$stdDevPop');
export const evalStdDevSamp = handler('$stdDevSamp');
