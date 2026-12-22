/**
 * `$sum`, `$avg`, `$min`, `$max`, `$stdDevPop` and `$stdDevSamp` as expression operators.
 *
 * They are the `$group` accumulators (`../accumulators.ts`), fed the operand values, so the two
 * cannot mean different things (MAN-77). The server's rule, probed on mongod 8.2.4: evaluate the
 * operands; if there is exactly one and it is an array, aggregate its elements; otherwise
 * aggregate the operands themselves (an array among several operands is one value: ignored by
 * `$sum`/`$avg`/`$stdDev*`, compared whole by `$min`/`$max`). The argument is a list of operands,
 * or a single operand. There is no arity error: `{$sum: []}` is 0 and `{$min: []}` is null.
 *
 * Their parse is `parseVariadic` (MAN-94): every operand is walked at the command. The
 * `$group` accumulator of the same name has its own, stricter argument rules
 * (`parseAccumulator`, `../accumulators.ts`): one expression, an array refused (40237).
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { createAccumulator } from '../accumulators.ts';
import { parseVariadic } from './arithmetic.ts';

function evalAccumulator(
  op: string,
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const values = parseVariadic(args).values.map((operand) => evaluate(operand.expr, doc, vars));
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

export const parseSum = parseVariadic;
export const parseAvg = parseVariadic;
export const parseMin = parseVariadic;
export const parseMax = parseVariadic;
export const parseStdDevPop = parseVariadic;
export const parseStdDevSamp = parseVariadic;
