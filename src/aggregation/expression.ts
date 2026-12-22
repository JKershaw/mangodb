/**
 * Expression evaluation for aggregation pipeline.
 */
import type { Document } from '../types.ts';
import type { VariableContext } from './types.ts';
import { resolveFieldPath } from './field-path.ts';
import { getOwn, setOwn } from '../document-utils.ts';
import { isLeafValue } from '../bson-types.ts';
import { operators } from './operators/index.ts';
import { MongoServerError } from '../errors.ts';
import { finalError, unknownOperatorError } from './stage-errors.ts';
import { assertPrepared } from '../parse-tripwire.ts';

/**
 * Evaluate an aggregation expression against a document.
 *
 * Expressions can be:
 * - Field references: "$fieldName" or "$nested.field"
 * - Variable references: "$$varName" or "$$varName.field"
 * - Literal values: numbers, strings, booleans, null
 * - Operator expressions: { $add: [...] }, { $concat: [...] }, etc.
 */
export function evaluateExpression(expr: unknown, doc: Document, vars?: VariableContext): unknown {
  assertPrepared('expression', expr);
  // String starting with $$ is a variable reference
  if (typeof expr === 'string' && expr.startsWith('$$')) {
    const varPath = expr.slice(2);
    if (varPath.split('.', 1)[0] === 'CLUSTER_TIME' && vars?.CLUSTER_TIME === undefined) {
      // MangoDB is a standalone server; only an update gives the variable a value.
      throw finalError(
        new MongoServerError(
          'system variable $$CLUSTER_TIME is not available in standalone mode',
          10071200
        )
      );
    }
    const dotIndex = varPath.indexOf('.');
    if (dotIndex === -1) {
      return getOwn(vars, varPath);
    } else {
      const varName = varPath.slice(0, dotIndex);
      const fieldPath = varPath.slice(dotIndex + 1);
      const varValue = getOwn(vars, varName);
      // A document, or an array of documents, is walked; a scalar variable has no fields.
      return resolveFieldPath(varValue, fieldPath);
    }
  }

  // String starting with $ is a field reference
  if (typeof expr === 'string' && expr.startsWith('$')) {
    const fieldPath = expr.slice(1);
    return resolveFieldPath(doc, fieldPath);
  }

  // Primitive values returned as-is
  if (expr === null || typeof expr !== 'object') {
    return expr;
  }

  // Arrays - evaluate each element
  if (Array.isArray(expr)) {
    // A missing value inside an array literal is null, as on the server: ['$nope'] is [null].
    return expr.map((item) => evaluateExpression(item, doc, vars) ?? null);
  }

  // A typed value (Date, RegExp, ObjectId, Decimal128, ...) is a literal, not an object
  // literal to walk: walking it field by field turned a regex into `{}` (MAN-68).
  if (isLeafValue(expr)) {
    return expr;
  }

  // Object with operator key
  const exprObj = expr as Record<string, unknown>;
  const keys = Object.keys(exprObj);

  if (keys.length === 1 && keys[0].startsWith('$')) {
    const op = keys[0];
    const args = exprObj[op];

    // Handle $literal specially - return as-is without evaluation
    if (op === '$literal') {
      return args;
    }

    if (!(op in operators)) {
      throw unknownOperatorError(op);
    }

    const handler = operators[op as keyof typeof operators];
    return handler(args as never, doc, vars, evaluateExpression);
  }

  // Object literal - evaluate each field
  const result: Document = {};
  for (const [key, value] of Object.entries(exprObj)) {
    setOwn(result, key, evaluateExpression(value, doc, vars));
  }
  return result;
}
