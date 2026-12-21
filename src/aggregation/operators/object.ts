/**
 * Object operators - $getField, $setField, $mergeObjects
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { assignOwn, setOwn } from '../../document-utils.ts';
import { MongoServerError } from '../../errors.ts';
import { formatValueForError, isPlainDocument } from './array.ts';

/** An object whose single key is an operator, e.g. `{ $concat: [...] }`. */
function isOperatorExpression(value: unknown): boolean {
  if (!isPlainDocument(value)) return false;
  const keys = Object.keys(value);
  return keys.length > 0 && keys[0].startsWith('$');
}

/**
 * $getField - Returns the value of a specified field from a document.
 *
 * Syntax:
 *   { $getField: { field: <fieldName>, input: <document> } }
 *   { $getField: <fieldName> } // uses $$CURRENT as input
 */
export function evalGetField(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  let fieldExpr: unknown;
  let inputExpr: unknown = '$$CURRENT';

  if (isPlainDocument(args) && !isOperatorExpression(args)) {
    // Long form: { field, input }
    for (const key of Object.keys(args)) {
      if (key !== 'field' && key !== 'input') {
        throw new MongoServerError(`$getField found an unknown argument: ${key}`, 3041701);
      }
    }
    if (args.field === undefined) {
      throw new MongoServerError("$getField requires 'field' to be specified", 3041702);
    }
    fieldExpr = args.field;
    if (args.input !== undefined) {
      inputExpr = args.input;
    }
  } else {
    // Short form: the argument is the field (a literal name or an expression)
    fieldExpr = args;
  }

  // A plain string is the literal field name; anything else is evaluated
  // ("$someField", { $concat: [...] }, ...)
  const fieldName =
    typeof fieldExpr === 'string' && !fieldExpr.startsWith('$')
      ? fieldExpr
      : evaluate(fieldExpr, doc, vars);
  if (typeof fieldName !== 'string') {
    throw new MongoServerError(
      `$getField requires 'field' to evaluate to type String, but got ${getBSONTypeName(fieldName)}`,
      3041704
    );
  }

  // Evaluate input document
  const inputDoc = evaluate(inputExpr, doc, vars);
  if (inputDoc === null || inputDoc === undefined) {
    return null;
  }
  if (!isPlainDocument(inputDoc)) {
    // The server returns missing (not an error) for a non-document input
    return undefined;
  }

  // Get the field value (supports fields with dots or $ in names)
  return inputDoc[fieldName];
}

/**
 * The text the server prints for a field path used where a constant is
 * required: `$a.b` is shown as `$CURRENT.a.b`, `$$ROOT` as `$ROOT`.
 */
function fieldPathDisplay(path: string): string {
  return path.startsWith('$$') ? path.slice(1) : `$CURRENT.${path.slice(1)}`;
}

/**
 * $setField - Adds, updates, or removes a specified field in a document.
 *
 * Syntax:
 *   { $setField: { field: <fieldName>, input: <document>, value: <value> } }
 *
 * To remove a field, set value to $$REMOVE.
 */
export function evalSetField(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  if (!isPlainDocument(args)) {
    throw new MongoServerError('$setField only supports an object as its argument', 4161100);
  }

  const spec = args as { field?: unknown; input?: unknown; value?: unknown };
  for (const key of Object.keys(spec)) {
    if (key !== 'field' && key !== 'input' && key !== 'value') {
      throw new MongoServerError(`$setField found an unknown argument: ${key}`, 4161101);
    }
  }

  if (spec.field === undefined) {
    throw new MongoServerError("$setField requires 'field' to be specified", 4161102);
  }
  if (spec.input === undefined) {
    throw new MongoServerError("$setField requires 'input' to be specified", 4161109);
  }
  if (!('value' in spec)) {
    throw new MongoServerError("$setField requires 'value' to be specified", 4161103);
  }

  // 'field' must be a constant string: a literal or { $literal: ... }
  let fieldName: unknown = spec.field;
  if (typeof fieldName === 'string' && fieldName.startsWith('$')) {
    const shown = fieldPathDisplay(fieldName);
    throw new MongoServerError(
      `'${shown}' is a field path reference which is not allowed in this context. Did you mean {$literal: '${shown}'}?`,
      4161108
    );
  }
  if (isOperatorExpression(fieldName)) {
    const opExpr = fieldName as Record<string, unknown>;
    if (Object.keys(opExpr)[0] !== '$literal') {
      throw new MongoServerError(
        "$setField requires 'field' to evaluate to a constant, but got a non-constant argument",
        4161106
      );
    }
    fieldName = opExpr.$literal;
  }
  if (typeof fieldName !== 'string') {
    throw new MongoServerError(
      `$setField requires 'field' to evaluate to type String, but got ${getBSONTypeName(fieldName)}`,
      4161107
    );
  }

  // Evaluate input document
  const inputDoc = evaluate(spec.input, doc, vars);
  if (inputDoc === null || inputDoc === undefined) {
    return null;
  }
  if (!isPlainDocument(inputDoc)) {
    throw new MongoServerError("$setField requires 'input' to evaluate to type Object", 4161105);
  }

  // Evaluate value
  const value = evaluate(spec.value, doc, vars);

  // Create a shallow copy of the input document
  const result = { ...inputDoc };

  // Check for $$REMOVE
  if (value === vars?.['REMOVE'] || (typeof spec.value === 'string' && spec.value === '$$REMOVE')) {
    delete result[fieldName];
  } else {
    setOwn(result, fieldName, value);
  }

  return result;
}
/**
 * $mergeObjects - Combines multiple documents into a single document.
 *
 * Syntax:
 *   { $mergeObjects: [<doc1>, <doc2>, ...] }
 *   { $mergeObjects: <doc> } // single document (often with $ifNull)
 */
export function evalMergeObjects(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  // Handle single document argument
  let documents: unknown[];
  if (Array.isArray(args)) {
    documents = args;
  } else {
    documents = [args];
  }

  const result: Record<string, unknown> = {};

  for (const docExpr of documents) {
    const evaluated = evaluate(docExpr, doc, vars);

    // Null/undefined values are ignored
    if (evaluated === null || evaluated === undefined) {
      continue;
    }

    if (!isPlainDocument(evaluated)) {
      throw new MongoServerError(
        `$mergeObjects requires object inputs, but input ${formatValueForError(evaluated)} is of type ${getBSONTypeName(evaluated)}`,
        40400
      );
    }

    // Merge fields from this document
    assignOwn(result, evaluated);
  }

  return result;
}
