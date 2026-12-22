/**
 * Object operators - $getField, $setField, $mergeObjects. Each has a parse function (the
 * contract is at the top of `operators/index.ts`) that holds the argument checks the server
 * makes when it parses the command; the handler parses, then evaluates. What stays in the
 * handler needs a value: the type of `$getField`'s `field` and of an input document.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { assignOwn, setOwn } from '../../document-utils.ts';
import { MongoServerError } from '../../errors.ts';
import { expressionParseError } from '../stage-errors.ts';
import { constantOperand, namedArguments, operand, type Operand } from '../operand.ts';
import { formatValueForError, isPlainDocument } from './array.ts';
import { parseVariadic } from './arithmetic.ts';

/** An object whose single key is an operator, e.g. `{ $concat: [...] }`. */
function isOperatorExpression(value: unknown): boolean {
  const keys = Object.keys(namedArguments(value) ?? {});
  return keys.length > 0 && keys[0].startsWith('$');
}

export interface GetFieldParsed {
  field: Operand;
  input: Operand;
}

/**
 * `{$getField: <field>}` (the short form: the argument is the field, read from `$$CURRENT`)
 * or `{$getField: {field, input}}`. An object whose FIRST key starts with `$` is the short
 * form's expression. In the long form the server refuses an unknown name where it stands, then
 * a missing `field`, then a missing `input`: the input is not optional there (3041703).
 */
export function parseGetField(args: unknown): GetFieldParsed {
  const spec = namedArguments(args);
  if (spec === undefined || isOperatorExpression(args)) {
    return { field: operand(args), input: operand('$$CURRENT') };
  }
  const parsed: Record<string, Operand> = {};
  for (const [key, value] of Object.entries(spec)) {
    if (key !== 'field' && key !== 'input') {
      throw expressionParseError(`$getField found an unknown argument: ${key}`, 3041701);
    }
    if (value !== undefined) parsed[key] = operand(value);
  }
  if (parsed.field === undefined) {
    throw expressionParseError("$getField requires 'field' to be specified", 3041702);
  }
  if (parsed.input === undefined) {
    throw expressionParseError("$getField requires 'input' to be specified", 3041703);
  }
  return parsed as unknown as GetFieldParsed;
}

/**
 * $getField - Returns the value of a specified field from a document.
 *
 * Syntax:
 *   { $getField: { field: <fieldName>, input: <document> } } // both are required
 *   { $getField: <fieldName> } // uses $$CURRENT as input
 */
export function evalGetField(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): unknown {
  const { field, input } = parseGetField(args);

  // A plain string is the literal field name; anything else is evaluated
  // ("$someField", { $concat: [...] }, ...)
  const fieldName =
    typeof field.expr === 'string' && !field.expr.startsWith('$')
      ? field.expr
      : evaluate(field.expr, doc, vars);
  if (typeof fieldName !== 'string') {
    throw new MongoServerError(
      `$getField requires 'field' to evaluate to type String, but got ${getBSONTypeName(fieldName)}`,
      3041704
    );
  }

  // Evaluate input document
  const inputDoc = evaluate(input.expr, doc, vars);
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
 * The name `$setField`'s `field` stands for: a constant string, a plain one or `{$literal: s}`.
 * The server checks this once every operand is parsed, so an error inside another operand comes
 * first (the walk runs this as the operand's `check`, so a field path to a variable a binder defines
 * is refused at the command too; the handler runs it again before it uses the value). A field
 * path is 4161108,
 * any other expression (an object, an array, an operator but `$literal`) 4161106, and a
 * constant that is not a string 4161107.
 */
export function setFieldName(field: unknown): string {
  let name = field;
  if (typeof name === 'string' && name.startsWith('$')) {
    const shown = fieldPathDisplay(name);
    throw expressionParseError(
      `'${shown}' is a field path reference which is not allowed in this context. Did you mean {$literal: '${shown}'}?`,
      4161108
    );
  }
  if (Array.isArray(name) || namedArguments(name) !== undefined) {
    const literal = isOperatorExpression(name) && Object.keys(name as object)[0] === '$literal';
    if (!literal) {
      throw expressionParseError(
        "$setField requires 'field' to evaluate to a constant, but got a non-constant argument",
        4161106
      );
    }
    name = (name as Record<string, unknown>).$literal;
  }
  if (typeof name !== 'string') {
    throw expressionParseError(
      `$setField requires 'field' to evaluate to type String, but got ${getBSONTypeName(name)}`,
      4161107
    );
  }
  return name;
}

export interface SetFieldParsed {
  field: Operand;
  input: Operand;
  value: Operand;
}

/**
 * `{$setField: {field, input, value}}`, all three required. The server refuses a bad argument,
 * an unknown name where it stands, then a missing `field`, a missing `value` and a missing
 * `input`, in that order. `field` is also a constant (`setFieldName`), checked last.
 */
export function parseSetField(args: unknown): SetFieldParsed {
  const spec = namedArguments(args);
  if (spec === undefined) {
    throw expressionParseError('$setField only supports an object as its argument', 4161100);
  }
  const parsed: Record<string, Operand> = {};
  for (const [key, value] of Object.entries(spec)) {
    if (key !== 'field' && key !== 'input' && key !== 'value') {
      throw expressionParseError(`$setField found an unknown argument: ${key}`, 4161101);
    }
    // A `value` that is present but undefined is a value (it removes the field, as $$REMOVE).
    if (key === 'field') {
      if (value !== undefined) parsed.field = constantOperand(value, setFieldName);
    } else if (value !== undefined || key === 'value') {
      parsed[key] = operand(value);
    }
  }
  if (parsed.field === undefined) {
    throw expressionParseError("$setField requires 'field' to be specified", 4161102);
  }
  if (parsed.value === undefined) {
    throw expressionParseError("$setField requires 'value' to be specified", 4161103);
  }
  if (parsed.input === undefined) {
    throw expressionParseError("$setField requires 'input' to be specified", 4161109);
  }
  return parsed as unknown as SetFieldParsed;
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
  const spec = parseSetField(args);
  const fieldName = setFieldName(spec.field.expr);

  // Evaluate input document
  const inputDoc = evaluate(spec.input.expr, doc, vars);
  if (inputDoc === null || inputDoc === undefined) {
    return null;
  }
  if (!isPlainDocument(inputDoc)) {
    throw new MongoServerError("$setField requires 'input' to evaluate to type Object", 4161105);
  }

  // Evaluate value
  const value = evaluate(spec.value.expr, doc, vars);

  // Create a shallow copy of the input document
  const result = { ...inputDoc };

  // Check for $$REMOVE
  if (
    value === vars?.['REMOVE'] ||
    (typeof spec.value.expr === 'string' && spec.value.expr === '$$REMOVE')
  ) {
    delete result[fieldName];
  } else {
    setOwn(result, fieldName, value);
  }

  return result;
}
/** `{$mergeObjects: [a, b, ...]}` or `{$mergeObjects: a}`: any number of arguments, no checks. */
export const parseMergeObjects = parseVariadic;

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
  const result: Record<string, unknown> = {};

  for (const docExpr of parseMergeObjects(args).values) {
    const evaluated = evaluate(docExpr.expr, doc, vars);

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
