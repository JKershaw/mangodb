/**
 * The expression walk: parse an expression the way the server does when it receives the
 * command, without a document (MAN-88; the contract is at the top of `operators/index.ts`).
 *
 * It descends into every child of every operator, taken or not, carrying the set of
 * variable names in scope, and raises the first malformed thing: an unknown operator, a bad
 * field path or variable name, an undefined variable, a bad object literal, and whatever an
 * operator's own parse function refuses. `$literal` and BSON values are data.
 *
 * An operator with a parse function (`parsers`) is walked through its operands; every
 * operator has one (MAN-97). One without, which a new operator would be until its function is
 * written, is descended into leniently: its strings, arrays and operator objects are checked,
 * but the keys of a plain object are not, since its arguments may be named parameters and not
 * expressions. Its own argument checks would then stay per-document.
 *
 * Every error raised here is a parse-phase error (`expressionParseError`), so a stage gives
 * it the `Invalid <stage> :: caused by ::` prefix and `$expr` raises it bare.
 */
import { isLeafValue } from '../bson-types.ts';
import { markPrepared } from '../parse-tripwire.ts';
import { operators, parsers } from './operators/index.ts';
import { operandsOf, checkVariableName } from './operand.ts';
import {
  EMPTY_FIELD_PATH,
  expressionParseError,
  formatBson,
  unknownOperatorError,
  unknownProjectionExpressionError,
} from './stage-errors.ts';

/** The variable names an expression may read. */
export type Scope = ReadonlySet<string>;

/**
 * What an expression in `$expr`, `$project`, `$addFields` or `$set` may read at the top:
 * the variables the server defines for every stage. `$$DESCEND`, `$$PRUNE` and `$$KEEP`
 * exist only in `$redact`. `CLUSTER_TIME` is defined here and refused when it is evaluated
 * (`evaluateExpression`), as before.
 */
export const EXPRESSION_SCOPE: Scope = new Set([
  'ROOT',
  'CURRENT',
  'NOW',
  'REMOVE',
  'CLUSTER_TIME',
]);

const GET_FIELD_HINT =
  "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: ";

function isDocument(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === 'object' && value !== null && !Array.isArray(value) && !isLeafValue(value)
  );
}

/** The segments of a field path (the part after `$` or `$$name.`). */
function checkPathSegments(path: string): void {
  if (path === '' || path.endsWith('.')) {
    throw expressionParseError("FieldPath must not end with a '.'.", 40353);
  }
  for (const segment of path.split('.')) {
    if (segment === '') {
      throw expressionParseError(
        `${GET_FIELD_HINT}FieldPath field names may not be empty strings.`,
        15998
      );
    }
    if (segment.startsWith('$')) {
      throw expressionParseError(
        `${GET_FIELD_HINT}FieldPath field names may not start with '$', given '${segment}'.`,
        16410
      );
    }
  }
}

/**
 * A field name in a position that takes a path without a `$` (a `$sort` key, a `$densify`
 * partition field): not empty, not ending in `.`, no empty or `$`-prefixed segment.
 */
export function checkFieldName(path: string): void {
  if (path === '') throw expressionParseError(EMPTY_FIELD_PATH, 40352);
  checkPathSegments(path);
}

/** `'$a.b'`, without its `$`. */
function checkFieldPath(path: string): void {
  if (path === '') throw expressionParseError("'$' by itself is not a valid FieldPath", 16872);
  checkPathSegments(path);
}

/** `'$$name.a.b'`, without its `$$`: the name's syntax, then that it is in scope, then the path. */
function checkVariable(reference: string, scope: Scope): void {
  const dot = reference.indexOf('.');
  const name = dot === -1 ? reference : reference.slice(0, dot);
  checkVariableName(name, 'read');
  if (!scope.has(name)) {
    throw expressionParseError(`Use of undefined variable: ${name}`, 17276);
  }
  if (dot !== -1) checkPathSegments(reference.slice(dot + 1));
}

/**
 * Walk an expression. `strict` is whether a plain object is an object literal whose keys
 * must be field names (an operand of an operator with a parse function); a lenient walk leaves its keys.
 */
function walk(expr: unknown, scope: Scope, strict: boolean): void {
  if (typeof expr === 'string') {
    if (expr.startsWith('$$')) checkVariable(expr.slice(2), scope);
    else if (expr.startsWith('$')) checkFieldPath(expr.slice(1));
    return;
  }
  if (Array.isArray(expr)) {
    markPrepared(expr);
    for (const item of expr) walk(item, scope, strict);
    return;
  }
  if (!isDocument(expr)) return;
  markPrepared(expr);

  const keys = Object.keys(expr);
  if (keys.length > 0 && keys[0].startsWith('$') && (keys.length === 1 || strict)) {
    if (keys.length > 1) {
      throw expressionParseError(
        `An object representing an expression must have exactly one field: ${formatBson(expr)}`,
        15983
      );
    }
    walkOperator(keys[0], expr[keys[0]], scope);
    return;
  }
  for (const key of keys) {
    if (strict) {
      if (key.startsWith('$')) {
        throw expressionParseError(
          `${GET_FIELD_HINT}FieldPath field names may not start with '$', given '${key}'.`,
          16410
        );
      }
      if (key.includes('.')) {
        throw expressionParseError(
          `${GET_FIELD_HINT}FieldPath field names may not contain '.', given '${key}'.`,
          16412
        );
      }
    }
    walk(expr[key], scope, strict);
  }
}

function walkOperator(op: string, args: unknown, scope: Scope): void {
  if (op === '$literal') return;
  if (!(op in operators)) {
    throw unknownOperatorError(op);
  }
  const parse = parsers[op];
  if (parse === undefined) {
    walk(args, scope, false);
    return;
  }
  const operands = operandsOf(parse(args));
  for (const child of operands) {
    walk(child.expr, child.binds.length === 0 ? scope : new Set([...scope, ...child.binds]), true);
  }
  // A rule on an operand that the server applies after the whole operator is parsed.
  for (const child of operands) child.check?.(child.expr);
}

/** Parse an expression in an operand position (`$expr`). */
export function prepareExpression(expr: unknown, scope: Scope = EXPRESSION_SCOPE): void {
  walk(expr, scope, true);
}

/**
 * Parse the expressions of a `$project`, `$addFields` or `$set` specification. A value that
 * is an object is a nested specification unless it names an operator, and the two stages
 * read a malformed one differently (probed: `$addFields` 40181 and 40183, `$project`
 * 16410 and, for an unknown operator, 31325); anything else is an expression.
 */
export function prepareStageExpressions(
  stage: '$project' | '$addFields' | '$set',
  spec: unknown,
  scope: Scope = EXPRESSION_SCOPE
): void {
  if (!isDocument(spec)) return; // the stage's own shape errors are the stage's
  for (const value of Object.values(spec)) walkField(stage, spec, value, scope);
}

function walkField(
  stage: '$project' | '$addFields' | '$set',
  root: Record<string, unknown>,
  value: unknown,
  scope: Scope
): void {
  if (!isDocument(value)) {
    walk(value, scope, true);
    return;
  }
  markPrepared(value);
  const keys = Object.keys(value);
  const dollar = keys.find((k) => k.startsWith('$'));
  if (dollar !== undefined) {
    if (keys.length > 1) {
      throw stage === '$project'
        ? expressionParseError(
            `${GET_FIELD_HINT}FieldPath field names may not start with '$', given '${dollar}'.`,
            16410
          )
        : expressionParseError(
            `an expression specification must contain exactly one field, the name of the expression. Found ${keys.length} fields in ${formatBson(value)}, while parsing object ${formatBson(root)}`,
            40181
          );
    }
    if (stage === '$project' && dollar !== '$literal' && !(dollar in operators)) {
      throw unknownProjectionExpressionError(dollar);
    }
    walk(value, scope, true);
    return;
  }
  for (const key of keys) {
    if (stage !== '$project' && key.includes('.')) {
      throw expressionParseError(
        `cannot use dotted field name '${key}' in a sub object: ${formatBson(root)}`,
        40183
      );
    }
    walkField(stage, root, value[key], scope);
  }
}
