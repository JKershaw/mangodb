/**
 * Helpers for building the server's aggregation stage error messages.
 */
import { MongoServerError, UnsafeRegexError } from '../errors.ts';
import { getBSONTypeName } from './helpers.ts';
import { isPlainObject, setOwn } from '../document-utils.ts';
import { isObjectIdLike } from '../bson-types.ts';

export { isPlainObject };

/**
 * Render a value the way the server's BSONObj/BSONElement toString does, as
 * used in parse errors: `{ a: 1, b: "x" }`, `[ 1, 2 ]`.
 */
export function formatBson(value: unknown): string {
  if (value === undefined) return 'undefined';
  if (value === null) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (value instanceof Date) return `new Date(${value.getTime()})`;
  if (isObjectIdLike(value)) return `ObjectId('${value.toHexString()}')`;
  if (Array.isArray(value)) {
    return value.length === 0 ? '[]' : `[ ${value.map(formatBson).join(', ')} ]`;
  }
  const entries = Object.entries(value as Record<string, unknown>);
  if (entries.length === 0) return '{}';
  return `{ ${entries.map(([k, v]) => `${k}: ${formatBson(v)}`).join(', ')} }`;
}

/**
 * Render a value the way the server's Value/Document toString does, as used
 * in run-time errors: `{a: 1}`, `[1, 2]`, `"x"`, `MISSING`.
 */
export function formatValue(value: unknown): string {
  if (value === undefined) return 'MISSING';
  if (value === null) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (value instanceof Date) return value.toISOString();
  if (isObjectIdLike(value)) return `ObjectId('${value.toHexString()}')`;
  if (Array.isArray(value)) return `[${value.map(formatValue).join(', ')}]`;
  const entries = Object.entries(value as Record<string, unknown>);
  return `{${entries.map(([k, v]) => `${k}: ${formatValue(v)}`).join(', ')}}`;
}

/** The server's message for an empty field path (code 40352). */
export const EMPTY_FIELD_PATH = 'FieldPath cannot be constructed with empty string';

/** BSON type name as the server prints it in error messages. */
export function typeName(value: unknown): string {
  return getBSONTypeName(value);
}

/** Set on errors whose message is already in the server's final form. */
const FINAL = Symbol('mangodb.finalStageError');
/** Set on expression errors the server raises while parsing the pipeline. */
const PARSE_PHASE = Symbol.for('mangodb.expressionParseError');

/** Mark an error as already carrying the server's final message. */
export function finalError<T extends Error>(err: T): T {
  (err as unknown as Record<symbol, boolean>)[FINAL] = true;
  return err;
}

/** Whether an error already carries the server's final message (see `finalError`). */
export function isFinal(err: unknown): boolean {
  return (err as Record<symbol, unknown> | null)?.[FINAL] === true;
}

/** An error raised by a stage itself, in the server's final form. */
export function stageError(message: string, code: number, codeName?: string): MongoServerError {
  return finalError(new MongoServerError(message, code, codeName));
}

/**
 * An expression error the server raises while parsing the pipeline (bad
 * arguments, unknown operators), as opposed to while evaluating a document.
 * Operators can throw this to get the parse-time prefix in the cursor.
 */
export function expressionParseError(
  message: string,
  code: number,
  codeName?: string
): MongoServerError {
  const err = new MongoServerError(message, code, codeName);
  (err as unknown as Record<symbol, boolean>)[PARSE_PHASE] = true;
  return err;
}

/** The server's error for an operator name no expression has (168). */
export function unknownOperatorError(op: string): MongoServerError {
  return expressionParseError(`Unrecognized expression '${op}'`, 168, 'InvalidPipelineOperator');
}

/** The server's error for an unknown operator in a `$project` field position (31325). */
export function unknownProjectionExpressionError(op: string): MongoServerError {
  return expressionParseError(`Unknown expression ${op}`, 31325);
}

/**
 * Assertion ids the server raises while parsing expressions or stages. Each
 * Location code is a single server assertion, so its phase is fixed.
 *
 * Only for operators that have not moved to a parse function yet: a migrated operator, the
 * expression walk and `unknownOperatorError` throw `expressionParseError`, which marks the
 * phase itself. Do not add to this list; delete an operator's codes when it migrates (MAN-88).
 */
const PARSE_CODES = new Set([
  15952, // unknown group operator
  15983, // an expression specification must contain exactly one field
  16020, // Expression $op takes exactly N arguments
  16410, // FieldPath field names may not start with '$'
  16411, // FieldPath field names may not contain '.'
  17045, // $setEquals argument count
  3041701,
  3041702, // $getField
  4161100,
  4161101,
  4161102,
  4161103,
  4161106,
  4161107,
  4161108,
  4161109, // $setField
  5787801,
  5787900,
  5787901,
  5787906,
  5787907, // $firstN/$lastN/$minN/$maxN
]);

/** FailedToParse (9) is raised in both phases; these are the parse-time texts. */
const PARSE_TIME_FAILED_TO_PARSE = [
  /^Missing '[^']+' parameter to \$/,
  / found an unknown argument: /,
  / expects an object of named arguments but found: /,
];

function isParseTime(err: MongoServerError): boolean {
  if ((err as unknown as Record<symbol, unknown>)[PARSE_PHASE] === true) return true;
  if (PARSE_CODES.has(err.code)) return true;
  return err.code === 9 && PARSE_TIME_FAILED_TO_PARSE.some((re) => re.test(err.message));
}

/** Stages whose expression parse errors the server prefixes with "Invalid <stage>". */
const PREFIXED_PARSE_STAGES = new Set(['$project', '$addFields', '$set']);

function runtimeMessage(namespace: string | undefined, message: string): string {
  return namespace === undefined
    ? message
    : `Executor error during aggregate command on namespace: ${namespace} :: caused by :: ${message}`;
}

/**
 * A failure raised while executing (not parsing) a pipeline. The server
 * prefixes these with the aggregate command's namespace; when the namespace
 * is not known the bare message is used.
 */
export function executorError(
  namespace: string | undefined,
  message: string,
  code: number,
  codeName?: string
): MongoServerError {
  return stageError(runtimeMessage(namespace, message), code, codeName);
}

/**
 * Give an error escaping a stage the server's prefix:
 * - errors already in final form (stage errors, wrapped sub-pipeline errors)
 *   and non-server errors pass through unchanged;
 * - parse-time expression errors get "Invalid <stage> :: caused by :: " in
 *   $project/$addFields/$set, and no prefix elsewhere;
 * - everything else is a run-time failure and gets
 *   "Executor error during aggregate command on namespace: <ns> :: caused by :: ".
 * In $match only $expr is evaluated per document; other filter errors are
 * query parse errors.
 */
export function wrapStageError(
  err: unknown,
  stage: string,
  namespace: string | undefined,
  stageSpec?: unknown
): unknown {
  // MangoDB's own refusal is not a server error to reword: wrapping it would also lose its class.
  if (err instanceof UnsafeRegexError) return err;
  if (!(err instanceof MongoServerError) || isFinal(err)) return err;
  if (stage === '$match' && !containsKey(stageSpec, '$expr')) return finalError(err);
  if (isParseTime(err)) {
    if (!PREFIXED_PARSE_STAGES.has(stage)) return finalError(err);
    return stageError(`Invalid ${stage} :: caused by :: ${err.message}`, err.code, err.codeName);
  }
  return stageError(runtimeMessage(namespace, err.message), err.code, err.codeName);
}

function containsKey(value: unknown, key: string): boolean {
  if (Array.isArray(value)) return value.some((v) => containsKey(v, key));
  if (typeof value !== 'object' || value === null) return false;
  return Object.entries(value).some(([k, v]) => k === key || containsKey(v, key));
}

const WHOLE_DOCUMENT = '\0';

/** Collect the field paths an expression reads (excluding `$$` variables). */
function collectFieldPaths(expr: unknown, out: string[]): void {
  if (typeof expr === 'string') {
    if (/^\$\$(ROOT|CURRENT)(\.|$)/.test(expr)) out.push(WHOLE_DOCUMENT);
    else if (expr.startsWith('$') && !expr.startsWith('$$')) out.push(expr.slice(1));
    return;
  }
  if (Array.isArray(expr)) {
    for (const item of expr) collectFieldPaths(item, out);
    return;
  }
  if (isPlainObject(expr)) {
    for (const [key, value] of Object.entries(expr)) {
      if (key === '$literal') continue;
      collectFieldPaths(value, out);
    }
  }
}

function projectPaths(doc: Record<string, unknown>, paths: string[][]): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(doc)) {
    const matching = paths.filter((p) => p[0] === key);
    if (matching.length === 0) continue;
    if (matching.some((p) => p.length === 1) || !isPlainObject(value)) {
      if (matching.some((p) => p.length === 1)) setOwn(result, key, value);
      continue;
    }
    setOwn(
      result,
      key,
      projectPaths(
        value,
        matching.map((p) => p.slice(1))
      )
    );
  }
  return result;
}

/**
 * The "Input document" the server prints in run-time errors: the input
 * document reduced to the fields the expression depends on.
 */
export function dependencyDocument(expr: unknown, doc: Record<string, unknown>): string {
  const paths: string[] = [];
  collectFieldPaths(expr, paths);
  if (paths.includes(WHOLE_DOCUMENT)) return formatValue(doc);
  return formatValue(
    projectPaths(
      doc,
      paths.map((p) => p.split('.'))
    )
  );
}
