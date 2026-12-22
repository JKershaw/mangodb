/**
 * The arguments of the stages that no operator or filter owns, parsed without a document
 * (MAN-95, piece 10 of MAN-47).
 *
 * The server parses every stage of a pipeline, and of every pipeline nested in it, before it
 * runs the first. A function here is the one definition of what a stage's argument may be: the
 * stage calls it when it runs (so an update pipeline and a sub-cursor are covered), and
 * `prepareStages` in `cursor.ts` calls it at the command, whether or not a document would
 * reach the stage. Each takes the argument as written and returns what the stage reads, or
 * raises the server's error. Probed on mongod 8.2.4; CI's mongo:8.3 is the oracle.
 *
 * These raise `stageError`: their messages are final, with no stage prefix.
 */
import { isDoubleLike, isInt32Like, isLeafValue, isLongLike } from '../bson-types.ts';
import { checkFieldName } from './parse.ts';
import { isValidTimeUnit } from './date-utils.ts';
import { formatBson, isPlainObject, stageError, typeName } from './stage-errors.ts';

/** A sort direction as the server reads it: a number that truncates to 1 or -1. */
function sortDirection(value: unknown): number | undefined {
  if (typeof value === 'number') return Math.trunc(value);
  if (isInt32Like(value) || isDoubleLike(value)) return Math.trunc(Number(value.valueOf()));
  if (isLongLike(value)) return value.toNumber();
  return undefined;
}

/**
 * A `$sort` specification (and the `sortBy` of `$setWindowFields` and `$fill`): an object of
 * field paths, each 1, -1 or `{$meta: <name>}`.
 */
export function parseSortSpec(spec: unknown): void {
  if (!isPlainObject(spec)) {
    throw stageError('the $sort key specification must be an object', 15973);
  }
  const keys = Object.keys(spec);
  if (keys.length === 0) {
    throw stageError('$sort stage must have at least one sort key', 15976);
  }
  for (const key of keys) {
    checkFieldName(key);
    const value = spec[key];
    const direction = sortDirection(value);
    if (direction !== undefined) {
      if (direction !== 1 && direction !== -1) {
        throw stageError(
          '$sort key ordering must be 1 (for ascending) or -1 (for descending)',
          15975
        );
      }
    } else if (isPlainObject(value)) {
      const first = Object.keys(value)[0];
      if (first !== '$meta') {
        throw stageError('$meta is the only expression supported by $sort right now', 17312);
      }
      if (typeof value.$meta !== 'string' || Object.keys(value).length !== 1) {
        throw stageError(`Illegal $meta sort: $meta: ${formatBson(value.$meta)}`, 31138);
      }
    } else {
      throw stageError(`Illegal key in $sort specification: ${key}: ${formatBson(value)}`, 15974);
    }
  }
}

/**
 * The elements of a `partitionByFields` array (`$densify`, `$fill`): each a string, and a
 * field name without a `$`. The array itself is checked by the stage, which names its own type.
 */
export function checkPartitionByFields(
  stage: '$densify' | '$fill',
  fields: unknown[] | undefined
): void {
  fields?.forEach((field, i) => {
    if (typeof field !== 'string') {
      throw stageError(
        `BSON field '${stage}.partitionByFields.${i}' is the wrong type '${typeName(field)}', expected type 'string'`,
        14
      );
    }
    checkFieldName(field);
  });
}

/** `$replaceRoot`: `{newRoot: <expression>}`. Returns the expression. */
export function parseReplaceRootSpec(spec: unknown): unknown {
  if (!isPlainObject(spec)) {
    throw stageError(
      `expected an object as specification for $replaceRoot stage, got ${typeName(spec)}`,
      40229
    );
  }
  for (const key of Object.keys(spec)) {
    if (key !== 'newRoot') {
      throw stageError(
        `BSON field '$replaceRoot.${key}' is an unknown field.`,
        40415,
        'IDLUnknownField'
      );
    }
  }
  if (!('newRoot' in spec)) {
    throw stageError(
      "BSON field '$replaceRoot.newRoot' is missing but a required field",
      40414,
      'IDLFailedToParse'
    );
  }
  return spec.newRoot;
}

/** `$sortByCount`: a `$`-prefixed path or an expression object. Returns the expression. */
export function parseSortByCountSpec(spec: unknown): unknown {
  if (typeof spec === 'string') {
    if (!spec.startsWith('$')) {
      throw stageError(
        'the sortByCount field must be defined as a $-prefixed path or an expression inside an object',
        40148
      );
    }
    return spec;
  }
  if (typeof spec === 'object' && spec !== null && !Array.isArray(spec) && !isLeafValue(spec)) {
    if (!Object.keys(spec)[0]?.startsWith('$')) {
      throw stageError(
        'the sortByCount field must be defined as a $-prefixed path or an expression inside an object',
        40147
      );
    }
    return spec;
  }
  throw stageError('the sortByCount field must be specified as a string or as an object', 40149);
}

/** A nested pipeline is an array of objects. */
export function checkPipelineArray(pipeline: unknown): asserts pipeline is unknown[] {
  if (!Array.isArray(pipeline)) {
    throw stageError('A pipeline must be an array of objects', 14);
  }
  if (pipeline.some((stage) => !isPlainObject(stage))) {
    throw stageError("Each element of the 'pipeline' array must be an object", 14);
  }
}

const WINDOW_KEYS = new Set(['documents', 'range', 'unit']);

/** A window bound as a number for the ordering check: `current` is 0, `unbounded` is infinite. */
function boundValue(bound: unknown, unbounded: number): number {
  if (bound === 'unbounded') return unbounded;
  return bound === 'current' ? 0 : (bound as number);
}

/**
 * The `window` of a `$setWindowFields` output field: `{documents: [lo, hi]}` or
 * `{range: [lo, hi], unit?}`, each bound a number, `'current'` or `'unbounded'`. A range needs
 * a `sortBy` of exactly one field.
 */
export function parseWindowBounds(window: unknown, sortBy: unknown): void {
  const failed = (message: string, code = 9) => stageError(message, code);
  if (!isPlainObject(window)) throw failed("'window' field must be an object");
  if (Object.keys(window).some((key) => !WINDOW_KEYS.has(key))) {
    throw failed(
      "'window' field can only contain 'documents' as the only argument or 'range' with an optional 'unit' field"
    );
  }
  const { documents, range, unit } = window;
  if (documents !== undefined && range !== undefined) {
    throw failed("Window bounds can specify either 'documents' or 'unit', not both.");
  }
  if (documents !== undefined && unit !== undefined) {
    throw failed("Window bounds can only specify 'unit' with range-based bounds.");
  }
  const key = documents !== undefined ? 'documents' : range !== undefined ? 'range' : undefined;
  if (key === undefined) return;
  const bounds = window[key];
  if (!Array.isArray(bounds) || bounds.length !== 2) {
    throw failed(`Window bounds must be a 2-element array: ${key}: ${formatBson(bounds)}`);
  }
  for (const bound of bounds) {
    if (bound !== 'unbounded' && bound !== 'current' && typeof bound !== 'number') {
      throw failed("Window bounds must be 'unbounded', 'current', or a number.");
    }
    if (key === 'documents' && typeof bound === 'number' && !Number.isInteger(bound)) {
      throw failed('Numeric document-based bounds must be an integer');
    }
  }
  const lower = boundValue(bounds[0], -Infinity);
  const upper = boundValue(bounds[1], Infinity);
  if (lower > upper) {
    throw failed(`Lower bound must not exceed upper bound: [${lower}, ${upper}]`, 5339900);
  }
  if (key === 'range') {
    if (unit !== undefined && (typeof unit !== 'string' || !isValidTimeUnit(unit))) {
      throw failed(
        `unknown time unit value: ${typeof unit === 'string' ? unit : formatBson(unit)}`
      );
    }
    if (!isPlainObject(sortBy) || Object.keys(sortBy).length !== 1) {
      throw failed('Range-based bounds require sortBy a single field', 5339902);
    }
  }
}
