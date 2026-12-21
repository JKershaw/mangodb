/**
 * The options each collection method honours, and the checks that keep every other option
 * from being silently ignored (MAN-74, finding-86f19d93).
 *
 * `HONOURED_OPTIONS` is the one declaration: each method calls `validateOptions` with its
 * own entry, and docs/COMPATIBILITY.md is checked against this map. An option that is in
 * neither the method's list nor `NO_EFFECT_OPTIONS` throws `UnsupportedOptionError`.
 */
import { MongoInvalidArgumentError, MongoServerError, UnsupportedOptionError } from './errors.ts';
import { plannerErrorMessage, formatServerNumber, type PlannerQueryDescription } from './utils.ts';

/**
 * Options each method honours (the method acts on them). Bulk operations are keyed
 * `bulkWrite.<operation>`; the fields that are the operation itself (`filter`, `update`,
 * `replacement`, `document`) are not options and are listed in `BULK_OPERATION_FIELDS`.
 */
export const HONOURED_OPTIONS = {
  insertOne: [],
  insertMany: ['ordered'],
  find: ['projection', 'sort', 'skip', 'limit', 'hint'],
  findOne: ['projection', 'sort', 'skip', 'hint'],
  aggregate: ['hint'],
  countDocuments: ['skip', 'limit', 'hint'],
  estimatedDocumentCount: [],
  distinct: ['hint'],
  deleteOne: ['hint'],
  deleteMany: ['hint'],
  updateOne: ['upsert', 'arrayFilters', 'hint'],
  updateMany: ['upsert', 'arrayFilters', 'hint'],
  replaceOne: ['upsert', 'hint'],
  findOneAndUpdate: ['upsert', 'arrayFilters', 'hint', 'sort', 'projection', 'returnDocument'],
  findOneAndReplace: ['upsert', 'hint', 'sort', 'projection', 'returnDocument'],
  findOneAndDelete: ['hint', 'sort', 'projection'],
  bulkWrite: ['ordered'],
  'bulkWrite.insertOne': [],
  'bulkWrite.updateOne': ['upsert', 'arrayFilters', 'hint'],
  'bulkWrite.updateMany': ['upsert', 'arrayFilters', 'hint'],
  'bulkWrite.replaceOne': ['upsert', 'hint'],
  'bulkWrite.deleteOne': ['hint'],
  'bulkWrite.deleteMany': ['hint'],
} as const satisfies Record<string, readonly string[]>;

export type OptionedMethod = keyof typeof HONOURED_OPTIONS;

/** The fields of a bulk operation that are the operation, not options. */
export const BULK_OPERATION_FIELDS = {
  'bulkWrite.insertOne': ['document'],
  'bulkWrite.updateOne': ['filter', 'update'],
  'bulkWrite.updateMany': ['filter', 'update'],
  'bulkWrite.replaceOne': ['filter', 'replacement'],
  'bulkWrite.deleteOne': ['filter'],
  'bulkWrite.deleteMany': ['filter'],
} as const;

/**
 * Options one method accepts without effect, because the server does too. `findOne` always
 * returns one document: mongod ignores any `limit` it is given (0, 5, -3, NaN, a string; probed
 * on 8.2.4), where `find` and `countDocuments` honour it, so it cannot be a global option.
 */
export const METHOD_NO_EFFECT_OPTIONS = {
  findOne: ['limit'],
} as const satisfies Partial<Record<OptionedMethod, readonly string[]>>;

/**
 * Accepted by every method and without effect: none can change what a single-process file
 * store returns. `session` is accepted only as `undefined` (any undefined value is), and
 * `readConcern` only for the levels a single store satisfies trivially (see `checkNoEffect`).
 */
export const NO_EFFECT_OPTIONS = [
  'writeConcern',
  'readConcern',
  'readPreference',
  'maxTimeMS',
  'timeoutMS',
  'comment',
  'batchSize',
  'allowDiskUse',
  'noCursorTimeout',
  'w',
  'j',
  'wtimeout',
] as const;

const NO_EFFECT = new Set<string>(NO_EFFECT_OPTIONS);

/** Read concern levels that a single process with one copy of the data satisfies by default. */
const TRIVIAL_READ_CONCERN_LEVELS = new Set(['local', 'available', 'majority', 'linearizable']);

function readConcernHasNoEffect(value: unknown): boolean {
  if (value === null || typeof value !== 'object') return false;
  const level = (value as { level?: unknown }).level;
  return (
    level === undefined || (typeof level === 'string' && TRIVIAL_READ_CONCERN_LEVELS.has(level))
  );
}

/**
 * Throw `UnsupportedOptionError` for the first option of `options` that `method` does not
 * honour and that has no effect to accept. An option set to `undefined` is absent, as for
 * the driver, so `{ hint: undefined }` and `{ session: undefined }` pass.
 */
export function validateOptions(
  method: OptionedMethod,
  options: unknown,
  label: string = method
): void {
  if (options === undefined || options === null || typeof options !== 'object') return;
  const honoured = HONOURED_OPTIONS[method] as readonly string[];
  const payload = ((BULK_OPERATION_FIELDS as Record<string, readonly string[]>)[method] ??
    []) as readonly string[];
  for (const [name, value] of Object.entries(options)) {
    if (value === undefined) continue;
    if (honoured.includes(name) || payload.includes(name)) continue;
    if (
      (
        (METHOD_NO_EFFECT_OPTIONS as Partial<Record<string, readonly string[]>>)[method] ?? []
      ).includes(name)
    ) {
      continue;
    }
    if (name === 'readConcern' && readConcernHasNoEffect(value)) continue;
    if (NO_EFFECT.has(name) && name !== 'readConcern') continue;
    throw new UnsupportedOptionError(label, name);
  }
}

// ==================== hint ====================

/** An index name or a key pattern. */
export type HintSpec = string | Record<string, unknown>;

/**
 * The hint to check against the collection's indexes, or null when there is nothing to
 * check: absent, empty (the server accepts `''` and `{}`), or `$natural` (always valid).
 * A hint that is neither a string nor an object is the server's code 9.
 */
export function hintToCheck(hint: unknown): HintSpec | null {
  if (hint === undefined) return null;
  if (typeof hint === 'string') return hint === '' ? null : hint;
  if (hint === null || typeof hint !== 'object' || Array.isArray(hint)) {
    throw new MongoServerError('Hint must be a string or an object', 9);
  }
  const spec = hint as Record<string, unknown>;
  if (Object.keys(spec).length === 0 || '$natural' in spec) return null;
  return spec;
}

/**
 * The server's error for a hint that names no index, in the planner's words. Every
 * hint-taking method and the cursor's `.hint()` raise it from here.
 */
export function badHintError(query: PlannerQueryDescription): MongoServerError {
  return new MongoServerError(
    plannerErrorMessage(query, 'hint provided does not correspond to an existing index'),
    2
  );
}

/**
 * What the planner prints for an aggregate's hint error. The server moves a leading
 * `$match`, then a `$sort`, then a `$limit` into the query it plans, and prints them
 * (probed on mongod 8.2.4): `Tree` is the match, `Sort` the sort, `limit=n` the limit. Later
 * stages that push a projection down (`$project`, `$group`) are not reproduced.
 */
export function aggregatePlannerQuery(
  stages: readonly object[]
): Omit<PlannerQueryDescription, 'namespace'> {
  const pipeline = stages as readonly Record<string, unknown>[];
  let i = 0;
  const match = pipeline[i]?.$match;
  if (match !== undefined) i++;
  const sort = pipeline[i]?.$sort;
  if (sort !== undefined) i++;
  const limit = pipeline[i]?.$limit;
  return {
    filter: (match as Record<string, unknown> | undefined) ?? {},
    sort: (sort as Record<string, unknown> | undefined) ?? null,
    limit: typeof limit === 'number' && limit > 0 ? limit : null,
    simpleCollation: true,
  };
}

// ==================== bulkWrite operations ====================

/**
 * The operation an entry of `bulkWrite` is, as the driver reads it: the first of the six
 * kinds the entry has. An entry with none (a misspelt `insertone`, `{}`) is the driver's
 * `MongoInvalidArgumentError`, thrown before anything runs; its text lists five kinds
 * though `replaceOne` is also accepted, and is kept word for word.
 */
export function bulkOperationKind(
  op: unknown
): 'insertOne' | 'updateOne' | 'updateMany' | 'replaceOne' | 'deleteOne' | 'deleteMany' {
  if (op !== null && typeof op === 'object') {
    for (const kind of [
      'insertOne',
      'updateOne',
      'updateMany',
      'replaceOne',
      'deleteOne',
      'deleteMany',
    ] as const) {
      if (kind in op) return kind;
    }
  }
  throw new MongoInvalidArgumentError(
    'bulkWrite only supports insertOne, updateOne, updateMany, deleteOne, deleteMany'
  );
}

// ==================== countDocuments skip and limit ====================

const TWO_POW_63 = 2 ** 63;

/**
 * The checks the server's `$skip` / `$limit` stage makes of its argument, in its order
 * (probed on mongod 8.2.4 through the driver): NaN, then a value that is not an int64
 * (infinities and anything at or beyond +-2^63), then a fraction, then a negative.
 */
function checkStageInteger(stage: '$skip' | '$limit', code: number, value: number): void {
  const prefix = `invalid argument to ${stage} stage: `;
  const shown = formatServerNumber(value);
  if (Number.isNaN(value)) {
    throw new MongoServerError(
      `${prefix}Expected an integer, but found NaN in: ${stage}: ${shown}`,
      code
    );
  }
  if (value >= TWO_POW_63 || value < -TWO_POW_63) {
    throw new MongoServerError(
      `${prefix}Cannot represent as a 64-bit integer: ${stage}: ${shown}`,
      code
    );
  }
  if (!Number.isInteger(value)) {
    throw new MongoServerError(`${prefix}Expected an integer: ${stage}: ${shown}`, code);
  }
  if (value < 0) {
    throw new MongoServerError(
      `${prefix}Expected a non-negative number in: ${stage}: ${shown}`,
      code
    );
  }
}

/**
 * `countDocuments` runs `[$match, $skip, $limit, $group]` on the server, so the pipeline's
 * own checks apply: a non-number is dropped by the driver, `limit: 0` is "the limit must be
 * positive", and any other value the stage cannot take is the stage's own error.
 */
export function countWindow(options: { skip?: unknown; limit?: unknown } | undefined): {
  skip: number | undefined;
  limit: number | undefined;
} {
  const skip = typeof options?.skip === 'number' ? options.skip : undefined;
  const limit = typeof options?.limit === 'number' ? options.limit : undefined;
  if (skip !== undefined) checkStageInteger('$skip', 5107200, skip);
  if (limit !== undefined) {
    checkStageInteger('$limit', 5107201, limit);
    if (limit === 0) throw new MongoServerError('the limit must be positive', 15958);
  }
  return { skip, limit };
}

/**
 * A `find` skip or limit as the server reads it: a double is truncated toward zero, NaN
 * is 0, and the value is held as an int64 (so infinities and huge values clamp).
 */
export function toInt64(value: number): number {
  if (Number.isNaN(value)) return 0;
  return Math.max(-TWO_POW_63, Math.min(Math.trunc(value), TWO_POW_63 - 1024));
}
