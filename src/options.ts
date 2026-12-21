/**
 * The options each collection method honours, and the checks that keep every other option
 * from being silently ignored (MAN-74, finding-86f19d93).
 *
 * `HONOURED_OPTIONS` is the one declaration: each method calls `validateOptions` with its
 * own entry, and docs/COMPATIBILITY.md is checked against this map. An option that is in
 * neither the method's list nor `NO_EFFECT_OPTIONS` throws `UnsupportedOptionError`.
 */
import { MongoServerError, UnsupportedOptionError } from './errors.ts';
import { plannerErrorMessage, type PlannerQueryDescription } from './utils.ts';

/**
 * Options each method honours (the method acts on them). Bulk operations are keyed
 * `bulkWrite.<operation>`; the fields that are the operation itself (`filter`, `update`,
 * `replacement`, `document`) are not options and are listed in `BULK_OPERATION_FIELDS`.
 */
export const HONOURED_OPTIONS = {
  insertOne: [],
  insertMany: ['ordered'],
  find: ['projection', 'sort', 'skip', 'limit', 'hint'],
  findOne: ['projection', 'sort', 'skip', 'limit', 'hint'],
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

// ==================== countDocuments skip and limit ====================

/**
 * `countDocuments` runs `[$match, $skip, $limit, $group]` on the server, so the pipeline's
 * own checks apply (probed on mongod 8.2.4 through the driver): a non-number is dropped by
 * the driver, `limit: 0` is "the limit must be positive", and a negative or fractional
 * value is the stage's own error.
 */
export function countWindow(options: { skip?: unknown; limit?: unknown } | undefined): {
  skip: number | undefined;
  limit: number | undefined;
} {
  const skip = typeof options?.skip === 'number' ? options.skip : undefined;
  const limit = typeof options?.limit === 'number' ? options.limit : undefined;
  if (skip !== undefined) {
    if (!Number.isInteger(skip)) {
      throw new MongoServerError(
        `invalid argument to $skip stage: Expected an integer: $skip: ${skip}`,
        5107200
      );
    }
    if (skip < 0) {
      throw new MongoServerError(
        `invalid argument to $skip stage: Expected a non-negative number in: $skip: ${skip}`,
        5107200
      );
    }
  }
  if (limit !== undefined) {
    if (!Number.isInteger(limit)) {
      throw new MongoServerError(
        `invalid argument to $limit stage: Expected an integer: $limit: ${limit}`,
        5107201
      );
    }
    if (limit < 0) {
      throw new MongoServerError(
        `invalid argument to $limit stage: Expected a non-negative number in: $limit: ${limit}`,
        5107201
      );
    }
    if (limit === 0) throw new MongoServerError('the limit must be positive', 15958);
  }
  return { skip, limit };
}
