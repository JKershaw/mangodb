/**
 * The collection size warning (MAN-45): one process warning, once per
 * collection file per process, when a collection reaches the size MangoDB is
 * documented for.
 *
 * This module owns the whole rule: the threshold, the options that silence
 * it, the process-wide "already warned" set and the text. `MangoCollection`
 * only reports what it saw (`noteCollectionSize`) at the places it already
 * reads or writes the file, so the check costs one integer compare and adds
 * no I/O.
 *
 * The key is `fileLockKey(path)`, the same identity the write lock uses, so
 * two handles, two clients and the handles `$merge`/`rename()` build share
 * one warning. Its limit carries over: a symlinked alias of the data folder is
 * a different key and warns separately.
 */

import { MongoInvalidArgumentError } from './errors.ts';

/**
 * Live documents in one collection at which the warning fires. README,
 * docs/COMPATIBILITY.md and docs/TROUBLESHOOTING.md all say "10,000"; a test
 * pins this figure so changing it sends you to those pages.
 */
export const COLLECTION_SIZE_WARNING_THRESHOLD = 10_000;

/** The `code` of the process warning, for `process.on('warning')` filters. */
export const COLLECTION_SIZE_WARNING_CODE = 'MANGODB_COLLECTION_SIZE';

/** Options of `new MangoClient(dataDir, options)`. */
export interface MangoClientOptions {
  /**
   * Emit a process warning once per collection per process when a collection
   * reaches 10,000 documents. Default `true`; `false` silences it.
   */
  warnOnCollectionSize?: boolean;
}

/**
 * Check `options` and return whether the warning is on. An unknown key or a
 * non-boolean value throws: a misspelt option that quietly left the warning
 * on is the bug this option exists to prevent (MAN-74: options are honoured
 * or refused).
 */
export function resolveWarnOnCollectionSize(options: unknown): boolean {
  if (options === undefined) return true;
  if (options === null || typeof options !== 'object' || Array.isArray(options)) {
    throw new MongoInvalidArgumentError('MangoDB options must be an object');
  }
  for (const key of Object.keys(options)) {
    if (key !== 'warnOnCollectionSize') {
      throw new MongoInvalidArgumentError(
        `Unknown MangoDB option '${key}'; the only option is 'warnOnCollectionSize'`
      );
    }
  }
  const value = (options as MangoClientOptions).warnOnCollectionSize;
  if (value === undefined) return true;
  if (typeof value !== 'boolean') {
    throw new MongoInvalidArgumentError("Option 'warnOnCollectionSize' must be a boolean");
  }
  return value;
}

// For the life of the process: drop and recreate does not warn again.
const warned = new Set<string>();

/**
 * Report that a handle on `lockKey` has seen `count` live documents.
 * `exact` is false when the count is only what a stream had yielded so far.
 * A silenced handle (`enabled` false) never consumes the warning.
 */
export function noteCollectionSize(
  enabled: boolean,
  lockKey: string,
  namespace: string,
  count: number,
  exact: boolean
): void {
  if (count < COLLECTION_SIZE_WARNING_THRESHOLD || !enabled || warned.has(lockKey)) return;
  warned.add(lockKey);
  const seen = `${exact ? '' : 'at least '}${count.toLocaleString('en-US')} documents`;
  process.emitWarning(
    `Collection ${namespace} holds ${seen}. MangoDB is meant for fewer than ` +
      `${COLLECTION_SIZE_WARNING_THRESHOLD.toLocaleString('en-US')} documents per collection, ` +
      `and reads and writes slow down beyond that. ` +
      `For bulk imports use insertMany instead of looping insertOne. ` +
      `Silence this with new MangoClient(dir, { warnOnCollectionSize: false }).`,
    { type: 'MangoDBWarning', code: COLLECTION_SIZE_WARNING_CODE }
  );
}
