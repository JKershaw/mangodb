/**
 * One write lock per file, shared by everything in this process (MAN-61).
 *
 * The lock belongs to the data file, not to the object that happens to be
 * writing it: every `MangoCollection` handle, every `MangoClient` on the same
 * folder, `$merge`, `$out`, `rename` and GridFS look the lock up here by path.
 * That way a new place that builds its own handle cannot have a lock of its
 * own.
 *
 * Rules (the reasons are in docs/areas/storage.md):
 * - The API is `withLocks(keys, fn)`, never a returned `Mutex`. An entry is
 *   deleted when nobody holds or waits for it, so a cached `Mutex` would stop
 *   being the one a new caller gets.
 * - Locks are not re-entrant. `fn` must not start another operation on a key
 *   it holds; it would wait for itself.
 * - Several keys are taken one after another in sorted order, so two callers
 *   with overlapping sets cannot deadlock. Keys of kind `bucket:` sort before
 *   `file:`, which is the order GridFS needs (bucket, then its collection).
 *   Nothing may take a collection lock and then a bucket lock.
 * - This is in-process only. A second process has its own registry.
 */
import { resolve, sep } from 'node:path';
import { Mutex } from './mutex.ts';

interface Entry {
  mutex: Mutex;
  /** Callers holding or waiting for this lock. */
  users: number;
}

const entries = new Map<string, Entry>();

// `Users` and `users` are one folder on macOS and Windows, so their spellings
// must share a lock there (and only there: on Linux they are two files).
const FOLDS_CASE = process.platform === 'darwin' || process.platform === 'win32';

function normalise(path: string): string {
  const resolved = resolve(path);
  return FOLDS_CASE ? resolved.toLowerCase() : resolved;
}

/** Lock key of a collection's data file. */
export function fileLockKey(filePath: string): string {
  return `file:${normalise(filePath)}`;
}

/** Lock key of a GridFS bucket folder. */
export function bucketLockKey(dir: string): string {
  return `bucket:${normalise(dir)}`;
}

/**
 * Keys of collection data files under `dir` that are locked or waited for
 * right now. `dropDatabase` adds these to the files it finds on disk, so a
 * write queued for a file that is not there yet is not skipped.
 */
export function activeFileLockKeysUnder(dir: string): string[] {
  const prefix = `file:${normalise(dir)}${sep}`;
  return [...entries.keys()].filter((key) => key.startsWith(prefix));
}

/** @internal Number of locks in use; 0 when the process is idle. */
export function lockCount(): number {
  return entries.size;
}

async function withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
  let entry = entries.get(key);
  if (!entry) {
    entry = { mutex: new Mutex(), users: 0 };
    entries.set(key, entry);
  }
  entry.users++;
  try {
    return await entry.mutex.runExclusive(fn);
  } finally {
    if (--entry.users === 0) entries.delete(key);
  }
}

/**
 * Run `fn` while holding the lock of every key. Calls with a common key run
 * one after another, in the order they asked.
 */
export async function withLocks<T>(keys: string[], fn: () => Promise<T>): Promise<T> {
  const ordered = [...new Set(keys)].sort();
  const run = (i: number): Promise<T> =>
    i === ordered.length ? fn() : withLock(ordered[i], () => run(i + 1));
  return run(0);
}
