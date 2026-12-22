/**
 * Resident unique-key state (MAN-82): for each collection file, the keys of
 * every unique index (`_id_` included) as of one on-disk version, so an insert
 * can check `_id` and unique keys without reading the collection.
 *
 * Rules (the reasons are in docs/areas/storage.md and indexes.md):
 * - State is a cache of the files, never a source of truth. It belongs to the
 *   file lock key (`fileLockKey`) and is used only while the stamp it was
 *   built from (data file + index file, `MangoCollection.storageStamp`) still
 *   equals the files' stamp. An outside edit, `createIndex`/`dropIndex` or
 *   anything else that changes either file mismatches and rebuilds.
 * - A writer under the file lock *takes* the state out of the map, validates
 *   against it (the validator adds the keys of the documents it accepts),
 *   writes, and only then *puts it back* under the new stamp. A write that
 *   throws, or is uncertain, never puts it back, so state holding a key that
 *   was not stored cannot survive.
 * - Anything that changes a data file without going through that path
 *   discards the state (`writeDocuments`, `appendOrRewrite` for an insert that
 *   did not validate from state, such as an upsert, `drop`, `rename`,
 *   `dropDatabase`).
 * - Memory is bounded: at most `MAX_RESIDENT_KEYS` keys across all
 *   collections, least recently used first out. An evicted collection is
 *   rebuilt from disk on its next write.
 */

/** One collection's resident keys. */
export interface KeyState {
  /** The (data file, index file) stamp these keys were built from. */
  stamp: string;
  /** Unique index name -> the key strings of every stored document. */
  sets: Map<string, Set<string>>;
}

/** Most keys (summed over unique indexes and collections) kept resident. */
export const MAX_RESIDENT_KEYS = 1_000_000;

let cap = MAX_RESIDENT_KEYS;
// Map order is recency: a state put back goes last, the first is evicted first.
const states = new Map<string, KeyState>();
let builds = 0;
let hits = 0;

function residentKeys(state: KeyState): number {
  let n = 0;
  for (const set of state.sets.values()) n += set.size;
  return n;
}

/**
 * Take the state of `lockKey` out of the map if it was built from `stamp`.
 * A state for any other stamp is dropped. The caller owns it until it calls
 * {@link putKeyState}; the file lock is what keeps anyone else from needing it.
 */
export function takeKeyState(lockKey: string, stamp: string): KeyState | undefined {
  const state = states.get(lockKey);
  if (!state) return undefined;
  states.delete(lockKey);
  if (state.stamp !== stamp) return undefined;
  hits++;
  return state;
}

/** Make `state` resident (most recent), then evict down to the cap. */
export function putKeyState(lockKey: string, state: KeyState): void {
  states.delete(lockKey);
  states.set(lockKey, state);
  let total = 0;
  for (const s of states.values()) total += residentKeys(s);
  for (const [key, s] of states) {
    if (total <= cap) break;
    states.delete(key);
    total -= residentKeys(s);
  }
}

/** Forget what is known of a file: it changed, moved or went away. */
export function discardKeyState(lockKey: string): void {
  states.delete(lockKey);
}

/**
 * Build a state from disk: `sets` is what one read of the files gave, `stamp`
 * the version of the files it came from. Every build goes through here, so the
 * test counter cannot miss one.
 */
export async function buildKeyState(
  stamp: string,
  sets: () => Promise<Map<string, Set<string>>>
): Promise<KeyState> {
  const built = await sets();
  builds++;
  return { stamp, sets: built };
}

/** @internal Test hook: collections with resident key state. */
export function keyStateCount(): number {
  return states.size;
}

/** @internal Test hook: keys resident across every collection. */
export function keyStateKeyCount(): number {
  let n = 0;
  for (const s of states.values()) n += residentKeys(s);
  return n;
}

/** @internal Test hook: how often state was built from disk, and reused. */
export function keyStateCounters(): { builds: number; hits: number } {
  return { builds, hits };
}

/** @internal Test hook: change the cap (returns the previous one); `undefined` restores it. */
export function setKeyStateCap(keys?: number): number {
  const previous = cap;
  cap = keys ?? MAX_RESIDENT_KEYS;
  return previous;
}

/** @internal Test hook: forget all state and zero the counters. */
export function resetKeyState(): void {
  states.clear();
  builds = 0;
  hits = 0;
}
