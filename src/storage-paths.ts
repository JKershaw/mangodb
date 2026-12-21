/**
 * The one place a database or collection name becomes a path, and a file name
 * becomes a name again (MAN-59).
 *
 * Layout: `<dataDir>/<db>/<collection>.json` holds the documents and
 * `<dataDir>/<db>/<collection>.indexes.json` the index definitions. Names are
 * caller input, so nothing else in the codebase may build a path from one or
 * test a file name for `.json`: it goes through `databaseDir`, `fileFor` and
 * `nameFor` here.
 *
 * Two layers keep a name inside the data folder:
 * - the validators refuse the names the server refuses, with the server's code
 *   and message (a database name may not hold `/ \ . space " $` or NUL; a
 *   collection name may not be empty, hold NUL or start with `.`);
 * - the path builders then assert, from the resolved path, that the result is
 *   exactly one level under its parent. A caller that forgot to validate still
 *   cannot leave the store.
 *
 * The server accepts collection names that are unsafe as file names (`a/b`,
 * `x/../../../victim`, `x.indexes`), so those are encoded, not refused. Only
 * what cannot be a plain file name is escaped, so every name that worked
 * before keeps its file name:
 * - `/` becomes `%2F` and `\` becomes `%5C`;
 * - the `.` that begins a trailing `.indexes` becomes `%2E`, because collection
 *   `x.indexes` would otherwise write `x.indexes.json`, which is collection
 *   `x`'s index file;
 * - a `%` that starts one of the four escapes (`%2F`, `%5C`, `%2E`, `%25`) is
 *   written `%25`, so decoding is unambiguous. Any other `%` stays as it is.
 */
import { basename, dirname, join, resolve } from 'node:path';
import { InvalidNamespaceError, MongoInvalidArgumentError } from './errors.ts';

/** Which of a collection's two files a path is for. */
export type StorageFileKind = 'data' | 'indexes';

const DATA_SUFFIX = '.json';
const INDEXES_SUFFIX = '.indexes';
const MAX_DATABASE_NAME_LENGTH = 63;

// ==================== Validation ====================

/** Why a database name is refused; the one place the rule is spelled. */
export type DatabaseNameProblem = 'type' | 'dot' | 'nul' | 'length' | 'dollar' | 'invalid';

/** `null` for a good name. `$` is reported alone: the server only refuses it on writes. */
export function databaseNameProblem(name: unknown): DatabaseNameProblem | null {
  if (typeof name !== 'string') return 'type';
  if (name.includes('.')) return 'dot';
  if (name.includes('\0')) return 'nul';
  if (name.length > MAX_DATABASE_NAME_LENGTH) return 'length';
  // The driver silently swaps an empty name for the connection's default
  // database; there is no default here, so an empty name is refused.
  if (name === '' || /[/\\ "]/.test(name)) return 'invalid';
  if (name.includes('$')) return 'dollar';
  return null;
}

/**
 * Refuse a database name the server refuses. A `.` is the driver's own check
 * (it throws from `client.db()` before the server sees the name); the rest are
 * the server's `InvalidNamespace` (73).
 */
export function validateDatabaseName(name: unknown): asserts name is string {
  switch (databaseNameProblem(name)) {
    case null:
      return;
    case 'type':
      throw new MongoInvalidArgumentError('Database name must be a string');
    case 'dot':
      throw new MongoInvalidArgumentError("Database names cannot contain the character '.'");
    case 'nul':
      throw new InvalidNamespaceError('namespace cannot have embedded null characters');
    case 'length':
      throw new InvalidNamespaceError(
        `db name must be at most ${MAX_DATABASE_NAME_LENGTH} characters, found: ${(name as string).length}`
      );
    default:
      throw new InvalidNamespaceError(`Invalid database name: '${name as string}'`);
  }
}

/**
 * Refuse a collection name the server refuses on every path: empty, an
 * embedded NUL, or a leading `.` (which also covers `.`, `..` and `../x`).
 * Names with `$` or a `system.` prefix are only refused by the server at
 * create time, so they are not refused here (see COMPATIBILITY.md).
 */
export function validateCollectionName(name: unknown, dbName: string): asserts name is string {
  if (typeof name !== 'string') {
    throw new MongoInvalidArgumentError('Collection name must be a string');
  }
  if (name === '') {
    throw new InvalidNamespaceError(`Invalid namespace specified: ${dbName}`);
  }
  if (name.includes('\0')) {
    throw new InvalidNamespaceError('namespaces cannot have embedded null characters');
  }
  if (name.startsWith('.')) {
    throw new InvalidNamespaceError(`Collection names cannot start with '.': ${name}`);
  }
}

// ==================== Containment ====================

/**
 * Assert that `child` resolves to a direct child of `parent`. This looks at
 * the resolved path, not at the name that produced it, so it holds whatever
 * the name was.
 */
export function assertDirectChild(parent: string, child: string): void {
  const resolved = resolve(child);
  const leaf = basename(resolved);
  if (dirname(resolved) !== resolve(parent) || leaf === '' || leaf === '.' || leaf === '..') {
    throw new InvalidNamespaceError(
      `Path resolves outside the data folder: ${JSON.stringify(child)} is not directly inside ${JSON.stringify(parent)}`
    );
  }
}

// ==================== Name <-> file ====================

/** `%` followed by one of the four escapes: such a `%` has to be escaped itself. */
const PERCENT_THAT_LOOKS_LIKE_AN_ESCAPE = /%(?=2F|5C|2E|25)/g;
const ESCAPE = /%(2F|5C|2E|25)/g;
const DECODED: Record<string, string> = { '2F': '/', '5C': '\\', '2E': '.', '25': '%' };

/** The name as a file-name stem (no suffix): escapes only what must be. */
function encodeName(name: string, kind: StorageFileKind): string {
  let stem = name
    .replace(PERCENT_THAT_LOOKS_LIKE_AN_ESCAPE, '%25')
    .replaceAll('/', '%2F')
    .replaceAll('\\', '%5C');
  // `x.indexes` + `.json` would equal collection `x`'s index file name.
  if (stem.endsWith(INDEXES_SUFFIX)) {
    stem = `${stem.slice(0, -INDEXES_SUFFIX.length)}%2Eindexes`;
  }
  return kind === 'indexes' ? `${stem}${INDEXES_SUFFIX}` : stem;
}

function decodeStem(stem: string): string {
  return stem.replace(ESCAPE, (_, code: string) => DECODED[code]!);
}

function fileNameFor(name: string, kind: StorageFileKind): string {
  return `${encodeName(name, kind)}${DATA_SUFFIX}`;
}

/**
 * The directory holding one database's files: `<dataDir>/<dbName>`. Validates
 * the name and asserts the result sits directly under `dataDir`.
 */
export function databaseDir(dataDir: string, dbName: string): string {
  validateDatabaseName(dbName);
  // Checked on the resolved path, returned as joined, so a relative `dataDir`
  // stays relative to the working directory at the time of use, as before.
  const dir = join(dataDir, dbName);
  assertDirectChild(dataDir, dir);
  return dir;
}

/**
 * The path of one of a collection's files inside its database folder. The
 * name is encoded, so the result is always a plain file name in `dbDir`;
 * that is asserted rather than assumed.
 */
export function fileFor(dbDir: string, collectionName: string, kind: StorageFileKind): string {
  const file = join(dbDir, fileNameFor(collectionName, kind));
  assertDirectChild(dbDir, file);
  return file;
}

/**
 * The collection a file name in a database folder belongs to, or null if no
 * collection could have written it (`.DS_Store`, a `*.tmp-<uuid>` leftover, a
 * hand-made `a%2Eb.json`). A file counts only if it re-encodes to exactly the
 * same name, so listing returns what `fileFor` could have produced.
 */
export function nameFor(fileName: string): { name: string; kind: StorageFileKind } | null {
  if (!fileName.endsWith(DATA_SUFFIX)) return null;
  let stem = fileName.slice(0, -DATA_SUFFIX.length);
  let kind: StorageFileKind = 'data';
  if (stem.endsWith(INDEXES_SUFFIX)) {
    stem = stem.slice(0, -INDEXES_SUFFIX.length);
    kind = 'indexes';
  }
  if (stem === '') return null;
  const name = decodeStem(stem);
  return fileNameFor(name, kind) === fileName ? { name, kind } : null;
}
