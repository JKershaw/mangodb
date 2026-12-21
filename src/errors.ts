/**
 * MongoDB-compatible error classes for MangoDB.
 */

import type { ObjectId } from 'bson';
import type { IndexKeySpec, BulkWriteResult } from './types.ts';
import { formatBsonDocument, formatBsonValue } from './bson-format.ts';

/**
 * MongoDB error codes used by MangoDB error classes.
 * @see https://github.com/mongodb/mongo/blob/master/src/mongo/base/error_codes.yml
 */
export const MONGO_ERROR_CODES = {
  ILLEGAL_OPERATION: 20,
  INDEX_NOT_FOUND: 27,
  NAMESPACE_NOT_FOUND: 26,
  NAMESPACE_EXISTS: 48,
  CANNOT_CREATE_INDEX: 67,
  INVALID_NAMESPACE: 73,
  CANNOT_DROP_ID_INDEX: 72,
  DUPLICATE_KEY: 11000,
  BAD_VALUE: 2,
} as const;

/**
 * Names for the server error codes MangoDB raises. A code with no named
 * entry in the server's error_codes.yml is an assertion id, which the server
 * reports with the code name `Location<code>`.
 * @see https://github.com/mongodb/mongo/blob/master/src/mongo/base/error_codes.yml
 */
const CODE_NAMES: Record<number, string> = {
  1: 'InternalError',
  2: 'BadValue',
  4: 'NoSuchKey',
  9: 'FailedToParse',
  14: 'TypeMismatch',
  15: 'Overflow',
  16: 'InvalidLength',
  17: 'ProtocolError',
  20: 'IllegalOperation',
  22: 'InvalidBSON',
  26: 'NamespaceNotFound',
  27: 'IndexNotFound',
  28: 'PathNotViable',
  30: 'InvalidPath',
  40: 'ConflictingUpdateOperators',
  48: 'NamespaceExists',
  52: 'DollarPrefixedFieldName',
  53: 'InvalidIdField',
  54: 'NotSingleValueField',
  55: 'InvalidDBRef',
  56: 'EmptyFieldName',
  57: 'DottedFieldName',
  59: 'CommandNotFound',
  66: 'ImmutableField',
  67: 'CannotCreateIndex',
  68: 'IndexAlreadyExists',
  72: 'InvalidOptions',
  73: 'InvalidNamespace',
  85: 'IndexOptionsConflict',
  86: 'IndexKeySpecsConflict',
  96: 'OperationFailed',
  121: 'DocumentValidationFailure',
  166: 'CommandNotSupportedOnView',
  171: 'CannotIndexParallelArrays',
  168: 'InvalidPipelineOperator',
  197: 'InvalidIndexSpecificationOption',
  211: 'KeyNotFound',
  224: 'QueryFeatureNotAllowed',
  241: 'ConversionFailure',
  291: 'NoQueryExecutionPlans',
  11000: 'DuplicateKey',
  13113: 'MergeStageNoMatchingDocument',
  40414: 'IDLFailedToParse',
  40415: 'IDLUnknownField',
};

/**
 * The server's code name for an error code: the named code from
 * error_codes.yml, or `Location<code>` for a bare assertion id.
 */
export function codeNameFor(code: number): string {
  return CODE_NAMES[code] ?? `Location${code}`;
}

/**
 * An error the server returned (mirrors the `mongodb` driver's
 * `MongoServerError`). Every failure MangoDB raises in place of the server
 * uses this shape: `name` is `'MongoServerError'`, `code` the numeric server
 * code, `codeName` the server's name for it, and `errmsg` (= `message`) the
 * server's text. The typed subclasses below keep `instanceof` checks working.
 *
 * Driver-side errors (argument validation the driver does before sending a
 * command, GridFS stream misuse) are not server errors and keep the driver's
 * own classes (`MongoAPIError`, `MongoRuntimeError`, ...).
 */
export class MongoServerError extends Error {
  code: number;
  codeName: string;
  errmsg: string;
  /** The raw command response the server would have sent. */
  errorResponse: { ok: 0; errmsg: string; code: number; codeName: string };

  constructor(message: string, code: number, codeName: string = codeNameFor(code)) {
    super(message);
    this.code = code;
    this.codeName = codeName;
    this.errmsg = message;
    this.errorResponse = { ok: 0, errmsg: message, code, codeName };
  }

  override get name(): string {
    return 'MongoServerError';
  }
}

/**
 * A regular expression MangoDB refuses to run because it could block the process
 * (a nested unbounded quantifier, `^(a+)+$`). MangoDB only: mongod accepts the pattern,
 * so unlike the errors above this one is not named after a server error (MAN-60).
 * Catch it by `name === 'UnsafeRegexError'` or `instanceof`.
 */
export class UnsafeRegexError extends MongoServerError {
  constructor(message: string, code: number) {
    super(message, code);
  }

  override get name(): string {
    return 'UnsafeRegexError';
  }
}

/**
 * An option MangoDB does not implement. The method would have ignored it and returned a
 * different result than MongoDB (`find(f, {collation})` matched case-sensitively), so it
 * throws instead (MAN-74). MangoDB only: mongod honours these options, so the text is ours,
 * not copied from a server; code 72 (InvalidOptions) is the nearest server code. Catch it by
 * `name === 'UnsupportedOptionError'` or `instanceof`; `method` and `option` name what was
 * refused. Each method's honoured options are listed in docs/COMPATIBILITY.md.
 */
export class UnsupportedOptionError extends MongoServerError {
  readonly method: string;
  readonly option: string;

  constructor(method: string, option: string) {
    super(
      `${method} does not support the '${option}' option: MangoDB would ignore it and ` +
        `return a different result than MongoDB. See docs/COMPATIBILITY.md for the options ` +
        `each method honours.`,
      72
    );
    this.method = method;
    this.option = option;
  }

  override get name(): string {
    return 'UnsupportedOptionError';
  }
}

/** One failed operation inside a bulk write (mirrors the driver's `WriteError`). */
export interface BulkWriteErrorEntry {
  index: number;
  code: number;
  errmsg: string;
  op: unknown;
  errInfo?: unknown;
}

/**
 * Mirrors the driver's `MongoBulkWriteError`: what `insertMany` and
 * `bulkWrite` throw when any operation fails. `message` and `code` are the
 * first failure's; `writeErrors` lists every failure and `result` what was
 * written. Like any write error, it carries no `codeName`.
 */
export class MongoBulkWriteError extends MongoServerError {
  writeErrors: BulkWriteErrorEntry[];
  result: BulkWriteResult;

  /**
   * `commandError`: the whole command failed (a pipeline update the server cannot
   * parse), which the driver reports as a bulk error with no write errors and the
   * command's own code and `codeName`.
   */
  constructor(
    writeErrors: BulkWriteErrorEntry[],
    result: BulkWriteResult,
    commandError?: MongoServerError
  ) {
    const first = commandError ?? writeErrors[0];
    const message = commandError ? commandError.message : writeErrors[0].errmsg;
    super(message, first.code, commandError?.codeName);
    if (!commandError) delete (this as { codeName?: string }).codeName;
    this.writeErrors = writeErrors;
    this.result = result;
    (this as { errorResponse: unknown }).errorResponse = {
      message,
      code: first.code,
      ...(commandError ? { codeName: commandError.codeName } : {}),
      writeErrors,
    };
  }

  override get name(): string {
    return 'MongoBulkWriteError';
  }

  get insertedCount(): number {
    return this.result.insertedCount;
  }
  get matchedCount(): number {
    return this.result.matchedCount;
  }
  get modifiedCount(): number {
    return this.result.modifiedCount;
  }
  get deletedCount(): number {
    return this.result.deletedCount;
  }
  get upsertedCount(): number {
    return this.result.upsertedCount;
  }
  get insertedIds(): Record<number, ObjectId> {
    return this.result.insertedIds;
  }
  get upsertedIds(): Record<number, ObjectId> {
    return this.result.upsertedIds;
  }
}

/**
 * The key as the server prints it. Unlike `formatBsonDocument` it keeps an
 * `undefined` field: that is the key of an empty array, `{ a: undefined }`.
 */
function formatDupKey(keyValue: Record<string, unknown>): string {
  const entries = Object.entries(keyValue);
  if (entries.length === 0) return '{}';
  return `{ ${entries.map(([k, v]) => `${k}: ${formatBsonValue(v)}`).join(', ')} }`;
}

/**
 * Error thrown when a duplicate key violation occurs on a unique index.
 * Matches MongoDB's E11000 error format.
 *
 * @example
 * ```typescript
 * try {
 *   await collection.insertOne({ email: 'user@example.com' });
 *   await collection.insertOne({ email: 'user@example.com' }); // Duplicate!
 * } catch (err) {
 *   if (err instanceof DuplicateKeyError) {
 *     console.log('Duplicate key error:', err.keyValue);
 *     console.log('Index pattern:', err.keyPattern);
 *   }
 * }
 * ```
 */
export class DuplicateKeyError extends MongoServerError {
  /** MongoDB error code for duplicate key */
  declare readonly code: typeof MONGO_ERROR_CODES.DUPLICATE_KEY;

  /** The index key pattern that was violated */
  readonly keyPattern: IndexKeySpec;

  /** The duplicate key value that caused the error */
  readonly keyValue: Record<string, unknown>;

  /**
   * Create a new DuplicateKeyError.
   *
   * @param db - Database name where the error occurred
   * @param collection - Collection name where the error occurred
   * @param indexName - Name of the unique index that was violated
   * @param keyPattern - The index key pattern (e.g., { email: 1 })
   * @param keyValue - The duplicate key value that caused the violation
   */
  constructor(
    db: string,
    collection: string,
    indexName: string,
    keyPattern: IndexKeySpec,
    keyValue: Record<string, unknown>
  ) {
    // The key is printed the way the server prints BSON: `{ a: "x" }`,
    // `{ _id: ObjectId('...') }`, `{ d: new Date(1704164645678) }`.
    super(
      `E11000 duplicate key error collection: ${db}.${collection} index: ${indexName} dup key: ${formatDupKey(keyValue)}`,
      MONGO_ERROR_CODES.DUPLICATE_KEY
    );
    this.keyPattern = keyPattern;
    this.keyValue = keyValue;
  }
}

/**
 * MongoDB's IndexNotFound error (code 27).
 *
 * @deprecated Nothing in MangoDB throws it. MangoDB tracks MongoDB 8.3, where `dropIndex` of an
 * index that does not exist does nothing; servers before 8.3 raised this error there. The class
 * stays exported so that `instanceof` checks in existing code keep compiling.
 */
export class IndexNotFoundError extends MongoServerError {
  /** MongoDB error code for IndexNotFound */
  declare readonly code: typeof MONGO_ERROR_CODES.INDEX_NOT_FOUND;

  /**
   * Create a new IndexNotFoundError.
   *
   * @param index - Name of the index that was not found, or the key
   *   specification it was looked up by
   */
  constructor(index: string | IndexKeySpec) {
    super(
      typeof index === 'string'
        ? `index not found with name [${index}]`
        : `can't find index with key: ${formatBsonDocument(index)}`,
      MONGO_ERROR_CODES.INDEX_NOT_FOUND
    );
  }
}

/**
 * Error thrown when trying to drop the _id index.
 * Matches MongoDB's InvalidOptions error (code 72).
 * The _id index is required and cannot be dropped.
 *
 * @example
 * ```typescript
 * try {
 *   await collection.dropIndex('_id_');
 * } catch (err) {
 *   if (err instanceof CannotDropIdIndexError) {
 *     console.log('Cannot drop _id index');
 *   }
 * }
 * ```
 */
export class CannotDropIdIndexError extends MongoServerError {
  /** MongoDB error code for InvalidOptions */
  declare readonly code: typeof MONGO_ERROR_CODES.CANNOT_DROP_ID_INDEX;

  /**
   * Create a new CannotDropIdIndexError.
   */
  constructor() {
    super('cannot drop _id index', MONGO_ERROR_CODES.CANNOT_DROP_ID_INDEX);
  }
}

/**
 * Error thrown when a $text query is executed without a text index.
 * Matches MongoDB's IndexNotFound error (code 27).
 *
 * @example
 * ```typescript
 * try {
 *   await collection.find({ $text: { $search: "hello" } }).toArray();
 * } catch (err) {
 *   if (err instanceof TextIndexRequiredError) {
 *     console.log('Need to create a text index first');
 *   }
 * }
 * ```
 */
export class TextIndexRequiredError extends MongoServerError {
  /** MongoDB error code for IndexNotFound */
  declare readonly code: typeof MONGO_ERROR_CODES.INDEX_NOT_FOUND;

  /**
   * Create a new TextIndexRequiredError.
   *
   * @param missingNamespace - `db.collection` when the collection does not
   *   exist; the server then names it in the message
   */
  constructor(missingNamespace?: string) {
    super(
      missingNamespace === undefined
        ? 'text index required for $text query'
        : `text index required for $text query (no such collection '${missingNamespace}')`,
      MONGO_ERROR_CODES.INDEX_NOT_FOUND
    );
  }
}

/**
 * Error thrown when invalid index options are specified.
 * For example, combining sparse and partialFilterExpression.
 * Matches MongoDB's CannotCreateIndex error (code 67).
 *
 * @example
 * ```typescript
 * try {
 *   await collection.createIndex({ email: 1 }, {
 *     sparse: true,
 *     partialFilterExpression: { status: "active" }
 *   });
 * } catch (err) {
 *   if (err instanceof InvalidIndexOptionsError) {
 *     console.log('Cannot combine these options');
 *   }
 * }
 * ```
 */
export class InvalidIndexOptionsError extends MongoServerError {
  /** MongoDB error code for CannotCreateIndex */
  declare readonly code: typeof MONGO_ERROR_CODES.CANNOT_CREATE_INDEX;

  /**
   * Create a new InvalidIndexOptionsError.
   *
   * @param message - Description of the invalid options
   */
  constructor(message: string) {
    super(message, MONGO_ERROR_CODES.CANNOT_CREATE_INDEX);
  }
}

/** The server's text for a hint that names no index; the one spelling, used by `badHintError()` too. */
export const BAD_HINT_MESSAGE = 'hint provided does not correspond to an existing index';

/**
 * The error the server gives for a hint that names no index (BadValue). Every hint-taking
 * method raises a plain `MongoServerError` with this text (`badHintError()` in `src/options.ts`);
 * this class is exported for code that wants to construct or name the shape.
 *
 * @example
 * ```typescript
 * try {
 *   await collection.find({}).hint("nonexistent_index").toArray();
 * } catch (err) {
 *   if (err instanceof BadHintError) {
 *     console.log('Index not found');
 *   }
 * }
 * ```
 */
export class BadHintError extends MongoServerError {
  /** The server reports a bad hint as BadValue (2). */
  declare readonly code: typeof MONGO_ERROR_CODES.BAD_VALUE;

  /** The hint that was specified (index name or key pattern). */
  readonly hint: string | Record<string, unknown>;

  /**
   * Create a new BadHintError.
   *
   * The server's message does not name the hint (MongoDB 8.3; 8.2 dumped the planner's
   * view of the query around it).
   *
   * @param hint - The hint that was specified (index name or key pattern)
   */
  constructor(hint: string | Record<string, unknown>) {
    super(BAD_HINT_MESSAGE, MONGO_ERROR_CODES.BAD_VALUE);
    this.hint = hint;
  }
}

/**
 * Error thrown when a namespace (collection) is not found.
 * For example, when trying to rename a non-existent collection.
 * Matches MongoDB's NamespaceNotFound error (code 26).
 *
 * @example
 * ```typescript
 * try {
 *   const nonExistent = db.collection('doesNotExist');
 *   await nonExistent.rename('newName');
 * } catch (err) {
 *   if (err instanceof NamespaceNotFoundError) {
 *     console.log('Collection does not exist');
 *   }
 * }
 * ```
 */
export class NamespaceNotFoundError extends MongoServerError {
  /** MongoDB error code for NamespaceNotFound */
  declare readonly code: typeof MONGO_ERROR_CODES.NAMESPACE_NOT_FOUND;

  /**
   * Create a new NamespaceNotFoundError.
   *
   * @param message - Description of the namespace issue (default: "source namespace does not exist")
   */
  constructor(message = 'source namespace does not exist') {
    super(message, MONGO_ERROR_CODES.NAMESPACE_NOT_FOUND);
  }
}

/**
 * Error thrown when a target namespace already exists.
 * For example, when trying to rename a collection to a name that already exists
 * without specifying dropTarget: true.
 * Matches MongoDB's NamespaceExists error (code 48).
 *
 * @example
 * ```typescript
 * try {
 *   await collection.rename('existingCollection');
 * } catch (err) {
 *   if (err instanceof TargetNamespaceExistsError) {
 *     console.log('Target collection already exists');
 *   }
 * }
 * ```
 */
export class TargetNamespaceExistsError extends MongoServerError {
  /** MongoDB error code for NamespaceExists */
  declare readonly code: typeof MONGO_ERROR_CODES.NAMESPACE_EXISTS;

  /**
   * Create a new TargetNamespaceExistsError.
   *
   * @param message - Description of the namespace issue (default: "target namespace exists")
   */
  constructor(message = 'target namespace exists') {
    super(message, MONGO_ERROR_CODES.NAMESPACE_EXISTS);
  }
}

/**
 * Error thrown when an illegal operation is attempted.
 * For example, when trying to rename a collection to itself.
 * Matches MongoDB's IllegalOperation error (code 20).
 *
 * @example
 * ```typescript
 * try {
 *   await collection.rename('sameCollection'); // same name as current
 * } catch (err) {
 *   if (err instanceof IllegalOperationError) {
 *     console.log('Cannot rename collection to itself');
 *   }
 * }
 * ```
 */
export class IllegalOperationError extends MongoServerError {
  /** MongoDB error code for IllegalOperation */
  declare readonly code: typeof MONGO_ERROR_CODES.ILLEGAL_OPERATION;

  /**
   * Create a new IllegalOperationError.
   *
   * @param message - Description of the illegal operation
   */
  constructor(message: string) {
    super(message, MONGO_ERROR_CODES.ILLEGAL_OPERATION);
  }
}

/**
 * Error thrown when an invalid collection name is used.
 * Matches MongoDB's InvalidNamespace error (code 73).
 *
 * @example
 * ```typescript
 * try {
 *   await collection.rename('.invalid');
 * } catch (err) {
 *   if (err instanceof InvalidNamespaceError) {
 *     console.log('Invalid collection name');
 *   }
 * }
 * ```
 */
export class InvalidNamespaceError extends MongoServerError {
  /** MongoDB error code for InvalidNamespace */
  declare readonly code: typeof MONGO_ERROR_CODES.INVALID_NAMESPACE;

  /**
   * Create a new InvalidNamespaceError.
   *
   * @param message - Description of the naming issue
   */
  constructor(message: string) {
    super(message, MONGO_ERROR_CODES.INVALID_NAMESPACE);
  }
}

/**
 * Driver-side error raised for misuse of the API (mirrors the `mongodb`
 * driver's `MongoAPIError`). Used by GridFS streams, e.g. writing to an
 * upload stream after `abort()`.
 */
export class MongoAPIError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'MongoAPIError';
  }
}

/**
 * Driver-side error for an invalid argument (mirrors the driver's
 * `MongoInvalidArgumentError`), e.g. a GridFS download range outside the file.
 */
export class MongoInvalidArgumentError extends MongoAPIError {
  constructor(message: string) {
    super(message);
    this.name = 'MongoInvalidArgumentError';
  }
}

/**
 * Driver-side error for changing a cursor after it has started (mirrors the
 * driver's `MongoCursorInUseError`): `sort`, `limit`, `skip` and `hint` throw
 * it once the first document has been requested.
 */
export class MongoCursorInUseError extends MongoAPIError {
  constructor(message = 'Cursor is already initialized') {
    super(message);
    this.name = 'MongoCursorInUseError';
  }
}

/**
 * Driver-side runtime error (mirrors the driver's `MongoRuntimeError`).
 * GridFS uses it for a missing file: the download stream's
 * `FileNotFound: file <id> was not found` carries `code: 'ENOENT'`, and
 * `delete`/`rename` throw it without a code, exactly as the driver does.
 */
export class MongoRuntimeError extends Error {
  code?: string | number;

  constructor(message: string) {
    super(message);
    this.name = 'MongoRuntimeError';
  }
}

/**
 * GridFS stream error (mirrors the driver's `MongoGridFSStreamError`), e.g.
 * changing a download stream's range after it has started.
 */
export class MongoGridFSStreamError extends MongoRuntimeError {
  constructor(message: string) {
    super(message);
    this.name = 'MongoGridFSStreamError';
  }
}
