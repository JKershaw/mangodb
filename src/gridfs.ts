/**
 * GridFSBucket: file storage with the official `mongodb` driver's GridFS API.
 *
 * Storage layout (differs from MongoDB on purpose, API does not):
 * - File rows live in an ordinary `<bucket>.files` collection, so `find()`
 *   and any other query work on them exactly as on MongoDB.
 * - File bytes live as plain files at `<dataDir>/<db>/<bucket>/<key>`, never
 *   inside the collection files (which are rewritten whole on every update
 *   and delete, and appended to on every insert). There is no `<bucket>.chunks` collection.
 *
 * Behaviour, argument checks and error messages mirror the driver
 * (mongodb 6.x, src/gridfs/*), including its quirks — for example a download
 * with `start` but no `end` fails, because the driver defaults `end` to 0.
 */
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, type ReadStream } from 'node:fs';
import { mkdir, open, rename, rm, type FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import { ObjectId } from 'bson';
import type { MangoCollection } from './collection.ts';
import type { MangoCursor } from './cursor.ts';
import type { MangoDb } from './db.ts';
import { valueKey } from './document-utils.ts';
import { isObjectIdLike } from './bson-types.ts';
import {
  MongoAPIError,
  MongoGridFSStreamError,
  MongoInvalidArgumentError,
  MongoRuntimeError,
} from './errors.ts';
import { withLocks, bucketLockKey } from './lock-registry.ts';
import { assertDirectChild } from './storage-paths.ts';
import type { Document, Filter, FindOptions } from './types.ts';

/** Default chunk size, same as the driver (255 KiB). */
const DEFAULT_CHUNK_SIZE_BYTES = 255 * 1024;

/** A row in `<bucket>.files`, same shape as the driver's `GridFSFile`. */
export interface GridFSFile extends Document {
  _id: ObjectId;
  length: number;
  chunkSize: number;
  filename: string;
  metadata?: Document;
  uploadDate: Date;
  contentType?: string;
  aliases?: string[];
}

export interface GridFSBucketOptions {
  /** Bucket name; collections are `<bucketName>.files`. Default `'fs'`. */
  bucketName?: string;
  /** Recorded as each file's `chunkSize`. Default 255 KiB. */
  chunkSizeBytes?: number;
}

export interface GridFSBucketWriteStreamOptions {
  chunkSizeBytes?: number;
  id?: unknown;
  metadata?: Document;
  /** @deprecated in the driver; still stored when given. */
  contentType?: string;
  /** @deprecated in the driver; still stored when given. */
  aliases?: string[];
}

export interface GridFSBucketReadStreamOptions {
  /** First byte to read (inclusive). */
  start?: number;
  /** Byte to stop at (exclusive). 0 means "to the end", as in the driver. */
  end?: number;
}

export interface GridFSBucketReadStreamOptionsWithRevision extends GridFSBucketReadStreamOptions {
  /** -1 (default) is the newest upload of the name, 0 the oldest, and so on. */
  revision?: number;
}

/**
 * File name for a file id's bytes. An ObjectId (the usual case) is its hex
 * string, so the path reads `<dataDir>/<db>/<bucket>/<hex>`. Any other id
 * (string, number, object — the driver accepts any `_id`) is hashed from its
 * type-preserving serialized form, so it is filesystem-safe and `'1'` and
 * `1` stay distinct.
 */
function keyForId(id: unknown): string {
  if (isObjectIdLike(id)) {
    return id.toHexString();
  }
  const serialized = valueKey(id);
  return 'id-' + createHash('sha256').update(serialized).digest('hex');
}

function isErrno(error: unknown, code: string): boolean {
  return (error as NodeJS.ErrnoException)?.code === code;
}

function fileNotFound(identifier: unknown): MongoRuntimeError {
  const err = new MongoRuntimeError(`FileNotFound: file ${identifier} was not found`);
  err.code = 'ENOENT';
  return err;
}

/**
 * A bucket of files stored on disk beside the database, with the same API as
 * the driver's `GridFSBucket`.
 *
 * @example
 * ```typescript
 * const bucket = new GridFSBucket(db, { bucketName: 'attachments' });
 * const upload = bucket.openUploadStream('report.pdf', { metadata: { owner: 'ann' } });
 * await pipeline(createReadStream('./report.pdf'), upload);
 * const files = await bucket.find({ filename: 'report.pdf' }).toArray();
 * bucket.openDownloadStream(upload.id, { start: 0, end: 1024 }).pipe(res);
 * await bucket.delete(upload.id);
 * ```
 */
export class GridFSBucket {
  /** @internal */
  readonly s: {
    db: MangoDb;
    options: { bucketName: string; chunkSizeBytes: number };
    _filesCollection: MangoCollection<GridFSFile>;
    dir: string;
    /**
     * Key of this bucket's lock in the shared registry. It serialises commit /
     * delete / drop so the bytes on disk and the row in `<bucket>.files`
     * change together, for every bucket and client on this folder. The
     * files collection's own lock is taken inside it (bucket, then
     * collection: the registry's key order).
     */
    lockKey: string;
    checkedIndexes: boolean;
  };

  constructor(db: MangoDb, options: GridFSBucketOptions = {}) {
    const bucketName = options.bucketName ?? 'fs';
    // The name becomes a folder; refuse names that would escape the database
    // folder. (MongoDB has no such folder, so it has no such limit.)
    if (
      bucketName === '' ||
      bucketName === '.' ||
      bucketName === '..' ||
      /[/\\\0]/.test(bucketName)
    ) {
      throw new MongoInvalidArgumentError(
        `Invalid GridFS bucket name '${bucketName}': it must be non-empty and not contain '/', '\\\\' or a null byte`
      );
    }
    const dir = join(db._storagePath(), bucketName);
    // The check above is the bucket-name rule; this one is the containment
    // guarantee every other name gets from storage-paths.ts.
    assertDirectChild(db._storagePath(), dir);
    this.s = {
      db,
      options: {
        bucketName,
        chunkSizeBytes: options.chunkSizeBytes || DEFAULT_CHUNK_SIZE_BYTES,
      },
      _filesCollection: db.collection<GridFSFile>(`${bucketName}.files`),
      dir,
      lockKey: bucketLockKey(dir),
      checkedIndexes: false,
    };
  }

  /**
   * Open a writable stream that stores a new file. Its `id` is a new ObjectId.
   * The file row is written when the stream finishes.
   */
  openUploadStream(
    filename: string,
    options?: GridFSBucketWriteStreamOptions
  ): GridFSBucketWriteStream {
    return new GridFSBucketWriteStream(this, filename, options);
  }

  /** Like openUploadStream, with a caller-chosen `id`. */
  openUploadStreamWithId(
    id: unknown,
    filename: string,
    options?: GridFSBucketWriteStreamOptions
  ): GridFSBucketWriteStream {
    return new GridFSBucketWriteStream(this, filename, { ...options, id });
  }

  /**
   * Open a readable stream of a file's bytes by id. A missing file fails the
   * stream with `FileNotFound: file <id> was not found` (code `ENOENT`).
   */
  openDownloadStream(id: unknown, options?: GridFSBucketReadStreamOptions): GridFSBucketReadStream {
    return new GridFSBucketReadStream(this, { _id: id }, { ...options });
  }

  /**
   * Open a readable stream of a file by name. `revision` picks which upload
   * of that name: -1 (default) newest, 0 oldest, 1 second-oldest, -2
   * second-newest, and so on.
   */
  openDownloadStreamByName(
    filename: string,
    options?: GridFSBucketReadStreamOptionsWithRevision
  ): GridFSBucketReadStream {
    let sort: Record<string, 1 | -1> = { uploadDate: -1 };
    let skip: number | undefined;
    if (options && options.revision != null) {
      if (options.revision >= 0) {
        sort = { uploadDate: 1 };
        skip = options.revision;
      } else {
        skip = -options.revision - 1;
      }
    }
    return new GridFSBucketReadStream(this, { filename }, { ...options, sort, skip });
  }

  /** A cursor over the file rows in `<bucket>.files`. */
  find(filter: Filter<GridFSFile> = {}, options: FindOptions = {}): MangoCursor<GridFSFile> {
    return this.s._filesCollection.find(filter, options);
  }

  /**
   * Delete a file's row and its bytes. Throws `File not found for id <id>`
   * when there is no row (any stray bytes for the id are still removed, as
   * the driver removes orphaned chunks).
   */
  async delete(id: unknown): Promise<void> {
    await withLocks([this.s.lockKey], async () => {
      const { deletedCount } = await this.s._filesCollection.deleteOne({
        _id: id,
      } as Filter<GridFSFile>);
      await rm(join(this.s.dir, keyForId(id)), { force: true });
      if (deletedCount === 0) {
        throw new MongoRuntimeError(`File not found for id ${id}`);
      }
    });
  }

  /** Change a file's `filename`. Throws `File with id <id> not found`. */
  async rename(id: unknown, filename: string): Promise<void> {
    const { matchedCount } = await this.s._filesCollection.updateOne(
      { _id: id } as Filter<GridFSFile>,
      { $set: { filename } }
    );
    if (matchedCount === 0) {
      throw new MongoRuntimeError(`File with id ${id} not found`);
    }
  }

  /** Remove every file: the `<bucket>.files` collection and the bytes folder. */
  async drop(): Promise<void> {
    await withLocks([this.s.lockKey], async () => {
      await this.s._filesCollection.drop();
      await rm(this.s.dir, { recursive: true, force: true });
      this.s.checkedIndexes = false;
    });
  }

  /** @internal Path of the bytes for a file id. */
  _pathFor(id: unknown): string {
    return join(this.s.dir, keyForId(id));
  }

  /**
   * @internal Create the `{ filename: 1, uploadDate: 1 }` index on first
   * upload, as the driver does (so listIndexes matches).
   */
  async _ensureIndexes(): Promise<void> {
    if (this.s.checkedIndexes) return;
    this.s.checkedIndexes = true;
    const existing = await this.s._filesCollection.findOne({}, { projection: { _id: 1 } });
    if (existing) return;
    await this.s._filesCollection.createIndex({ filename: 1, uploadDate: 1 });
  }

  /**
   * @internal Write an upload's row and move its finished temp file into
   * place, as one step under the bucket lock. The row goes in first: the
   * collection's unique `_id` is what refuses a second file with the same id
   * (E11000), and it does so before anything on disk is touched, so an
   * existing file's bytes are never replaced or removed. If the move then
   * fails, the row is deleted again and the move's error is thrown.
   *
   * Between the insert and the move a reader can find a row whose bytes are
   * not there yet; its download fails as for a file deleted mid-read
   * (`FileNotFound`).
   *
   * Lock order: this holds the bucket lock, and `insertOne`/`deleteOne` take
   * the `.files` file lock themselves; `bucket:` keys sort before `file:` keys
   * (lock-registry), and neither call is made while holding the file lock.
   */
  async _commit(tempPath: string, file: GridFSFile): Promise<void> {
    await withLocks([this.s.lockKey], async () => {
      const files = this.s._filesCollection;
      await files.insertOne(file);
      try {
        await rename(tempPath, this._pathFor(file._id));
      } catch (error) {
        // Best effort: the move's error is the one to report.
        await files.deleteOne({ _id: file._id } as Filter<GridFSFile>).catch(() => {});
        throw error;
      }
    });
  }
}

/**
 * Writable stream returned by openUploadStream / openUploadStreamWithId.
 * Bytes are written to a temp file in the bucket folder and committed (moved
 * into place, row inserted) when the stream finishes; `gridFSFile` is then
 * set. If the stream is aborted, errors or is destroyed first, the temp file
 * is removed and no row is written.
 */
export class GridFSBucketWriteStream extends Writable {
  readonly bucket: GridFSBucket;
  readonly filename: string;
  readonly options: GridFSBucketWriteStreamOptions;
  /** The file's id, available immediately. */
  readonly id: ObjectId;
  readonly chunkSizeBytes: number;
  /** Bytes written so far. */
  length = 0;
  /** True once the file row has been written. */
  done = false;
  /** The file row, set once the stream has finished. */
  gridFSFile: GridFSFile | null = null;
  readonly state = { streamEnd: false, aborted: false };

  private readonly tempPath: string;
  private handle: FileHandle | null = null;
  private pendingWrite: Promise<unknown> = Promise.resolve();

  constructor(
    bucket: GridFSBucket,
    filename: string,
    options: GridFSBucketWriteStreamOptions = {}
  ) {
    super();
    this.bucket = bucket;
    this.filename = filename;
    this.options = options;
    // Any _id is allowed, as in the driver; typed as ObjectId like the driver.
    this.id = (options.id ? options.id : new ObjectId()) as ObjectId;
    this.chunkSizeBytes = options.chunkSizeBytes || bucket.s.options.chunkSizeBytes;
    this.tempPath = join(bucket.s.dir, `.upload-${randomUUID()}.tmp`);
  }

  override _construct(callback: (error?: Error | null) => void): void {
    (async () => {
      await this.bucket._ensureIndexes();
      if (this.state.aborted) return;
      await mkdir(this.bucket.s.dir, { recursive: true });
      const handle = await open(this.tempPath, 'w');
      if (this.state.aborted) {
        await handle.close();
        await rm(this.tempPath, { force: true });
        return;
      }
      this.handle = handle;
    })().then(() => callback(), callback);
  }

  override _write(
    chunk: Buffer | string,
    encoding: BufferEncoding,
    callback: (error?: Error | null) => void
  ): void {
    if (this.state.aborted) {
      process.nextTick(callback, new MongoAPIError('Stream has been aborted'));
      return;
    }
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    this.length += buf.length;
    const write = this.writeAll(buf);
    this.pendingWrite = write.catch(() => {});
    write.then(() => callback(), callback);
  }

  override _final(callback: (error?: Error | null) => void): void {
    if (this.state.aborted) {
      process.nextTick(callback, new MongoAPIError('Stream has been aborted'));
      return;
    }
    this.state.streamEnd = true;
    (async () => {
      await this.handle!.close();
      this.handle = null;
      const file: GridFSFile = {
        _id: this.id,
        length: this.length,
        chunkSize: this.chunkSizeBytes,
        uploadDate: new Date(),
        filename: this.filename,
      };
      if (this.options.contentType) file.contentType = this.options.contentType;
      if (this.options.aliases) file.aliases = this.options.aliases;
      if (this.options.metadata) file.metadata = this.options.metadata;
      await this.bucket._commit(this.tempPath, file);
      this.done = true;
      this.gridFSFile = file;
    })().then(
      () => callback(),
      (error) => this.removeTemp().then(() => callback(error))
    );
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    // An unfinished upload leaves nothing behind.
    if (this.done) {
      callback(error);
      return;
    }
    this.removeTemp().then(() => callback(error));
  }

  /**
   * Stop the upload and discard the bytes written so far; no file row is
   * written. Later writes fail with `Stream has been aborted`.
   */
  async abort(): Promise<void> {
    if (this.state.streamEnd) {
      throw new MongoAPIError('Cannot abort a stream that has already completed');
    }
    if (this.state.aborted) {
      throw new MongoAPIError('Cannot call abort() on a stream twice');
    }
    this.state.aborted = true;
    await this.removeTemp();
  }

  private async writeAll(buf: Buffer): Promise<void> {
    let offset = 0;
    while (offset < buf.length) {
      const { bytesWritten } = await this.handle!.write(buf, offset, buf.length - offset);
      offset += bytesWritten;
    }
  }

  private async removeTemp(): Promise<void> {
    await this.pendingWrite;
    const handle = this.handle;
    this.handle = null;
    try {
      await handle?.close();
    } catch {
      // Already closed.
    }
    await rm(this.tempPath, { force: true });
  }
}

/**
 * Readable stream returned by openDownloadStream / openDownloadStreamByName.
 * The file row is looked up on first read; a `'file'` event carries it.
 */
export class GridFSBucketReadStream extends Readable {
  static readonly FILE = 'file' as const;

  /** @internal */
  readonly s: {
    bucket: GridFSBucket;
    filter: Document;
    options: {
      start: number;
      end: number;
      sort?: Record<string, 1 | -1>;
      skip?: number;
    };
    init: boolean;
    file?: GridFSFile;
    source?: ReadStream;
  };

  constructor(
    bucket: GridFSBucket,
    filter: Document,
    options: GridFSBucketReadStreamOptions & { sort?: Record<string, 1 | -1>; skip?: number }
  ) {
    super({ emitClose: true });
    this.s = {
      bucket,
      filter,
      // Same defaults as the driver: an explicit `undefined` overrides them.
      options: { start: 0, end: 0, ...options } as GridFSBucketReadStream['s']['options'],
      init: false,
    };
  }

  /** Set the first byte to read. Only before the stream has started. */
  start(start = 0): this {
    this.throwIfInitialized();
    this.s.options.start = start;
    return this;
  }

  /** Set the byte to stop at (exclusive). Only before the stream has started. */
  end(end = 0): this {
    this.throwIfInitialized();
    this.s.options.end = end;
    return this;
  }

  /** Stop reading and close the stream. */
  async abort(): Promise<void> {
    this.push(null);
    this.destroy();
  }

  override _read(): void {
    if (this.destroyed) return;
    if (this.s.source) {
      this.s.source.resume();
      return;
    }
    if (this.s.init) return;
    this.s.init = true;
    this.openFile().catch((error) => {
      if (!this.destroyed) this.destroy(error);
    });
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.s.source?.destroy();
    callback(error);
  }

  private throwIfInitialized(): void {
    if (this.s.init) {
      throw new MongoGridFSStreamError('Options cannot be changed after the stream is initialized');
    }
  }

  private identifier(): unknown {
    return this.s.filter._id ? String(this.s.filter._id) : this.s.filter.filename;
  }

  private async openFile(): Promise<void> {
    const { options } = this.s;
    const findOptions: FindOptions = {};
    if (options.sort) findOptions.sort = options.sort;
    if (options.skip) findOptions.skip = options.skip;
    const file = await this.s.bucket.s._filesCollection.findOne(
      this.s.filter as Filter<GridFSFile>,
      findOptions
    );
    if (this.destroyed) return;
    if (!file) {
      this.destroy(fileNotFound(this.identifier()));
      return;
    }
    if (file.length <= 0) {
      this.push(null);
      return;
    }

    // Range checks, in the driver's order and with its messages.
    const { start, end } = options;
    if (start == null) throw new MongoInvalidArgumentError('Start option must be defined');
    if (start > file.length) {
      throw new MongoInvalidArgumentError(
        `Stream start (${start}) must not be more than the length of the file (${file.length})`
      );
    }
    if (start < 0) {
      throw new MongoInvalidArgumentError(`Stream start (${start}) must not be negative`);
    }
    if (end != null && end < start) {
      throw new MongoInvalidArgumentError(
        `Stream start (${start}) must not be greater than stream end (${end})`
      );
    }
    if (end == null) throw new MongoInvalidArgumentError('End option must be defined');
    if (end > file.length) {
      throw new MongoInvalidArgumentError(
        `Stream end (${end}) must not be more than the length of the file (${file.length})`
      );
    }

    this.s.file = file;
    this.emit(GridFSBucketReadStream.FILE, file);

    // end 0 means "to the end of the file", as in the driver.
    const stop = end === 0 ? file.length : end;
    if (stop === start) {
      this.push(null);
      return;
    }

    const source = createReadStream(this.s.bucket._pathFor(file._id), { start, end: stop - 1 });
    this.s.source = source;
    source.on('data', (data) => {
      if (!this.push(data)) source.pause();
    });
    source.on('end', () => this.push(null));
    source.on('error', (error) => {
      if (this.destroyed) return;
      // The row was found but the bytes are gone: deleted between the lookup
      // and the read. Report it as the missing file it now is.
      this.destroy(isErrno(error, 'ENOENT') ? fileNotFound(this.identifier()) : error);
    });
  }
}
