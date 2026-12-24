/**
 * The on-disk format of a collection file (MAN-44), its reader and its writer.
 *
 * A collection is one file, `fileFor(dir, name, 'data')`, in one of two formats
 * told apart by content (the first non-whitespace byte), never by name:
 *
 * - **Legacy**: a JSON array (`[`), what every earlier version wrote. Still read
 *   (`scanJsonArray`), including a `mongoimport --jsonArray` file copied
 *   into place. A read never converts it, so a legacy file stays valid, and
 *   readable by an older MangoDB, until the first write.
 * - **NDJSON** (`{`): plain text, one JSON value per line, so `grep`, `jq -c .`
 *   and `diff` work on it.
 *
 *   ```
 *   {"mangodb":"ndjson","v":1}      header: format and version
 *   {"_id":{"$oid":"..."},...}      one compact Extended JSON document per line
 *   ["commit",2]                    commit: the base image holds 2 documents
 *   ["begin",58]                    a frame: 58 bytes of document lines follow
 *   {"_id":...}
 *   ["commit",1]                    ... and the frame holds 1 document
 *   ```
 *
 *   `file   := header base frame*`, `base := doc* commit`,
 *   `frame := begin doc* commit`. Frame lines are JSON arrays and documents are
 *   objects, so a document line can never be mistaken for a frame line and every
 *   line is valid JSON. A rewrite (`writeCollectionFile`) writes header, the live
 *   documents and one commit line: the base image. Frames are what an in-place
 *   append writes (`appendFrame`): an insert adds one frame to the end of the
 *   file and rewrites nothing.
 *
 * What the reader treats as data:
 * - The base is atomic (temp file, fsync, rename), so a base without its commit
 *   line is corruption and an error.
 * - A frame is committed only by its commit line. A terminal frame without one
 *   (a crash mid-append: a torn begin line, a missing commit line) is not data
 *   and is not an error: the reader stops at the last commit.
 * - Anything else wrong in committed data (an unparsable line, a count or byte
 *   length that does not match, a document outside a frame) is an error naming
 *   the file and the line. Nothing is skipped.
 * - A header with a newer `v` is refused, not misread (the same rule as the
 *   index file, MAN-51).
 *
 * `streamStoredEntries` is the only parser of collection files; `readDocuments`,
 * cursors, counters and `db.stats()` all go through it.
 */
import { createReadStream, type BigIntStats } from 'node:fs';
import { open, rename, stat, unlink, type FileHandle } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { isWhitespace, scanJsonArray } from './stream-json.ts';
import { MongoRuntimeError } from './errors.ts';

/** The value of `mangodb` in the header line. */
export const FORMAT_NAME = 'ndjson';
/** The newest NDJSON version this build reads and the one it writes. */
export const FORMAT_VERSION = 1;

const HEADER_LINE = JSON.stringify({ mangodb: FORMAT_NAME, v: FORMAT_VERSION });

/** The line that opens a frame of `payloadBytes` bytes of document lines. */
export function beginLine(payloadBytes: number): string {
  return JSON.stringify(['begin', payloadBytes]);
}

/** The line that commits `count` documents (the base image, or one frame). */
export function commitLine(count: number): string {
  return JSON.stringify(['commit', count]);
}

/** Bytes a document line takes in the file, newline included. */
export function lineBytes(line: string): number {
  return Buffer.byteLength(line, 'utf8') + 1;
}

function corrupt(path: string, line: number, what: string): MongoRuntimeError {
  return new MongoRuntimeError(`Corrupt collection file ${path}, line ${line}: ${what}`);
}

/** Where the NDJSON reader is in the grammar. */
type Section = 'base' | 'between' | 'frame';

/**
 * The NDJSON grammar as a line-at-a-time state machine: `push` takes one
 * complete line and returns the documents it makes readable (the base's
 * documents one by one as they are read, a frame's all at once at its commit
 * line, which is what makes a torn frame invisible); `finish` is called at the
 * end of the file.
 */
class NdjsonReader<T> {
  private line = 0;
  private section: Section = 'base';
  private baseCount = 0;
  private frame: { lines: string[]; firstLine: number; bytes: number; expected: number } | null =
    null;

  private readonly path: string;
  private readonly parse: (text: string) => T;

  constructor(path: string, parse: (text: string) => T) {
    this.path = path;
    this.parse = parse;
  }

  /** True between frames: the file read so far ends at a committed boundary. */
  get atBoundary(): boolean {
    return this.section === 'between';
  }

  push(text: string): T[] {
    this.line++;
    if (this.line === 1) {
      this.checkHeader(text);
      return [];
    }
    const kind = text[0];
    if (kind === '{') return this.document(text);
    if (kind === '[') return this.frameLine(text);
    throw corrupt(this.path, this.line, 'not a document or a frame line');
  }

  /** The file ended after its last complete line (any unterminated text was dropped by `lines`). */
  finish(): void {
    // A frame without its commit line, or an unterminated line after the last
    // commit, is a torn append: not committed, so not data.
    if (this.section === 'base') {
      throw corrupt(this.path, this.line + 1, 'the file ends before its commit line');
    }
  }

  private checkHeader(text: string): void {
    let header: unknown;
    try {
      header = JSON.parse(text);
    } catch {
      throw corrupt(this.path, 1, 'the header line is not valid JSON');
    }
    const h = header as { mangodb?: unknown; v?: unknown } | null;
    if (typeof h !== 'object' || h === null || Array.isArray(h) || h.mangodb !== FORMAT_NAME) {
      throw corrupt(this.path, 1, 'not a MangoDB collection file header');
    }
    if (typeof h.v !== 'number' || !Number.isInteger(h.v) || h.v < 1) {
      throw corrupt(this.path, 1, `unusable format version ${JSON.stringify(h.v)}`);
    }
    if (h.v > FORMAT_VERSION) {
      throw new MongoRuntimeError(
        `Collection file ${this.path} is in format version ${h.v}, written by a newer MangoDB; ` +
          `this version reads up to version ${FORMAT_VERSION}. Upgrade MangoDB to read it.`
      );
    }
  }

  private document(text: string): T[] {
    if (this.section === 'base') {
      this.baseCount++;
      return [this.parseDocument(text, this.line)];
    }
    if (this.section === 'frame') {
      const frame = this.frame!;
      frame.lines.push(text);
      frame.bytes += lineBytes(text);
      return [];
    }
    throw corrupt(this.path, this.line, 'a document outside a frame');
  }

  private parseDocument(text: string, line: number): T {
    try {
      return this.parse(text);
    } catch (error) {
      throw corrupt(this.path, line, `not valid JSON (${(error as Error).message})`);
    }
  }

  private frameLine(text: string): T[] {
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch {
      throw corrupt(this.path, this.line, 'not valid JSON');
    }
    const [word, n] = Array.isArray(parsed) ? parsed : [];
    if (typeof n !== 'number' || !Number.isInteger(n) || n < 0) {
      throw corrupt(this.path, this.line, 'not a frame line');
    }
    if (word === 'commit') return this.commit(n);
    if (word === 'begin' && this.section === 'between') {
      this.section = 'frame';
      this.frame = { lines: [], firstLine: this.line + 1, bytes: 0, expected: n };
      return [];
    }
    throw corrupt(
      this.path,
      this.line,
      word === 'begin' ? 'a frame begins inside another frame' : 'not a frame line'
    );
  }

  private commit(n: number): T[] {
    if (this.section === 'between') {
      throw corrupt(this.path, this.line, 'a commit line without a frame');
    }
    if (this.section === 'base') {
      if (n !== this.baseCount) {
        throw corrupt(
          this.path,
          this.line,
          `commit says ${n} documents, the file holds ${this.baseCount}`
        );
      }
      this.section = 'between';
      return [];
    }
    const frame = this.frame!;
    if (n !== frame.lines.length || frame.bytes !== frame.expected) {
      throw corrupt(
        this.path,
        this.line,
        `the frame says ${frame.expected} bytes and commit says ${n} documents, ` +
          `it holds ${frame.bytes} bytes and ${frame.lines.length} documents`
      );
    }
    this.section = 'between';
    this.frame = null;
    return frame.lines.map((text, i) => this.parseDocument(text, frame.firstLine + i));
  }
}

/** Split a stream of text chunks into complete lines. */
async function* lines(source: AsyncIterable<string>): AsyncGenerator<string> {
  let carry = '';
  for await (const chunk of source) {
    let start = 0;
    let nl = chunk.indexOf('\n');
    while (nl !== -1) {
      const text = carry + chunk.slice(start, nl);
      carry = '';
      yield text;
      start = nl + 1;
      nl = chunk.indexOf('\n', start);
    }
    carry += chunk.slice(start);
  }
  // `carry` is an unterminated last line: a torn tail, never data.
}

/** Index of the first character of `text` that is not JSON whitespace, or -1. */
function firstNonWhitespace(text: string): number {
  for (let i = 0; i < text.length; i++) {
    if (!isWhitespace(text.charAt(i))) return i;
  }
  return -1;
}

/**
 * Where an appender is, for readers that open the file while it writes: the
 * committed end the file had before the frame being appended. Keyed by resolved
 * path; one entry at most, because the file lock serializes appenders.
 */
const appending = new Map<string, number>();

/**
 * Whether a frame is being appended to `path` by this process right now, from
 * its first byte until the append is acknowledged or taken back. Readers cap
 * their end at the old one in that window, so documents read in it are not the
 * file's state at any stamp it can have: a stamp taken then must not be kept
 * for them (MAN-104).
 */
export function isAppending(path: string): boolean {
  return appending.has(resolve(path));
}

/**
 * Open `path` and read it up to its size at the moment it was opened, from the
 * one descriptor: a writer that renames a new file over the path leaves this
 * reader on the old inode, and a frame appended later lies beyond the end it
 * captured. This is the snapshot seam: a cursor never sees an append made after it opened.
 *
 * It takes no lock, so a reader never waits for a write. A frame being
 * appended right now is not yet committed, and the grammar already ignores a
 * terminal frame without its commit line, so reading up to a size that lands
 * inside it is the same as reading before it. The one exception is the window
 * after the commit line is written and before the append is acknowledged, where
 * a failed fsync takes the frame back again; `appending` caps the end at the
 * frame's start for that window, so a reader never sees a batch whose caller
 * was told it failed.
 */
async function openSnapshot(path: string): Promise<{ handle: FileHandle; end: number }> {
  const handle = await open(path, 'r');
  try {
    const { size } = await handle.stat();
    const writerStart = appending.get(resolve(path));
    return { handle, end: writerStart === undefined ? size : Math.min(size, writerStart) };
  } catch (error) {
    await handle.close().catch(() => undefined);
    throw error;
  }
}

/** What a scan learned about a file's end, for recovery. */
interface ScanProbe {
  /** True once the scan found the NDJSON format; only then do `size` and `committedEnd` mean anything. */
  ndjson: boolean;
  /** The size the scan read up to. */
  size: number;
  /** The byte offset just past the last committed line (the base's or a frame's commit). */
  committedEnd: number;
}

const readCounters = { documentsRead: 0, recoveryScans: 0 };

/** @internal Test hook: how many stored documents readers have yielded, and how many recovery scans ran. */
export function fileReadCounters(): { documentsRead: number; recoveryScans: number } {
  return { ...readCounters };
}

/**
 * Yield each stored document of the collection file at `path`, as
 * `parse(text)` of its JSON text, from either format.
 *
 * Takes no lock (see `openSnapshot`). A missing file throws ENOENT, which the
 * caller treats as an empty collection. Closing the generator releases the file.
 *
 * @param parse - Applied to each document's JSON text; pass `JSON.parse` for the
 *   document, or a function returning nothing to count without parsing.
 */
export function streamStoredEntries<T>(
  path: string,
  parse: (text: string) => T
): AsyncGenerator<T> {
  return readEntries(path, parse);
}

async function* readEntries<T>(
  path: string,
  parse: (text: string) => T,
  probe?: ScanProbe
): AsyncGenerator<T> {
  const { handle, end } = await openSnapshot(path);
  if (probe) probe.size = end;
  // Reading by descriptor; the stream owns `handle` from here and closes it.
  const stream =
    end === 0
      ? null
      : createReadStream(path, {
          fd: handle,
          encoding: 'utf-8',
          start: 0,
          end: end - 1,
          highWaterMark: 1 << 16,
        });
  const source: AsyncIterable<string> = stream ?? (async function* () {})();
  const iterator = source[Symbol.asyncIterator]();
  try {
    // Find the first byte that is not whitespace: `[` is the legacy array.
    let head = '';
    let first = -1;
    for (;;) {
      const next = await iterator.next();
      if (next.done) break;
      head += next.value;
      first = firstNonWhitespace(head);
      if (first !== -1) break;
    }
    async function* chunks(): AsyncGenerator<string> {
      if (head) yield head;
      for (;;) {
        const next = await iterator.next();
        if (next.done) return;
        yield next.value;
      }
    }
    if (first === -1 || head[first] === '[') {
      // Legacy array (or nothing: the scanner reports the empty file as it always did).
      for await (const entry of scanJsonArray(chunks(), path)) {
        readCounters.documentsRead++;
        yield parse(entry);
      }
      return;
    }
    if (probe) probe.ndjson = true;
    const reader = new NdjsonReader<T>(path, parse);
    let offset = 0;
    for await (const text of lines(chunks())) {
      const docs = reader.push(text);
      if (probe) {
        offset += Buffer.byteLength(text, 'utf8') + 1;
        if (reader.atBoundary) probe.committedEnd = offset;
      }
      for (const doc of docs) {
        readCounters.documentsRead++;
        yield doc;
      }
    }
    reader.finish();
  } finally {
    stream?.destroy();
    await handle.close().catch(() => undefined);
  }
}

/** How many documents the collection file at `path` holds, counted without parsing them. */
export async function countStoredDocuments(path: string): Promise<number> {
  let n = 0;
  for await (const _entry of streamStoredEntries(path, () => undefined)) n++;
  return n;
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/** The steps of a rewrite, in order; a test hook can fail any of them. */
export type WriteStep = 'create' | 'write' | 'fsync' | 'close' | 'rename' | 'fsync-dir';

let faultHook: ((step: WriteStep) => void | Promise<void>) | undefined;

/** @internal Test hook: called before each step of `writeCollectionFile`; throw to fail it. */
export function setWriteFaultHook(hook?: (step: WriteStep) => void | Promise<void>): void {
  faultHook = hook;
}

async function step(name: WriteStep): Promise<void> {
  await faultHook?.(name);
}

/** Flush `dir`'s entries so a rename survives power loss. Best effort: not every platform can. */
async function syncDirectory(dir: string): Promise<void> {
  if (process.platform === 'win32') return;
  let handle: FileHandle | undefined;
  try {
    handle = await open(dir, 'r');
    await handle.sync();
  } catch {
    // The rename already happened and the file is complete; a filesystem that
    // cannot sync a directory (or refuses to open one) only loses the extra
    // durability. Failing here would report a write that did land as failed.
  } finally {
    await handle?.close().catch(() => undefined);
  }
}

/**
 * Replace the collection file at `path` with a base image of `documentLines`
 * (one compact JSON document per entry, no newline): header, the lines, one
 * commit line. Written to a temp file in the same directory, fsynced, renamed
 * over `path`, then the directory is fsynced, so a crash leaves the old file
 * or the new one whole, never a mix. Every rewrite writes only the live
 * documents, so the file never holds a dead line and there is nothing to compact.
 */
export async function writeCollectionFile(
  path: string,
  documentLines: Iterable<string>
): Promise<void> {
  const tempPath = `${path}.tmp-${randomUUID()}`;
  let handle: FileHandle | undefined;
  try {
    await step('create');
    handle = await open(tempPath, 'w');
    let count = 0;
    let batch = HEADER_LINE + '\n';
    await step('write');
    for (const line of documentLines) {
      batch += line + '\n';
      count++;
      if (batch.length >= 1 << 20) {
        await handle.writeFile(batch);
        batch = '';
      }
    }
    batch += commitLine(count) + '\n';
    await handle.writeFile(batch);
    await step('fsync');
    await handle.sync();
    await step('close');
    await handle.close();
    handle = undefined;
    await step('rename');
    await rename(tempPath, path);
    await step('fsync-dir');
    await syncDirectory(dirname(path));
  } finally {
    await handle?.close().catch(() => undefined);
    // Clean up the temp file if the rename never happened.
    await unlink(tempPath).catch(() => undefined);
  }
}

// ---------------------------------------------------------------------------
// Stamps and recovery
// ---------------------------------------------------------------------------

/**
 * Identity of one file's current on-disk version, or 'missing'. A rewrite gives
 * a new inode, an append changes the size, and the nanosecond mtime guards
 * reuse of both.
 */
export async function fileStamp(path: string): Promise<string> {
  try {
    return stampOf(await stat(path, { bigint: true }));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return 'missing';
    throw error;
  }
}

/**
 * Files this process knows end at a committed boundary (no torn tail), by lock
 * key, with the stamp they had when that was last true. It is a cache, like the
 * key state: a file whose stamp differs (someone else wrote it, an append or its
 * rollback was uncertain) is simply "not known clean", and the next writer checks
 * it before it writes. Bounded; an evicted entry costs one scan.
 */
const knownClean = new Map<string, string>();
const MAX_KNOWN_CLEAN = 10_000;

function rememberClean(key: string, stamp: string): void {
  knownClean.delete(key);
  knownClean.set(key, stamp);
  if (knownClean.size > MAX_KNOWN_CLEAN) {
    const oldest = knownClean.keys().next();
    if (!oldest.done) knownClean.delete(oldest.value);
  }
}

/** Record that the file at `path` was just written whole (a rewrite), so it is clean. */
export async function markClean(key: string, path: string): Promise<void> {
  rememberClean(key, await fileStamp(path));
}

/** Forget what is known of the file's end: it moved, went away or a write there was uncertain. */
export function forgetClean(key: string): void {
  knownClean.delete(key);
}

/** @internal Test hook: forget every file's clean mark, as a new process would. */
export function resetCleanFiles(): void {
  knownClean.clear();
}

/** @internal Test hook: whether the file is known to end at a committed boundary. */
export async function isKnownClean(key: string, path: string): Promise<boolean> {
  return knownClean.get(key) === (await fileStamp(path));
}

/**
 * Make the file at `path` safe to append to: the caller holds its lock. Does
 * nothing for a file this process already knows ends at a committed boundary
 * (one stat). Otherwise scans it without parsing documents, validates every
 * committed line (corruption inside committed data is an error naming the file
 * and line, never repaired), and truncates a torn terminal frame: the bytes a
 * crashed append left after the last commit line. Only that is ever cut.
 *
 * A legacy array, an empty or a missing file has no frames, so nothing to do.
 */
export async function ensureRecovered(key: string, path: string): Promise<void> {
  const stamp = await fileStamp(path);
  if (stamp === 'missing') {
    knownClean.delete(key);
    return;
  }
  if (knownClean.get(key) === stamp) return;

  // A legacy array, or an empty file, has no frames to recover.
  const head = await open(path, 'r');
  try {
    if ((await leadingByte(head)) !== '{') {
      rememberClean(key, stamp);
      return;
    }
  } finally {
    await head.close().catch(() => undefined);
  }

  readCounters.recoveryScans++;
  const probe: ScanProbe = { ndjson: false, size: 0, committedEnd: 0 };
  for await (const _doc of readEntries(path, () => undefined, probe)) {
    // validating; documents are not parsed
  }
  if (probe.ndjson && probe.committedEnd < probe.size) {
    const handle = await open(path, 'r+');
    try {
      await handle.truncate(probe.committedEnd);
      await handle.sync();
    } finally {
      await handle.close().catch(() => undefined);
    }
  }
  rememberClean(key, await fileStamp(path));
}

// ---------------------------------------------------------------------------
// Append writer
// ---------------------------------------------------------------------------

/**
 * The steps of an append, in order; a test hook can fail any of them (and tear
 * the writes), which is how the crash tests stand in for a process that died
 * at that point.
 */
export type AppendStep =
  | 'begin'
  | 'payload'
  | 'sync-payload'
  | 'commit'
  | 'sync-commit'
  | 'truncate';

type AppendHook = (step: AppendStep, bytes: number) => number | void | Promise<number | void>;
let appendHook: AppendHook | undefined;

/**
 * @internal Test hook: called before each step of `appendFrame` with the bytes
 * the step is about to write (0 for a sync or the truncate). Throw to fail the
 * step; for a write step, return a number smaller than `bytes` to write only
 * that many bytes and then fail, leaving the torn bytes a crash would.
 */
export function setAppendFaultHook(hook?: AppendHook): void {
  appendHook = hook;
}

/** Write all of `text` at `position`, or only a prefix when the fault hook tears the write. */
async function writeAt(
  handle: FileHandle,
  step: AppendStep,
  text: string,
  position: number
): Promise<number> {
  const buffer = Buffer.from(text, 'utf8');
  const tear = await appendHook?.(step, buffer.length);
  const length =
    typeof tear === 'number' && tear < buffer.length ? Math.max(0, tear) : buffer.length;
  let done = 0;
  while (done < length) {
    const { bytesWritten } = await handle.write(buffer, done, length - done, position + done);
    done += bytesWritten;
  }
  if (length < buffer.length) throw new Error(`injected torn write in ${step}`);
  return buffer.length;
}

async function appendStep(step: AppendStep): Promise<void> {
  await appendHook?.(step, 0);
}

/** The first non-whitespace byte of the file, to tell the formats apart without reading it. */
async function leadingByte(handle: FileHandle): Promise<string> {
  const buffer = Buffer.alloc(64);
  const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0);
  const text = buffer.toString('latin1', 0, bytesRead);
  const i = firstNonWhitespace(text);
  return i === -1 ? '' : text.charAt(i);
}

/** Chunk size of the payload writes: whole lines up to about this many characters. */
const PAYLOAD_CHUNK = 1 << 20;

/**
 * Append `documentLines` (one compact JSON document each, no newline) to the
 * NDJSON file at `path` as ONE frame, in place (same inode), and return
 * 'appended'. The caller holds the file lock and has called `ensureRecovered`.
 * Returns 'not-ndjson' without writing when there is nothing to append to (a
 * missing, empty or legacy-array file): the caller writes the whole file, which
 * is also how a legacy file converts.
 *
 * Order, so that a crash at any point reads back as the whole batch or none of
 * it: the begin line (carrying the payload's byte length) and the document lines,
 * fsync, then the commit line, fsync, then return. A reader treats a frame as
 * data only once its commit line is there (`NdjsonReader`).
 *
 * If a step throws, the file is truncated back to the end it had before, so the
 * failed write leaves no bytes. If that cannot be done either, the outcome is
 * uncertain: the file is forgotten as clean, so the next writer runs recovery
 * before it writes, and the original error is thrown.
 */
export async function appendFrame(
  key: string,
  path: string,
  documentLines: readonly string[]
): Promise<'appended' | 'not-ndjson'> {
  let handle: FileHandle;
  try {
    handle = await open(path, 'r+');
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return 'not-ndjson';
    throw error;
  }
  const resolved = resolve(path);
  // Where to cut back to if a step fails; set only once something may be written.
  let rollbackTo = -1;
  try {
    if ((await leadingByte(handle)) !== '{') return 'not-ndjson';
    const start = (await handle.stat()).size;
    // The caller made the file end at a committed boundary, which ends in a newline;
    // writing after anything else would graft the frame onto a torn line.
    const last = Buffer.alloc(1);
    await handle.read(last, 0, 1, start - 1);
    if (last[0] !== 0x0a) {
      forgetClean(key);
      throw new MongoRuntimeError(
        `Collection file ${path} does not end at a committed line; it needs recovery before a write`
      );
    }

    let payloadBytes = 0;
    for (const line of documentLines) payloadBytes += lineBytes(line);

    rollbackTo = start;
    appending.set(resolved, start);
    let at = start;
    at += await writeAt(handle, 'begin', beginLine(payloadBytes) + '\n', at);
    let chunk = '';
    for (const line of documentLines) {
      chunk += line + '\n';
      if (chunk.length >= PAYLOAD_CHUNK) {
        at += await writeAt(handle, 'payload', chunk, at);
        chunk = '';
      }
    }
    if (chunk) at += await writeAt(handle, 'payload', chunk, at);
    await appendStep('sync-payload');
    await handle.sync();
    at += await writeAt(handle, 'commit', commitLine(documentLines.length) + '\n', at);
    await appendStep('sync-commit');
    await handle.sync();
    rememberClean(key, stampOf(await handle.stat({ bigint: true })));
    return 'appended';
  } catch (error) {
    if (rollbackTo >= 0) {
      try {
        await appendStep('truncate');
        await handle.truncate(rollbackTo);
        await handle.sync();
        rememberClean(key, stampOf(await handle.stat({ bigint: true })));
      } catch {
        // Cannot take the bytes back: they may or may not be a whole frame. Not
        // knowing the file's end, the next writer recovers it before writing.
        forgetClean(key);
      }
    }
    throw error;
  } finally {
    appending.delete(resolved);
    await handle.close().catch(() => undefined);
  }
}

/** The one spelling of a stamp, from a `stat` taken with `bigint: true`. */
function stampOf(s: BigIntStats): string {
  return `${s.ino}:${s.size}:${s.mtimeNs}`;
}
