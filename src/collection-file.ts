/**
 * The on-disk format of a collection file (MAN-44), its reader and its writer.
 *
 * A collection is one file, `fileFor(dir, name, 'data')`, in one of two formats
 * told apart by content (the first non-whitespace byte), never by name:
 *
 * - **Legacy**: a JSON array (`[`), what every earlier version wrote. Still read
 *   (`streamJsonArrayEntries`), including a `mongoimport --jsonArray` file copied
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
 *   append writes (a later change); this reader already accepts them, so that
 *   change only adds a writer.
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
import { createReadStream } from 'node:fs';
import { open, rename, unlink, type FileHandle } from 'node:fs/promises';
import { dirname } from 'node:path';
import { randomUUID } from 'node:crypto';
import { scanJsonArray } from './stream-json.ts';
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

  /** The file ended after its last complete line; `tail` is any unterminated text. */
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

/** True for the whitespace JSON allows between tokens. */
function isJsonWhitespace(ch: string): boolean {
  return ch === ' ' || ch === '\n' || ch === '\r' || ch === '\t';
}

/** Index of the first character of `text` that is not JSON whitespace, or -1. */
function firstNonWhitespace(text: string): number {
  for (let i = 0; i < text.length; i++) {
    if (!isJsonWhitespace(text.charAt(i))) return i;
  }
  return -1;
}

/**
 * Open `path` and read it up to its size at the moment it was opened, from the
 * one descriptor: a writer that renames a new file over the path leaves this
 * reader on the old inode, and a frame appended later lies beyond the end it
 * captured. This is the snapshot seam: a caller that can race an in-place
 * append takes the file lock around this call (locks are not re-entrant, so
 * the lock is the caller's, not taken here).
 */
async function openSnapshot(path: string): Promise<{ handle: FileHandle; end: number }> {
  const handle = await open(path, 'r');
  try {
    const { size } = await handle.stat();
    return { handle, end: size };
  } catch (error) {
    await handle.close().catch(() => undefined);
    throw error;
  }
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
export async function* streamStoredEntries<T>(
  path: string,
  parse: (text: string) => T
): AsyncGenerator<T> {
  const { handle, end } = await openSnapshot(path);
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
      for await (const entry of scanJsonArray(chunks(), path)) yield parse(entry);
      return;
    }
    const reader = new NdjsonReader<T>(path, parse);
    for await (const text of lines(chunks())) {
      for (const doc of reader.push(text)) yield doc;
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
