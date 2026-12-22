/**
 * The NDJSON grammar as `streamStoredEntries` reads it (MAN-44): frames that a
 * later append writes are already accepted, and a torn tail is not data.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import { mkdtemp, open, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  beginLine,
  commitLine,
  countStoredDocuments,
  lineBytes,
  setWriteFaultHook,
  streamStoredEntries,
  writeCollectionFile,
} from '../../src/collection-file.ts';

const HEADER = '{"mangodb":"ndjson","v":1}';

async function read(path: string): Promise<unknown[]> {
  const out: unknown[] = [];
  for await (const doc of streamStoredEntries(path, JSON.parse)) out.push(doc);
  return out;
}

describe('collection file grammar', () => {
  let dir: string;
  let path: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'mango-grammar-'));
    path = join(dir, 'c.json');
  });
  afterEach(() => rm(dir, { recursive: true, force: true }));

  const lines = (...l: string[]) => l.join('\n') + '\n';
  const frame = (...docs: string[]) => [
    beginLine(docs.reduce((n, d) => n + lineBytes(d), 0)),
    ...docs,
    commitLine(docs.length),
  ];

  it('writeCollectionFile writes header, documents and one commit line, and it reads back', async () => {
    await writeCollectionFile(path, ['{"_id":1}', '{"_id":"é"}']);
    assert.deepStrictEqual(await read(path), [{ _id: 1 }, { _id: 'é' }]);
    assert.strictEqual(await countStoredDocuments(path), 2);
    await writeCollectionFile(path, []);
    assert.deepStrictEqual(await read(path), []);
  });

  it('reads the base and then every committed frame, in order', async () => {
    await writeFile(
      path,
      lines(
        HEADER,
        '{"_id":1}',
        commitLine(1),
        ...frame('{"_id":2}', '{"_id":"é"}'),
        ...frame('{"_id":4}')
      )
    );
    assert.deepStrictEqual(await read(path), [{ _id: 1 }, { _id: 2 }, { _id: 'é' }, { _id: 4 }]);
    assert.strictEqual(await countStoredDocuments(path), 4);
  });

  it('stops at the committed end: a torn terminal frame is not data and not an error', async () => {
    const base = [HEADER, '{"_id":1}', commitLine(1)];
    const whole = frame('{"_id":2}', '{"_id":3}');
    // a crash after every prefix of the second frame (including mid-line)
    const text = lines(...base, ...whole);
    const baseText = lines(...base);
    for (let cut = baseText.length; cut < text.length; cut++) {
      await writeFile(path, text.slice(0, cut));
      assert.deepStrictEqual(await read(path), [{ _id: 1 }], `cut at ${cut}`);
    }
    await writeFile(path, text);
    assert.strictEqual((await read(path)).length, 3);
  });

  it('a torn frame holding a bad line is not an error (it is not committed)', async () => {
    await writeFile(
      path,
      lines(HEADER, '{"_id":1}', commitLine(1), beginLine(20), '{"_id":2,') + '{"_id'
    );
    assert.deepStrictEqual(await read(path), [{ _id: 1 }]);
  });

  it('errors inside committed data name the file and the line', async () => {
    const cases: Array<[string, string, RegExp]> = [
      [
        'a frame whose byte length is wrong',
        lines(HEADER, commitLine(0), beginLine(5), '{"_id":2}', commitLine(1)),
        /line 5/,
      ],
      [
        'a commit with the wrong count',
        lines(HEADER, commitLine(0), ...frame('{"_id":2}').slice(0, 2), commitLine(2)),
        /line 5/,
      ],
      ['a document outside a frame', lines(HEADER, commitLine(0), '{"_id":2}'), /line 3/],
      ['a commit without a frame', lines(HEADER, commitLine(0), commitLine(0)), /line 3/],
      [
        'a frame inside a frame',
        lines(HEADER, commitLine(0), beginLine(0), beginLine(0)),
        /line 4/,
      ],
      ['a begin in the base', lines(HEADER, '{"_id":1}', beginLine(0)), /line 3/],
      [
        'a bad document in a committed frame',
        lines(HEADER, commitLine(0), ...frame('{"_id":')),
        /line 4/,
      ],
      ['a line that is neither', lines(HEADER, 'hello', commitLine(0)), /line 2/],
      ['a blank line', lines(HEADER, '', commitLine(0)), /line 2/],
    ];
    for (const [name, text, where] of cases) {
      await writeFile(path, text);
      await assert.rejects(() => read(path), where, name);
      await assert.rejects(
        () => read(path),
        new RegExp(path.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')),
        name
      );
    }
  });

  it('refuses a newer version and a header that is not ours', async () => {
    await writeFile(path, lines('{"mangodb":"ndjson","v":2}', commitLine(0)));
    await assert.rejects(() => read(path), /version 2.*newer MangoDB/);
    await writeFile(path, lines('{"mangodb":"ndjson","v":"1"}', commitLine(0)));
    await assert.rejects(() => read(path), /line 1/);
    await writeFile(path, lines('{"_id":1}', commitLine(1)));
    await assert.rejects(() => read(path), /line 1/);
  });

  it('a legacy array and an empty file behave as they always did', async () => {
    await writeFile(path, '  [\n {"_id":1},{"_id":2}\n]');
    assert.deepStrictEqual(await read(path), [{ _id: 1 }, { _id: 2 }]);
    await writeFile(path, '');
    await assert.rejects(() => read(path), SyntaxError);
    await writeFile(path, ' \n ');
    await assert.rejects(() => read(path), SyntaxError);
    await assert.rejects(() => read(join(dir, 'missing.json')), { code: 'ENOENT' });
  });

  it('a reader that stops early releases the file and reads from the descriptor it opened', async () => {
    await writeCollectionFile(path, ['{"_id":1}', '{"_id":2}', '{"_id":3}']);
    const it = streamStoredEntries(path, JSON.parse);
    assert.deepStrictEqual((await it.next()).value, { _id: 1 });
    // replace the file under the open reader: it finishes on what it opened
    await writeCollectionFile(path, ['{"_id":"new"}']);
    assert.deepStrictEqual((await it.next()).value, { _id: 2 });
    assert.deepStrictEqual((await it.next()).value, { _id: 3 });
    assert.strictEqual((await it.next()).done, true);
    assert.deepStrictEqual(await read(path), [{ _id: 'new' }]);

    const early = streamStoredEntries(path, JSON.parse);
    await early.next();
    await early.return(undefined);
  });

  it('a rewrite fsyncs the file before the rename and the directory after it', async () => {
    const probe = await open(path, 'w');
    const handlePrototype = Object.getPrototypeOf(probe) as { sync: () => Promise<void> };
    await probe.close();
    const realSync = handlePrototype.sync;
    const events: string[] = [];
    handlePrototype.sync = function (this: unknown) {
      events.push('sync');
      return realSync.call(this);
    };
    setWriteFaultHook((step) => {
      events.push(step);
    });
    try {
      await writeCollectionFile(path, ['{"_id":1}']);
    } finally {
      setWriteFaultHook(undefined);
      handlePrototype.sync = realSync;
    }
    assert.deepStrictEqual(events, [
      'create',
      'write',
      'fsync',
      'sync', // the temp file, flushed before it is closed and renamed over the collection
      'close',
      'rename',
      'fsync-dir',
      'sync', // the directory, flushed after the rename so the new name survives power loss
    ]);
  });

  it('a stream reads through the descriptor it opened, not by opening the path again', async () => {
    await writeCollectionFile(path, ['{"_id":1}', '{"_id":2}']);
    const probe = await open(path, 'r');
    const handlePrototype = Object.getPrototypeOf(probe) as {
      read: (...args: unknown[]) => Promise<unknown>;
    };
    await probe.close();
    const realRead = handlePrototype.read;
    let reads = 0;
    handlePrototype.read = function (this: unknown, ...args: unknown[]) {
      reads++;
      return realRead.apply(this, args);
    };
    try {
      assert.deepStrictEqual(await read(path), [{ _id: 1 }, { _id: 2 }]);
    } finally {
      handlePrototype.read = realRead;
    }
    // A read stream given a path reads through its own descriptor and never calls this.
    assert.ok(reads > 0, 'the file was read through the FileHandle the snapshot opened');
  });
});
