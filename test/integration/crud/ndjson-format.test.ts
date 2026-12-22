/**
 * The collection file is NDJSON (MAN-44, piece 2): the file every mutation writes,
 * the legacy array it replaces, and what a crash can leave. MangoDB only: the
 * file is the subject.
 *
 * B7 counts agree across formats; B8 a legacy file converts on its first
 * mutation and never on a read, with a fault at each step of the conversion;
 * B9 a rewrite leaves no dead lines. Plus the header/version refusal, the
 * corrupt-line error and a cursor open across a rewrite.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import { mkdtemp, mkdir, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient } from '../../../src/index.ts';
import type { MangoCollection } from '../../../src/index.ts';
import { setWriteFaultHook, type WriteStep } from '../../../src/collection-file.ts';
import { isMongoDBMode } from '../../test-harness.ts';
import { readStoredFile, readStoredLines } from '../../helpers/stored-file.ts';

const HEADER = '{"mangodb":"ndjson","v":1}';

describe('NDJSON collection file (MangoDB)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let client: MangoClient;
  let items: MangoCollection;
  let file: string;

  beforeEach(async () => {
    dataDir = await mkdtemp(join(tmpdir(), 'mango-ndjson-'));
    client = new MangoClient(dataDir);
    await client.connect();
    items = client.db('app').collection('items');
    file = join(dataDir, 'app', 'items.json');
  });

  afterEach(async () => {
    setWriteFaultHook(undefined);
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  /** Put a legacy array file where the collection's file goes. */
  async function writeLegacy(docs: unknown[]): Promise<string> {
    await mkdir(join(dataDir, 'app'), { recursive: true });
    const text = JSON.stringify(docs, null, 2);
    await writeFile(file, text);
    return text;
  }

  const legacyDocs = [
    { _id: 'a', n: 1 },
    { _id: 'b', n: 2 },
    { _id: 'c', n: 3 },
  ];

  describe('the file every mutation writes', () => {
    /**
     * The whole grammar: the header, a base of compact documents with its commit line, then
     * `frames` frames (begin line with the payload's byte length, documents, commit line).
     * Every line is JSON. The ids, in file order, must be `expectedIds`.
     */
    async function assertWellFormed(expectedIds: unknown[], frames = 0): Promise<void> {
      const lines = await readStoredLines(file);
      assert.strictEqual(lines[0], HEADER);
      const ids: unknown[] = [];
      let i = 1;
      const documents = (): string[] => {
        const out: string[] = [];
        while (i < lines.length && lines[i].startsWith('{')) {
          assert.ok(lines[i].endsWith('}') && !lines[i].includes('\n'), lines[i]);
          out.push(lines[i++]);
        }
        return out;
      };
      const base = documents();
      assert.strictEqual(lines[i++], `["commit",${base.length}]`);
      ids.push(...base.map((l) => (JSON.parse(l) as { _id: unknown })._id));
      let seen = 0;
      while (i < lines.length) {
        const [word, bytes] = JSON.parse(lines[i++]) as [string, number];
        assert.strictEqual(word, 'begin');
        const docs = documents();
        assert.strictEqual(
          bytes,
          docs.reduce((n, l) => n + Buffer.byteLength(l) + 1, 0),
          'the begin line carries the payload byte length'
        );
        assert.strictEqual(lines[i++], `["commit",${docs.length}]`);
        ids.push(...docs.map((l) => (JSON.parse(l) as { _id: unknown })._id));
        seen++;
      }
      assert.strictEqual(seen, frames, 'frames in the file');
      assert.deepStrictEqual(ids, expectedIds);
    }

    it('insertOne, insertMany, updateOne, replaceOne, deleteOne, upsert, findOneAndDelete', async () => {
      // The first insert creates the file (a base image); later inserts append a frame;
      // everything else rewrites the live set, which is the compaction (no frames left).
      await items.insertOne({ _id: 1, v: 'x' });
      await assertWellFormed([1]);
      await items.insertMany([{ _id: 2 }, { _id: 3 }, { _id: 4 }]);
      await assertWellFormed([1, 2, 3, 4], 1);
      await items.insertOne({ _id: 5 });
      await assertWellFormed([1, 2, 3, 4, 5], 2);
      await items.updateOne({ _id: 2 }, { $set: { v: 'y' } });
      await assertWellFormed([1, 2, 3, 4, 5]);
      await items.replaceOne({ _id: 3 }, { v: 'z' });
      await assertWellFormed([1, 2, 3, 4, 5]);
      await items.deleteOne({ _id: 1 });
      await assertWellFormed([2, 3, 4, 5]);
      await items.updateOne({ _id: 9 }, { $set: { v: 1 } }, { upsert: true });
      await assertWellFormed([2, 3, 4, 5, 9], 1);
      await items.findOneAndDelete({ _id: 4 });
      await assertWellFormed([2, 3, 5, 9]);
      await items.deleteMany({});
      await assertWellFormed([]);
    });

    it('is read back with BSON types intact (the same Extended JSON as before)', async () => {
      const when = new Date('2024-01-02T03:04:05.678Z');
      await items.insertOne({ _id: 1, when, bin: Buffer.from([1, 2, 3]), s: 'line\nbreak   "q"' });
      const [stored] = await readStoredFile(file);
      assert.deepStrictEqual(stored, {
        _id: 1,
        when: { $date: '2024-01-02T03:04:05.678Z' },
        bin: { $binary: { base64: 'AQID', subType: '00' } },
        s: 'line\nbreak   "q"',
      });
      const doc = await items.findOne({ _id: 1 });
      assert.strictEqual((doc!.when as Date).getTime(), when.getTime());
      assert.strictEqual(doc!.s, 'line\nbreak   "q"');
    });
  });

  describe('B7: counts and stats agree across formats', () => {
    it('the same documents as a legacy array and as NDJSON', async () => {
      await writeLegacy(legacyDocs);
      const legacy = {
        count: await items.estimatedDocumentCount(),
        stats: await items.stats(),
        db: await client.db('app').stats(),
        size: (await stat(file)).size,
      };

      await rm(file);
      await items.insertMany(legacyDocs);
      const nd = {
        count: await items.estimatedDocumentCount(),
        stats: await items.stats(),
        db: await client.db('app').stats(),
        size: (await stat(file)).size,
      };

      assert.strictEqual(legacy.count, 3);
      assert.strictEqual(nd.count, 3);
      assert.strictEqual(legacy.stats.count, nd.stats.count);
      assert.strictEqual(legacy.db.objects, 3);
      assert.strictEqual(nd.db.objects, 3);
      assert.strictEqual(legacy.db.collections, nd.db.collections);
      // size and storageSize are the size of the file that is there
      assert.strictEqual(legacy.stats.size, legacy.size);
      assert.strictEqual(nd.stats.size, nd.size);
      assert.strictEqual(nd.stats.storageSize, nd.size);
      assert.strictEqual(nd.db.dataSize, nd.size);
      assert.strictEqual(await items.countDocuments({}), 3);
    });
  });

  describe('B8: migration', () => {
    it('reads never convert: the legacy bytes and the mtime are untouched', async () => {
      const text = await writeLegacy(legacyDocs);
      const before = await stat(file, { bigint: true });
      assert.strictEqual(await items.countDocuments({}), 3);
      assert.strictEqual(await items.estimatedDocumentCount(), 3);
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        ['a', 'b', 'c']
      );
      await items.findOne({ _id: 'b' });
      await items.stats();
      await client.db('app').stats();
      await items.distinct('n');
      await items.aggregate([{ $match: { n: { $gt: 1 } } }]).toArray();
      assert.strictEqual(await readFile(file, 'utf8'), text);
      const after = await stat(file, { bigint: true });
      assert.strictEqual(after.ino, before.ino);
      assert.strictEqual(after.mtimeNs, before.mtimeNs);
    });

    for (const [name, mutate] of [
      ['insertOne', (c: MangoCollection) => c.insertOne({ _id: 'd', n: 4 })],
      ['insertMany', (c: MangoCollection) => c.insertMany([{ _id: 'd', n: 4 }])],
      ['updateOne', (c: MangoCollection) => c.updateOne({ _id: 'a' }, { $set: { n: 9 } })],
      [
        'an upsert',
        (c: MangoCollection) => c.updateOne({ _id: 'd' }, { $set: { n: 4 } }, { upsert: true }),
      ],
      ['replaceOne', (c: MangoCollection) => c.replaceOne({ _id: 'a' }, { n: 9 })],
      ['deleteOne', (c: MangoCollection) => c.deleteOne({ _id: 'a' })],
      [
        'findOneAndUpdate',
        (c: MangoCollection) => c.findOneAndUpdate({ _id: 'a' }, { $set: { n: 9 } }),
      ],
    ] as const) {
      it(`${name} converts the first time and keeps every document in order`, async () => {
        await writeLegacy(legacyDocs);
        await mutate(items);
        const lines = await readStoredLines(file);
        assert.strictEqual(lines[0], HEADER);
        const docs = await readStoredFile(file);
        const ids = docs.map((d) => d._id);
        const untouched = legacyDocs.map((d) => d._id).filter((id) => ids.includes(id));
        assert.deepStrictEqual(
          ids.filter((id) => untouched.includes(id as string)),
          untouched,
          'surviving documents keep their order'
        );
        assert.strictEqual(await items.countDocuments({}), docs.length);
      });
    }

    it('a mongoimport-style array file copied into place keeps working', async () => {
      await mkdir(join(dataDir, 'app'), { recursive: true });
      // what `mongoexport --jsonArray` writes: one line per document, plain `$oid`
      await writeFile(
        file,
        '[{"_id":{"$oid":"507f1f77bcf86cd799439011"},"name":"Ann"},\n{"_id":{"$oid":"507f1f77bcf86cd799439012"},"name":"Bob"}]\n'
      );
      assert.strictEqual(await items.countDocuments({}), 2);
      assert.strictEqual(
        String((await items.findOne({ name: 'Bob' }))!._id),
        '507f1f77bcf86cd799439012'
      );
      await items.insertOne({ name: 'Cy' });
      const stored = await readStoredFile(file);
      assert.deepStrictEqual(
        stored.map((d) => d.name),
        ['Ann', 'Bob', 'Cy']
      );
      assert.deepStrictEqual(stored[0]!._id, { $oid: '507f1f77bcf86cd799439011' });
    });

    const steps: WriteStep[] = ['create', 'write', 'fsync', 'close', 'rename', 'fsync-dir'];
    for (const failAt of steps) {
      it(`a failure at "${failAt}" leaves a complete legacy file or a complete NDJSON file`, async () => {
        const text = await writeLegacy(legacyDocs);
        setWriteFaultHook((step) => {
          if (step === failAt) throw new Error(`injected at ${step}`);
        });
        await assert.rejects(() => items.insertOne({ _id: 'd', n: 4 }), /injected/);
        setWriteFaultHook(undefined);

        const now = await readFile(file, 'utf8');
        const stored = await readStoredFile(file);
        const ids = stored.map((d) => d._id);
        if (now === text) {
          assert.deepStrictEqual(ids, ['a', 'b', 'c']);
        } else {
          // renamed already: whole NDJSON, header to commit line
          assert.ok(now.startsWith(HEADER + '\n'));
          assert.ok(now.endsWith(`["commit",${ids.length}]\n`));
          assert.deepStrictEqual(ids, ['a', 'b', 'c', 'd']);
          assert.strictEqual(failAt, 'fsync-dir', 'only a failure after the rename leaves NDJSON');
        }
        assert.deepStrictEqual(
          (await readdir(join(dataDir, 'app'))).filter((f) => f.includes('.tmp-')),
          [],
          'no temp file is left behind'
        );
        // and the collection still works, whichever it is
        assert.strictEqual(await items.countDocuments({}), ids.length);
        await items.insertOne({ _id: 'e' });
        assert.ok((await readStoredLines(file))[0] === HEADER);
      });
    }
  });

  describe('B9: a rewrite is the compaction', () => {
    it('after inserts, deletes and an update the file holds exactly the live set', async () => {
      const N = 200;
      for (let i = 0; i < N; i++) await items.insertOne({ _id: i, pad: 'x'.repeat(50) });
      const full = (await stat(file)).size;
      await items.deleteMany({ _id: { $lt: 150 } });
      await items.updateOne({ _id: 199 }, { $set: { pad: 'y' } });

      const lines = await readStoredLines(file);
      assert.strictEqual(lines.length - 2, await items.countDocuments({}));
      assert.strictEqual(lines.length - 2, 50);
      assert.ok((await stat(file)).size < full / 3, 'the file shrank to the live set');
      const ids = (await readStoredFile(file)).map((d) => d._id);
      assert.deepStrictEqual(
        ids,
        Array.from({ length: 50 }, (_, i) => 150 + i)
      );
    });

    it('the directory has the data file and nothing else left over', async () => {
      await items.insertMany([{ _id: 1 }, { _id: 2 }]);
      await items.deleteOne({ _id: 1 });
      assert.deepStrictEqual((await readdir(join(dataDir, 'app'))).sort(), ['items.json']);
    });
  });

  describe('what a reader refuses', () => {
    async function put(text: string): Promise<void> {
      await mkdir(join(dataDir, 'app'), { recursive: true });
      await writeFile(file, text);
    }

    it('a header from a newer format version is refused, by reads, counters and writes', async () => {
      const text = '{"mangodb":"ndjson","v":2}\n{"_id":1}\n["commit",1]\n';
      await put(text);
      const newer = /newer MangoDB/;
      await assert.rejects(() => items.find({}).toArray(), newer);
      await assert.rejects(() => items.estimatedDocumentCount(), newer);
      await assert.rejects(() => items.stats(), newer);
      await assert.rejects(() => items.insertOne({ _id: 2 }), newer);
      await assert.rejects(() => items.deleteMany({}), newer);
      assert.strictEqual(await readFile(file, 'utf8'), text, 'the file is left as it was');
    });

    it('a file that does not start with a header names the file and line 1', async () => {
      await put('{"hello":"world"}\n{"_id":1}\n["commit",1]\n');
      await assert.rejects(() => items.find({}).toArray(), new RegExp(`${file}, line 1`));
    });

    it('a corrupt line inside committed data is an error naming file and line, never skipped', async () => {
      await put(`${HEADER}\n{"_id":1}\n{"_id":2,\n{"_id":3}\n["commit",3]\n`);
      await assert.rejects(
        () => items.find({}).toArray(),
        (error: Error) => {
          assert.ok(error.message.includes(file));
          assert.ok(error.message.includes('line 3'), error.message);
          return true;
        }
      );
      await assert.rejects(() => items.insertOne({ _id: 9 }), /line 3/);
    });

    it('a commit line that disagrees with the documents is an error', async () => {
      await put(`${HEADER}\n{"_id":1}\n{"_id":2}\n["commit",3]\n`);
      await assert.rejects(() => items.find({}).toArray(), /line 4/);
    });

    it('a file that ends before its commit line is an error, not a shorter collection', async () => {
      await put(`${HEADER}\n{"_id":1}\n{"_id":2}\n`);
      await assert.rejects(() => items.find({}).toArray(), /commit line/);
    });

    it('an empty file is an error as before, a missing one is an empty collection', async () => {
      await put('');
      await assert.rejects(() => items.find({}).toArray(), SyntaxError);
      await rm(file);
      assert.deepStrictEqual(await items.find({}).toArray(), []);
    });
  });

  describe('a cursor open across a rewrite finishes on the old inode', () => {
    it('an update, a delete and an $out do not change what the cursor returns', async () => {
      await items.insertMany(Array.from({ length: 6 }, (_, i) => ({ _id: i, n: i })));
      const cursor = items.find({});
      assert.strictEqual((await cursor.next())!._id, 0);

      await items.updateMany({}, { $inc: { n: 100 } });
      await items.deleteMany({ _id: { $lt: 4 } });
      await items.aggregate([{ $match: { _id: 5 } }, { $out: 'items' }]).toArray();

      const rest: unknown[] = [];
      for await (const doc of cursor) rest.push([doc._id, doc.n]);
      assert.deepStrictEqual(rest, [
        [1, 1],
        [2, 2],
        [3, 3],
        [4, 4],
        [5, 5],
      ]);
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        [5]
      );
    });
  });
});
