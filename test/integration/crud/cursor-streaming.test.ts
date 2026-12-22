/**
 * Cursor streaming (MAN-21), MangoDB only: what these tests pin is where the
 * documents are read from, which no driver can show.
 *
 * The collection file is written by hand with a truncated tail. A read that
 * parses the whole file (`toArray()`, anything sorted or indexed) must fail on
 * it; a read that stops once it has what it needs must not. That is the witness
 * that early termination really stops reading the file.
 */

import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import { mkdtemp, rm, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient } from '../../../src/index.ts';
import type { MangoCollection } from '../../../src/index.ts';
import { isMongoDBMode } from '../../test-harness.ts';

const skip = isMongoDBMode() ? 'MangoDB-only: asserts how the file is read' : false;

describe('Cursor streaming (MangoDB)', { skip }, () => {
  let dataDir: string;
  let client: MangoClient;
  let collection: MangoCollection;
  let file: string;

  beforeEach(async () => {
    dataDir = await mkdtemp(join(tmpdir(), 'mango-cursor-stream-'));
    client = new MangoClient(dataDir);
    await client.connect();
    collection = client.db('app').collection('items');
    file = join(dataDir, 'app', 'items.json');
  });

  afterEach(async () => {
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  async function seed(count = 5): Promise<void> {
    await collection.insertMany(
      Array.from({ length: count }, (_, i) => ({ n: i + 1, even: (i + 1) % 2 === 0 }))
    );
  }

  /**
   * Cut the file mid-way through a sixth document: the five documents, no commit
   * line, then half a line. The base image is written atomically, so a file like
   * this is corruption (a torn tail after a commit is not; see ndjson-format.test.ts).
   */
  async function truncateTail(): Promise<void> {
    const text = await readFile(file, 'utf-8');
    const end = text.lastIndexOf('["commit"');
    await writeFile(file, `${text.slice(0, end)}{"n":6,"tail":"never fini`);
  }

  describe('early termination', () => {
    it('the corrupt-tail fixture really is unreadable by a full read', async () => {
      await seed();
      await truncateTail();
      await assert.rejects(() => collection.find({}).toArray(), { name: 'MongoRuntimeError' });
    });

    it('limit(n) stops reading once it has n documents', async () => {
      await seed();
      await truncateTail();
      const seen: unknown[] = [];
      for await (const doc of collection.find({}).limit(2)) seen.push(doc.n);
      assert.deepStrictEqual(seen, [1, 2]);
    });

    it('skip + limit stops at skip + limit matches', async () => {
      await seed();
      await truncateTail();
      const seen: unknown[] = [];
      for await (const doc of collection.find({}).skip(2).limit(2)) seen.push(doc.n);
      assert.deepStrictEqual(seen, [3, 4]);
    });

    it('a filtered limit stops at the n-th match', async () => {
      await seed();
      await truncateTail();
      const seen: unknown[] = [];
      for await (const doc of collection.find({ even: true }).limit(1)) seen.push(doc.n);
      assert.deepStrictEqual(seen, [2]);
    });

    it('next() reads only as far as it is asked', async () => {
      await seed();
      await truncateTail();
      const cursor = collection.find({});
      assert.strictEqual((await cursor.next())?.n, 1);
      await cursor.close();
    });

    it('findOne() stops at the first match', async () => {
      await seed();
      await truncateTail();
      assert.strictEqual((await collection.findOne({}))?.n, 1);
      assert.strictEqual((await collection.findOne({ even: true }))?.n, 2);
      assert.strictEqual((await collection.findOne({}, { skip: 3 }))?.n, 4);
      assert.deepStrictEqual(await collection.findOne({}, { projection: { _id: 0, n: 1 } }), {
        n: 1,
      });
    });

    it('findOne() with no match reads to the end and so reports the corrupt tail', async () => {
      await seed();
      await truncateTail();
      await assert.rejects(() => collection.findOne({ n: 999 }), { name: 'MongoRuntimeError' });
    });

    it('a cursor read to the end of a corrupt file throws, rather than ending quietly', async () => {
      await seed();
      await truncateTail();
      await assert.rejects(
        async () => {
          for await (const _doc of collection.find({})) {
            // consume
          }
        },
        { name: 'MongoRuntimeError' }
      );
    });
  });

  describe('queries that cannot stream fall back to the whole file', () => {
    // Each of these needs every document, so each must trip over the corrupt tail.
    it('sort', async () => {
      await seed();
      await truncateTail();
      await assert.rejects(
        async () => {
          for await (const _doc of collection.find({}).sort({ n: -1 }).limit(1)) {
            // consume
          }
        },
        { name: 'MongoRuntimeError' }
      );
    });

    it('$natural: -1', async () => {
      await seed();
      await truncateTail();
      await assert.rejects(
        async () => {
          for await (const _doc of collection.find({}).hint({ $natural: -1 }).limit(1)) {
            // consume
          }
        },
        { name: 'MongoRuntimeError' }
      );
    });

    it('an indexed filter (the always-present _id index)', async () => {
      await seed();
      const first = await collection.findOne({});
      await truncateTail();
      await assert.rejects(
        async () => {
          for await (const _doc of collection.find({ _id: first!._id })) {
            // consume
          }
        },
        { name: 'MongoRuntimeError' }
      );
      await assert.rejects(() => collection.findOne({ _id: first!._id }), {
        name: 'MongoRuntimeError',
      });
    });

    it('a secondary index on the filtered field', async () => {
      await seed();
      await collection.createIndex({ n: 1 });
      await truncateTail();
      await assert.rejects(
        async () => {
          for await (const _doc of collection.find({ n: 1 }).limit(1)) {
            // consume
          }
        },
        { name: 'MongoRuntimeError' }
      );
    });

    it('still returns the right documents, indexed or not', async () => {
      await seed(8);
      await collection.createIndex({ n: 1 });
      const viaIndex: unknown[] = [];
      for await (const doc of collection.find({ n: { $gte: 3, $lte: 5 } })) viaIndex.push(doc.n);
      assert.deepStrictEqual(viaIndex.sort(), [3, 4, 5]);
    });
  });

  describe('counters do not hold the collection', () => {
    it('stats(), estimatedDocumentCount() and countDocuments() agree on a healthy file', async () => {
      await seed(7);
      assert.strictEqual((await collection.stats()).count, 7);
      assert.strictEqual(await collection.estimatedDocumentCount(), 7);
      assert.strictEqual(await collection.countDocuments({ even: true }), 3);
    });

    it('a missing collection counts as zero, in stats() too', async () => {
      const missing = client.db('app').collection('nothing_here');
      assert.strictEqual((await missing.stats()).count, 0);
      assert.strictEqual(await missing.estimatedDocumentCount(), 0);
    });

    it('a corrupt file is an error, not an empty collection', async () => {
      await seed();
      await truncateTail();
      await assert.rejects(() => collection.estimatedDocumentCount(), {
        name: 'MongoRuntimeError',
      });
      await assert.rejects(() => collection.stats(), { name: 'MongoRuntimeError' });
      await assert.rejects(() => collection.countDocuments({}), { name: 'MongoRuntimeError' });
    });
  });

  describe('no lock, and a snapshot', () => {
    it('writes complete while a cursor is open and half-read', async () => {
      await seed(5);
      const live = collection.find({});
      assert.strictEqual((await live.next())?.n, 1);

      // These would hang forever if the open cursor held the collection's write lock.
      await collection.insertOne({ n: 99, even: false });
      await collection.deleteMany({ n: { $lte: 3 } });
      assert.strictEqual(await collection.countDocuments({}), 3);

      // The cursor goes on reading the file as it was when it began.
      const rest: unknown[] = [];
      for await (const doc of live) rest.push(doc.n);
      assert.deepStrictEqual(rest, [2, 3, 4, 5]);
    });

    it('a cursor sees the collection as of its first read, not as of find()', async () => {
      await seed(3);
      const cursor = collection.find({});
      await collection.insertOne({ n: 4, even: true });
      const seen: unknown[] = [];
      for await (const doc of cursor) seen.push(doc.n);
      assert.deepStrictEqual(seen, [1, 2, 3, 4]);
    });
  });

  describe('close and the file handle', () => {
    it('breaking out of for await closes the cursor', async () => {
      await seed();
      const cursor = collection.find({});
      for await (const _doc of cursor) break;
      assert.strictEqual(cursor.closed, true);
      assert.strictEqual(await cursor.next(), null);
    });

    it('close() part-way stops further documents and marks the cursor closed', async () => {
      await seed();
      const cursor = collection.find({});
      assert.strictEqual((await cursor.next())?.n, 1);
      await cursor.close();
      assert.strictEqual(cursor.closed, true);
      assert.strictEqual(await cursor.next(), null);
      assert.strictEqual(await cursor.hasNext(), false);
      assert.deepStrictEqual(await cursor.toArray(), []);
      await cursor.close();
    });

    it('destroying stream() closes the cursor', async () => {
      await seed();
      const cursor = collection.find({});
      const stream = cursor.stream();
      await new Promise((resolve) => stream.once('data', resolve));
      stream.destroy();
      await new Promise((resolve) => setTimeout(resolve, 50));
      assert.strictEqual(cursor.closed, true);
    });

    it('reaching limit closes the cursor without another pull', async () => {
      await seed();
      const cursor = collection.find({}).limit(2);
      await cursor.next();
      await cursor.next();
      assert.strictEqual(cursor.closed, true);
    });

    it('a cursor can be used and re-used for toArray() when it was never iterated', async () => {
      await seed(3);
      const cursor = collection.find({});
      assert.strictEqual((await cursor.toArray()).length, 3);
      assert.strictEqual((await cursor.toArray()).length, 3);
    });
  });

  describe('snapshot (MAN-44): an append does not reach a cursor that has started', () => {
    it('iterating half, inserting, then iterating the rest never yields the new documents', async () => {
      await collection.insertMany(Array.from({ length: 50 }, (_, i) => ({ _id: i })));
      const seen: unknown[] = [];
      for await (const doc of collection.find({})) {
        seen.push(doc._id);
        if (seen.length === 25) {
          await collection.insertOne({ _id: 'late' });
          await collection.insertMany([{ _id: 'late2' }, { _id: 'late3' }]);
        }
      }
      assert.strictEqual(seen.length, 50);
      assert.ok(!seen.includes('late'));
      assert.strictEqual(await collection.countDocuments({}), 53);
    });

    it('a cursor open across a rewrite finishes on the file it opened', async () => {
      await collection.insertMany(Array.from({ length: 50 }, (_, i) => ({ _id: i })));
      const seen: unknown[] = [];
      for await (const doc of collection.find({})) {
        seen.push(doc._id);
        if (seen.length === 25) {
          await collection.deleteMany({ _id: { $gte: 10 } });
          await collection.insertOne({ _id: 'late' });
        }
      }
      assert.deepStrictEqual(
        seen,
        Array.from({ length: 50 }, (_, i) => i)
      );
    });
  });
});
