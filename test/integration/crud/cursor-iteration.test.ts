/**
 * Cursor iteration (MAN-21): `for await`, next/hasNext/forEach/close/closed
 * and stream() on find() cursors, plus the counters that read a collection
 * only to count or collect.
 *
 * Dual-target: every expectation here was pinned against the real driver
 * (mongodb 6.21), not copied from its docs. Behaviour the driver itself is
 * inconsistent about (what `break` does to a single-batch cursor) is left to
 * the MangoDB-only file, cursor-streaming.test.ts.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { pipeline } from 'node:stream/promises';
import { Writable } from 'node:stream';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
  type Document,
} from '../../test-harness.ts';

async function collect<T>(iterable: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of iterable) out.push(item);
  return out;
}

describe(`Cursor iteration (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  async function seeded(name: string, count = 5): Promise<TestCollection> {
    const collection = client.db(dbName).collection(name);
    await collection.insertMany(
      Array.from({ length: count }, (_, i) => ({ n: i + 1, even: (i + 1) % 2 === 0 }))
    );
    return collection;
  }

  describe('for await', () => {
    it('yields the same documents, in the same order, as toArray()', async () => {
      const collection = await seeded('iter_basic');
      const iterated = await collect(collection.find({}));
      const array = await collection.find({}).toArray();
      assert.deepStrictEqual(iterated, array);
      assert.strictEqual(iterated.length, 5);
    });

    it('yields nothing for an empty or missing collection', async () => {
      const collection = client.db(dbName).collection('iter_missing');
      assert.deepStrictEqual(await collect(collection.find({})), []);
    });

    it('honours skip, limit and projection', async () => {
      const collection = await seeded('iter_modifiers');
      const docs = await collect(
        collection
          .find({}, { projection: { _id: 0, n: 1 } })
          .skip(1)
          .limit(3)
      );
      assert.deepStrictEqual(docs, [{ n: 2 }, { n: 3 }, { n: 4 }]);
    });

    it('applies the filter', async () => {
      const collection = await seeded('iter_filter');
      const docs = await collect(collection.find({ even: true }));
      assert.deepStrictEqual(
        docs.map((d) => d.n),
        [2, 4]
      );
    });

    it('honours sort', async () => {
      const collection = await seeded('iter_sort');
      const docs = await collect(collection.find({}).sort({ n: -1 }));
      assert.deepStrictEqual(
        docs.map((d) => d.n),
        [5, 4, 3, 2, 1]
      );
    });

    it('marks the cursor closed once exhausted', async () => {
      const collection = await seeded('iter_closed');
      const cursor = collection.find({});
      assert.strictEqual(cursor.closed, false);
      await collect(cursor);
      assert.strictEqual(cursor.closed, true);
    });

    it('yields nothing the second time round', async () => {
      const collection = await seeded('iter_twice');
      const cursor = collection.find({}).limit(2);
      assert.strictEqual((await collect(cursor)).length, 2);
      assert.deepStrictEqual(await collect(cursor), []);
    });

    it('closes a cursor that reached its limit', async () => {
      const collection = await seeded('iter_limit_closed');
      const cursor = collection.find({}).sort({ n: 1 }).limit(2);
      await collect(cursor);
      assert.strictEqual(cursor.closed, true);
    });
  });

  describe('next / hasNext', () => {
    it('next() walks the cursor and then returns null', async () => {
      const collection = await seeded('next_walk', 3);
      const cursor = collection.find({}).sort({ n: 1 });
      assert.strictEqual((await cursor.next())?.n, 1);
      assert.strictEqual((await cursor.next())?.n, 2);
      assert.strictEqual((await cursor.next())?.n, 3);
      assert.strictEqual(await cursor.next(), null);
      assert.strictEqual(await cursor.next(), null);
    });

    it('hasNext() does not consume a document', async () => {
      const collection = await seeded('hasnext_peek', 3);
      const cursor = collection.find({}).sort({ n: 1 });
      assert.strictEqual(await cursor.hasNext(), true);
      assert.strictEqual(await cursor.hasNext(), true);
      assert.strictEqual((await cursor.next())?.n, 1);
    });

    it('while (hasNext()) next() visits every document once', async () => {
      const collection = await seeded('hasnext_loop');
      const cursor = collection.find({}).sort({ n: 1 });
      const seen: unknown[] = [];
      while (await cursor.hasNext()) seen.push((await cursor.next())?.n);
      assert.deepStrictEqual(seen, [1, 2, 3, 4, 5]);
      assert.strictEqual(await cursor.hasNext(), false);
      assert.strictEqual(cursor.closed, true);
    });

    it('hasNext() is false on an empty result', async () => {
      const collection = client.db(dbName).collection('hasnext_empty');
      assert.strictEqual(await collection.find({}).hasNext(), false);
    });
  });

  describe('forEach', () => {
    it('visits every document', async () => {
      const collection = await seeded('foreach_all');
      const seen: unknown[] = [];
      await collection
        .find({})
        .sort({ n: 1 })
        .forEach((d) => {
          seen.push(d.n);
        });
      assert.deepStrictEqual(seen, [1, 2, 3, 4, 5]);
    });

    it('stops when the callback returns false', async () => {
      const collection = await seeded('foreach_stop');
      const seen: unknown[] = [];
      await collection
        .find({})
        .sort({ n: 1 })
        .forEach((d) => {
          seen.push(d.n);
          return (d.n as number) < 2 ? undefined : false;
        });
      assert.deepStrictEqual(seen, [1, 2]);
    });

    it('rejects a callback that is not a function', async () => {
      const collection = await seeded('foreach_bad', 1);
      await assert.rejects(
        () => (collection.find({}) as unknown as { forEach(x: unknown): Promise<void> }).forEach(1),
        (err: Error) => {
          assert.strictEqual(err.name, 'MongoInvalidArgumentError');
          assert.strictEqual(err.message, 'Argument "iterator" must be a function');
          return true;
        }
      );
    });
  });

  describe('close', () => {
    it('a cursor closed before use yields nothing', async () => {
      const collection = await seeded('close_early');
      const cursor = collection.find({});
      await cursor.close();
      assert.deepStrictEqual(await collect(cursor), []);
    });
  });

  describe('a cursor that has started', () => {
    for (const [name, apply] of [
      ['sort', (c: ReturnType<TestCollection['find']>) => c.sort({ n: -1 })],
      ['limit', (c: ReturnType<TestCollection['find']>) => c.limit(1)],
      ['skip', (c: ReturnType<TestCollection['find']>) => c.skip(1)],
      ['hint', (c: ReturnType<TestCollection['find']>) => c.hint({ _id: 1 })],
    ] as const) {
      it(`rejects ${name}() with MongoCursorInUseError`, async () => {
        const collection = await seeded(`inuse_${name}`);
        const cursor = collection.find({}).sort({ n: 1 });
        await cursor.next();
        assert.throws(
          () => apply(cursor),
          (err: Error) => {
            assert.strictEqual(err.name, 'MongoCursorInUseError');
            assert.strictEqual(err.message, 'Cursor is already initialized');
            return true;
          }
        );
      });
    }

    it('toArray() returns the documents not yet read', async () => {
      const collection = await seeded('toarray_remainder');
      const cursor = collection.find({}).sort({ n: 1 });
      await cursor.next();
      const rest = await cursor.toArray();
      assert.deepStrictEqual(
        rest.map((d) => d.n),
        [2, 3, 4, 5]
      );
    });
  });

  describe('errors surface at the first read, not at find()', () => {
    it('a negative skip fails on first next()', async () => {
      const collection = await seeded('err_skip', 1);
      const cursor = collection.find({}).skip(-1);
      await assert.rejects(
        () => cursor.next(),
        (err: Error & { code?: number }) => {
          assert.strictEqual(err.name, 'MongoServerError');
          assert.strictEqual(err.code, 2);
          assert.strictEqual(
            err.message,
            "BSON field 'skip' value must be >= 0, actual value '-1'"
          );
          return true;
        }
      );
    });

    it('an unknown hint fails on first next()', async () => {
      const collection = await seeded('err_hint', 1);
      const cursor = collection.find({}).hint('no_such_index');
      await assert.rejects(
        () => cursor.next(),
        (err: Error) => err.name === 'MongoServerError'
      );
    });
  });

  describe('stream()', () => {
    it('emits every document in object mode and closes the cursor', async () => {
      const collection = await seeded('stream_all');
      const cursor = collection.find({}).sort({ n: 1 });
      const seen: unknown[] = [];
      await pipeline(
        cursor.stream(),
        new Writable({
          objectMode: true,
          write(doc, _enc, cb) {
            seen.push((doc as Document).n);
            cb();
          },
        })
      );
      assert.deepStrictEqual(seen, [1, 2, 3, 4, 5]);
      assert.strictEqual(cursor.closed, true);
    });
  });

  describe('iteration equals toArray() for every query shape', () => {
    const filters: Array<[string, Document]> = [
      ['empty', {}],
      ['equality', { even: true }],
      ['range', { n: { $gt: 2, $lt: 5 } }],
      ['$or', { $or: [{ n: 1 }, { n: 5 }] }],
      ['$in', { n: { $in: [2, 3, 99] } }],
      ['by _id (index plan)', { _id: 'fixed-1' }],
      ['nothing matches', { n: 999 }],
    ];
    const shapes: Array<[string, (c: ReturnType<TestCollection['find']>) => unknown]> = [
      ['plain', (c) => c],
      ['skip', (c) => c.skip(1)],
      ['limit', (c) => c.limit(2)],
      ['skip+limit', (c) => c.skip(1).limit(2)],
      ['sort desc', (c) => c.sort({ n: -1 })],
      ['sort+skip+limit', (c) => c.sort({ n: -1 }).skip(1).limit(2)],
    ];

    for (const [filterName, filter] of filters) {
      for (const [shapeName, shape] of shapes) {
        it(`${filterName} / ${shapeName}`, async () => {
          const collection = client.db(dbName).collection('equiv');
          if ((await collection.estimatedDocumentCount()) === 0) {
            await collection.insertMany([
              { _id: 'fixed-1', n: 1, even: false },
              { _id: 'fixed-2', n: 2, even: true },
              { _id: 'fixed-3', n: 3, even: false },
              { _id: 'fixed-4', n: 4, even: true },
              { _id: 'fixed-5', n: 5, even: false },
            ] as unknown as Document[]);
          }
          const iterated = await collect(shape(collection.find(filter)) as AsyncIterable<unknown>);
          const array = await (
            shape(collection.find(filter)) as { toArray(): Promise<unknown[]> }
          ).toArray();
          assert.deepStrictEqual(iterated, array);
        });
      }
    }

    it('$text filters', async () => {
      const collection = client.db(dbName).collection('equiv_text');
      await collection.insertMany([
        { body: 'the quick brown fox' },
        { body: 'a lazy dog' },
        { body: 'quick quick fox' },
      ]);
      await (
        collection as unknown as {
          createIndex(k: Document): Promise<string>;
        }
      ).createIndex({ body: 'text' });
      const iterated = await collect(collection.find({ $text: { $search: 'quick' } }));
      const array = await collection.find({ $text: { $search: 'quick' } }).toArray();
      assert.strictEqual(iterated.length, 2);
      assert.deepStrictEqual(iterated, array);
    });

    it('indexed and hinted queries', async () => {
      const collection = await seeded('equiv_index', 20);
      await (collection as unknown as { createIndex(k: Document): Promise<string> }).createIndex({
        n: 1,
      });
      const filter = { n: { $gte: 5, $lt: 9 } };
      assert.deepStrictEqual(
        await collect(collection.find(filter)),
        await collection.find(filter).toArray()
      );
      assert.deepStrictEqual(
        await collect(collection.find(filter).hint({ n: 1 })),
        await collection.find(filter).hint({ n: 1 }).toArray()
      );
    });

    it('$natural: -1 hint reverses', async () => {
      const collection = await seeded('equiv_natural');
      const iterated = await collect(collection.find({}).hint({ $natural: -1 }));
      assert.deepStrictEqual(
        iterated.map((d) => d.n),
        [5, 4, 3, 2, 1]
      );
    });
  });

  describe('counters agree with find().toArray()', () => {
    it('estimatedDocumentCount, countDocuments and distinct', async () => {
      const collection = client.db(dbName).collection('counters');
      await collection.insertMany(
        Array.from({ length: 12 }, (_, i) => ({
          n: i,
          group: `g${i % 3}`,
          tags: ['a', `t${i % 2}`],
        }))
      );
      const all = await collection.find({}).toArray();
      assert.strictEqual(await collection.estimatedDocumentCount(), all.length);
      assert.strictEqual(await collection.countDocuments(), all.length);
      assert.strictEqual(
        await collection.countDocuments({ group: 'g1' }),
        all.filter((d) => d.group === 'g1').length
      );
      assert.strictEqual(await collection.countDocuments({ n: 999 }), 0);
      assert.deepStrictEqual((await collection.distinct('group')).sort(), ['g0', 'g1', 'g2']);
      assert.deepStrictEqual((await collection.distinct('tags')).sort(), ['a', 't0', 't1']);
      assert.deepStrictEqual(await collection.distinct('group', { n: { $lt: 1 } }), ['g0']);
    });

    it('count zero for a collection that does not exist', async () => {
      const collection = client.db(dbName).collection('counters_missing');
      assert.strictEqual(await collection.estimatedDocumentCount(), 0);
      assert.strictEqual(await collection.countDocuments({}), 0);
      assert.deepStrictEqual(await collection.distinct('x'), []);
    });
  });
});
