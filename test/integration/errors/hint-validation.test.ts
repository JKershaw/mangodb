/**
 * A hint naming no index is rejected on every method that takes one (MAN-74, a piece of
 * MAN-65, finding-86f19d93). Before, only a cursor's `.hint()` was checked: `updateOne(...,
 * {hint: 'bogus_1'})`, `find(f, {hint})`, `countDocuments`, `distinct`, `aggregate`,
 * `delete*`, `replaceOne`, `findOneAnd*` and bulk operations all accepted it.
 *
 * Probed on mongod 8.2.4 through the driver 6.21 (every method below, each with `hint:
 * 'bogus_1'`): code 2, `error processing query: ns=<db>.<coll>Tree: ... planner returned
 * error :: caused by :: hint provided does not correspond to an existing index`.
 *   - the command verbs (find, findOne, count, distinct, aggregate, findOneAnd*) carry
 *     codeName BadValue; the write verbs (update*, replaceOne, delete*) carry no codeName;
 *     bulkWrite throws MongoBulkWriteError with code 2.
 *   - `$natural`, `_id_`, `{_id: 1}` and a real index (by name or key pattern) are valid.
 *   - an empty collection rejects it too. A collection that was never created accepts it on
 *     every method (nothing to plan; probed one fresh collection per method), except an
 *     upsert, which creates the collection and so rejects it.
 *
 * Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';

type Hint = string | Record<string, unknown>;
type Loose = Record<string, (...args: unknown[]) => unknown>;

const loose = (c: TestCollection): Loose => c as unknown as Loose;

/** Each hint-taking method, called so that its options (or per-operation options) carry `hint`. */
const HINT_METHODS: Array<{
  name: string;
  /** Command verbs report codeName BadValue; write verbs and bulk report none. */
  kind: 'command' | 'write' | 'bulk';
  run: (c: Loose, hint: Hint) => Promise<unknown>;
}> = [
  {
    name: 'find',
    kind: 'command',
    run: async (c, hint) => (c.find({}, { hint }) as { toArray(): Promise<unknown> }).toArray(),
  },
  { name: 'findOne', kind: 'command', run: async (c, hint) => c.findOne({}, { hint }) },
  {
    name: 'countDocuments',
    kind: 'command',
    run: async (c, hint) => c.countDocuments({}, { hint }),
  },
  { name: 'distinct', kind: 'command', run: async (c, hint) => c.distinct('a', {}, { hint }) },
  {
    name: 'aggregate',
    kind: 'command',
    run: async (c, hint) =>
      (c.aggregate([{ $match: {} }], { hint }) as { toArray(): Promise<unknown> }).toArray(),
  },
  {
    name: 'updateOne',
    kind: 'write',
    run: async (c, hint) => c.updateOne({ _id: 1 }, { $set: { x: 1 } }, { hint }),
  },
  {
    name: 'updateMany',
    kind: 'write',
    run: async (c, hint) => c.updateMany({}, { $set: { x: 1 } }, { hint }),
  },
  {
    name: 'replaceOne',
    kind: 'write',
    run: async (c, hint) => c.replaceOne({ _id: 1 }, { a: 'z' }, { hint }),
  },
  { name: 'deleteOne', kind: 'write', run: async (c, hint) => c.deleteOne({ _id: 99 }, { hint }) },
  {
    name: 'deleteMany',
    kind: 'write',
    run: async (c, hint) => c.deleteMany({ _id: 99 }, { hint }),
  },
  {
    name: 'findOneAndUpdate',
    kind: 'command',
    run: async (c, hint) => c.findOneAndUpdate({ _id: 1 }, { $set: { x: 1 } }, { hint }),
  },
  {
    name: 'findOneAndReplace',
    kind: 'command',
    run: async (c, hint) => c.findOneAndReplace({ _id: 1 }, { a: 'z' }, { hint }),
  },
  {
    name: 'findOneAndDelete',
    kind: 'command',
    run: async (c, hint) => c.findOneAndDelete({ _id: 99 }, { hint }),
  },
  {
    name: 'bulkWrite updateOne',
    kind: 'bulk',
    run: async (c, hint) =>
      c.bulkWrite([{ updateOne: { filter: { _id: 1 }, update: { $set: { x: 1 } }, hint } }]),
  },
  {
    name: 'bulkWrite updateMany',
    kind: 'bulk',
    run: async (c, hint) =>
      c.bulkWrite([{ updateMany: { filter: {}, update: { $set: { x: 1 } }, hint } }]),
  },
  {
    name: 'bulkWrite replaceOne',
    kind: 'bulk',
    run: async (c, hint) =>
      c.bulkWrite([{ replaceOne: { filter: { _id: 1 }, replacement: { a: 'z' }, hint } }]),
  },
  {
    name: 'bulkWrite deleteOne',
    kind: 'bulk',
    run: async (c, hint) => c.bulkWrite([{ deleteOne: { filter: { _id: 99 }, hint } }]),
  },
  {
    name: 'bulkWrite deleteMany',
    kind: 'bulk',
    run: async (c, hint) => c.bulkWrite([{ deleteMany: { filter: { _id: 99 }, hint } }]),
  },
];

const HINT_MESSAGE =
  /^error processing query: ns=[\s\S]*planner returned error :: caused by :: hint provided does not correspond to an existing index$/;

async function caught(fn: () => Promise<unknown>): Promise<Record<string, unknown> | undefined> {
  try {
    await fn();
  } catch (err) {
    return err as Record<string, unknown>;
  }
  return undefined;
}

describe(`hint is validated on every method that takes one (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let n = 0;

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

  async function fresh(): Promise<{ coll: TestCollection; c: Loose }> {
    const coll = client.db(dbName).collection(`hint_${n++}`);
    await coll.insertMany([
      { _id: 1, a: 'a' },
      { _id: 2, a: 'A' },
      { _id: 3, a: 'b' },
    ]);
    await coll.createIndex({ a: 1 });
    return { coll, c: loose(coll) };
  }

  for (const m of HINT_METHODS) {
    it(`${m.name} rejects hint 'bogus_1' with code 2`, async () => {
      const { c } = await fresh();
      const err = await caught(() => m.run(c, 'bogus_1'));
      assert.ok(err, `${m.name} accepted a hint naming no index`);
      assert.strictEqual(err.code, 2, `${m.name}: code (message: ${String(err.message)})`);
      assert.match(
        String(err.message),
        /planner returned error :: caused by :: hint provided does not correspond to an existing index$/
      );
      assert.match(String(err.message), /^error processing query: ns=/);
      if (m.kind === 'bulk') {
        assert.strictEqual(err.name, 'MongoBulkWriteError');
      } else {
        assert.strictEqual(err.name, 'MongoServerError');
        assert.strictEqual(err.codeName, m.kind === 'command' ? 'BadValue' : undefined);
      }
    });

    it(`${m.name} rejects a key-pattern hint that matches no index`, async () => {
      const { c } = await fresh();
      const err = await caught(() => m.run(c, { zzz: 1 }));
      assert.ok(err, `${m.name} accepted a key pattern naming no index`);
      assert.strictEqual(err.code, 2);
    });

    it(`${m.name} accepts $natural, _id_, {_id: 1}, an index name and a key pattern`, async () => {
      for (const hint of [{ $natural: 1 }, '_id_', { _id: 1 }, 'a_1', { a: 1 }] as Hint[]) {
        const { c } = await fresh();
        const err = await caught(() => m.run(c, hint));
        assert.strictEqual(err, undefined, `${m.name} rejected hint ${JSON.stringify(hint)}`);
      }
    });
  }

  it('a rejected write changes nothing', async () => {
    const { coll, c } = await fresh();
    for (const m of HINT_METHODS.filter((x) => x.kind !== 'command')) {
      await caught(() => m.run(c, 'bogus_1'));
    }
    const docs = await coll.find({}, { sort: { _id: 1 } }).toArray();
    assert.deepStrictEqual(docs, [
      { _id: 1, a: 'a' },
      { _id: 2, a: 'A' },
      { _id: 3, a: 'b' },
    ]);
  });

  it('an empty collection rejects a bad hint too', async () => {
    for (const m of HINT_METHODS) {
      const coll = client.db(dbName).collection(`hint_empty_${n++}`);
      await coll.insertOne({ _id: 9 });
      await coll.deleteOne({ _id: 9 });
      const err = await caught(() => m.run(loose(coll), 'bogus_1'));
      assert.ok(err, `${m.name} on an empty collection accepted a bad hint`);
      assert.strictEqual(err.code, 2);
    }
  });

  it('a collection that was never created accepts a bad hint: there is no plan to check', async () => {
    for (const m of HINT_METHODS) {
      const coll = client.db(dbName).collection(`hint_never_${n++}`);
      const err = await caught(() => m.run(loose(coll), 'bogus_1'));
      assert.strictEqual(err, undefined, `${m.name} on a missing collection rejected the hint`);
    }
  });

  it('updateOne with upsert on a collection that was never created rejects a bad hint', async () => {
    const coll = client.db(dbName).collection(`hint_never_${n++}`);
    const err = await caught(async () =>
      loose(coll).updateOne({ _id: 1 }, { $set: { x: 1 } }, { hint: 'bogus_1', upsert: true })
    );
    assert.ok(err);
    assert.strictEqual(err.code, 2);
  });

  it('a cursor .hint() keeps rejecting a bad hint', async () => {
    const { coll } = await fresh();
    const err = await caught(() => coll.find({}).hint('bogus_1').toArray());
    assert.ok(err);
    assert.strictEqual(err.code, 2);
    assert.match(String(err.message), HINT_MESSAGE);
  });
});
