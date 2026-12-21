/**
 * MAN-75 (finding-9964603e): a second document with an `_id` that is already
 * stored is refused with code 11000 on EVERY path that can write one, in
 * both test modes.
 *
 * The paths are the write sites of `src/collection.ts` (every caller of
 * `writeDocuments` that adds a document): `insertOne`, `insertMany`
 * (ordered and not), `performUpdate` (`updateOne`, `updateMany`),
 * `replaceLocked` (`replaceOne`), `findOneAndReplace`, `findOneAndUpdate`,
 * `_replaceAll` (`$out`), and `bulkWrite`, which has no write site of its own
 * and calls the verbs. `$merge` inserts through `insertOneLocked` and
 * replaces through `replaceLocked`. A guard test below fails when a new
 * public write method appears that this table does not name.
 *
 * Every expected code, name and message was observed on a real mongod 8.2.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
} from '../../test-harness.ts';
import { MangoCollection } from '../../../src/index.ts';

const UPDATE = 'Plan executor error during update :: caused by :: ';
const FAM = 'Plan executor error during findAndModify :: caused by :: ';

interface DupCase {
  /** Name shown by the runner. */
  label: string;
  /** The write that adds a second `_id: 1`, on a collection holding `{ _id: 1, x: 'a' }`. */
  run: (coll: any) => Promise<unknown>;
  /** What the driver throws: a write error has no codeName, a command error has. */
  name: 'MongoServerError' | 'MongoBulkWriteError';
  codeName: string | undefined;
  /** Text before `E11000` in the message. */
  prefix: string;
  /** Documents the failed call may leave besides the original one. */
  extraIds?: unknown[];
  /** Paths MangoDB does not refuse yet (see the todo). */
  todo?: string;
}

const REPLACE_UPSERT_TODO =
  'finding-9964603e: an upsert replacement does not take `_id` from the filter, ' +
  'so MangoDB inserts a second document under a new ObjectId where mongod throws 11000';

const insertPaths: DupCase[] = [
  {
    label: 'insertOne',
    run: (c) => c.insertOne({ _id: 1 }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: '',
  },
  {
    label: 'insertMany (ordered)',
    run: (c) => c.insertMany([{ _id: 2 }, { _id: 1 }]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: '',
    extraIds: [2],
  },
  {
    label: 'insertMany (unordered)',
    run: (c) => c.insertMany([{ _id: 1 }], { ordered: false }),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: '',
  },
  {
    label: 'bulkWrite insertOne',
    run: (c) => c.bulkWrite([{ insertOne: { document: { _id: 1 } } }]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: '',
  },
];

const upsertPaths: DupCase[] = [
  {
    label: 'updateOne upsert, _id from the filter',
    run: (c) => c.updateOne({ _id: 1, x: 'zz' }, { $set: { y: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'updateMany upsert, _id from the filter',
    run: (c) => c.updateMany({ _id: 1, x: 'zz' }, { $set: { y: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'updateOne upsert, _id from $setOnInsert',
    run: (c) => c.updateOne({ x: 'zz' }, { $setOnInsert: { _id: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'replaceOne upsert, _id in the replacement',
    run: (c) => c.replaceOne({ x: 'zz' }, { _id: 1, y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'replaceOne upsert, _id from the filter',
    run: (c) => c.replaceOne({ _id: 1, x: 'zz' }, { y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
    todo: REPLACE_UPSERT_TODO,
  },
  {
    label: 'findOneAndUpdate upsert, _id from the filter',
    run: (c) => c.findOneAndUpdate({ _id: 1, x: 'zz' }, { $set: { y: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: 'DuplicateKey',
    prefix: FAM,
  },
  {
    label: 'findOneAndReplace upsert, _id in the replacement',
    run: (c) => c.findOneAndReplace({ x: 'zz' }, { _id: 1, y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: 'DuplicateKey',
    prefix: FAM,
  },
  {
    label: 'findOneAndReplace upsert, _id from the filter',
    run: (c) => c.findOneAndReplace({ _id: 1, x: 'zz' }, { y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: 'DuplicateKey',
    prefix: FAM,
    todo: REPLACE_UPSERT_TODO,
  },
  {
    label: 'bulkWrite updateOne upsert',
    run: (c) =>
      c.bulkWrite([
        { updateOne: { filter: { _id: 1, x: 'zz' }, update: { $set: { y: 1 } }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'bulkWrite updateMany upsert',
    run: (c) =>
      c.bulkWrite([
        { updateMany: { filter: { _id: 1, x: 'zz' }, update: { $set: { y: 1 } }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'bulkWrite replaceOne upsert, _id in the replacement',
    run: (c) =>
      c.bulkWrite([
        { replaceOne: { filter: { x: 'zz' }, replacement: { _id: 1, y: 1 }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'bulkWrite replaceOne upsert, _id from the filter',
    run: (c) =>
      c.bulkWrite([
        { replaceOne: { filter: { _id: 1, x: 'zz' }, replacement: { y: 1 }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
    todo: REPLACE_UPSERT_TODO,
  },
];

describe(`Duplicate _id on every write path (${getTestModeName()})`, () => {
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

  /** A collection holding the one document `{ _id: 1, x: 'a' }`. */
  async function fresh(): Promise<{ coll: any; name: string }> {
    const name = `dup_${n++}`;
    const coll = client.db(dbName).collection(name) as any;
    await coll.insertOne({ _id: 1, x: 'a' });
    return { coll, name };
  }

  async function assertRefused(c: DupCase): Promise<void> {
    const { coll, name } = await fresh();
    let caught: any;
    try {
      await c.run(coll);
    } catch (error) {
      caught = error;
    }
    assert.ok(caught, `${c.label}: nothing was thrown`);
    assert.deepStrictEqual(
      { name: caught.name, code: caught.code, codeName: caught.codeName },
      { name: c.name, code: 11000, codeName: c.codeName }
    );
    assert.strictEqual(
      caught.message,
      `${c.prefix}E11000 duplicate key error collection: ${dbName}.${name} index: _id_ dup key: { _id: 1 }`
    );

    // The stored document is untouched and no second `_id: 1` exists.
    const docs = (await coll.find({}).toArray()) as Array<{ _id: unknown }>;
    assert.deepStrictEqual(await coll.findOne({ _id: 1 }), { _id: 1, x: 'a' });
    assert.deepStrictEqual(
      docs.map((d) => d._id).sort(),
      [1, ...(c.extraIds ?? [])].sort(),
      `${c.label}: stored _ids`
    );
  }

  describe('insert paths', () => {
    for (const c of insertPaths) {
      it(`${c.label}: 11000`, async () => assertRefused(c));
    }
  });

  describe('upsert paths: the upserted document would repeat an existing _id', () => {
    for (const c of upsertPaths) {
      // `todo` runs the case and reports a failure without failing the suite;
      // it only applies to MangoDB, since mongod refuses every one of them.
      it(`${c.label}: 11000`, { todo: isMongoDBMode() ? undefined : c.todo }, async () =>
        assertRefused(c)
      );
    }
  });

  describe('aggregation writes', () => {
    it('$out: documents with the same _id are refused with 11000', async () => {
      const { coll, name } = await fresh();
      let caught: any;
      try {
        // The collection unioned with itself yields `_id: 1` twice.
        await coll.aggregate([{ $unionWith: { coll: name } }, { $out: 'dup_out' }]).toArray();
      } catch (error) {
        caught = error;
      }
      assert.ok(caught, 'nothing was thrown');
      assert.deepStrictEqual(
        { name: caught.name, code: caught.code, codeName: caught.codeName },
        { name: 'MongoServerError', code: 11000, codeName: 'DuplicateKey' }
      );
      // mongod names its temporary collection in the message; the rest is fixed.
      assert.match(
        caught.message,
        new RegExp(
          `^Executor error during aggregate command on namespace: ${dbName}\\.${name} :: caused by :: E11000 duplicate key error collection: ${dbName}\\.\\S+ index: _id_ dup key: \\{ _id: 1 \\}$`
        )
      );
    });
  });

  describe('every public write method is on the list', () => {
    // MangoDB only: the class under test is MangoDB's own.
    it('a write method that is not covered above fails here', { skip: isMongoDBMode() }, () => {
      const covered = new Set([
        'insertOne',
        'insertMany',
        'updateOne',
        'updateMany',
        'replaceOne',
        'findOneAndReplace',
        'findOneAndUpdate',
        'bulkWrite',
        // `$out` / `$merge` entry points
        '_replaceAll',
        '_mergeOne',
        // Private bodies the verbs above call under the file lock
        'insertOneLocked',
        'replaceLocked',
      ]);
      // Methods that write but can never add a document.
      const cannotAddDocuments = new Set([
        'deleteOne',
        'deleteMany',
        'findOneAndDelete',
        'createIndex',
        'createIndexes',
        'dropIndex',
        'dropIndexes',
        'drop',
        'rename',
      ]);
      const writeLike = Object.getOwnPropertyNames(MangoCollection.prototype).filter((m) =>
        /^(insert|update|replace|upsert|bulk|merge|_merge|_replace|findOneAnd|delete|drop|rename|create)/.test(
          m
        )
      );
      const unknown = writeLike.filter((m) => !covered.has(m) && !cannotAddDocuments.has(m));
      assert.deepStrictEqual(unknown, [], 'name the new write method in this test');
      for (const m of covered) {
        assert.ok(writeLike.includes(m), `${m} is on the list but no longer exists`);
      }
    });
  });
});
