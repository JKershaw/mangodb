/**
 * A `bulkWrite` entry that is not one of the operation kinds is the driver's
 * `MongoInvalidArgumentError`, thrown before anything runs (MAN-74, finding-ab68be2a).
 *
 * `validateOptions('bulkWrite.<kind>')` looked the kind up in a table, so a misspelt
 * `insertone` or `updateOn` hit `undefined.includes` and escaped as a bare TypeError; before
 * the options check such an entry matched no branch and was skipped. Probed on mongod 8.2.4
 * through the driver 6.21: `[{insertone: ...}]`, `[{updateOn: ...}]` and `[{}]` all throw
 * MongoInvalidArgumentError "bulkWrite only supports insertOne, updateOne, updateMany,
 * deleteOne, deleteMany" (the text omits replaceOne, which is accepted), and nothing is
 * written, even by the valid entries before the bad one.
 *
 * Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

type Bulk = (ops: unknown[], options?: Record<string, unknown>) => Promise<unknown>;

describe(`bulkWrite operation kind (${getTestModeName()})`, () => {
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

  const BAD_ENTRIES: Record<string, unknown> = {
    'a misspelt insertOne': { insertone: { document: { _id: 1 } } },
    'a misspelt updateOne': {
      updateOn: { filter: {}, update: { $set: { a: 1 } } },
    },
    'an empty entry': {},
  };

  for (const [what, entry] of Object.entries(BAD_ENTRIES)) {
    for (const ordered of [true, false]) {
      it(`${what} is MongoInvalidArgumentError, not a TypeError (ordered: ${ordered})`, async () => {
        const coll = client.db(dbName).collection(`bulk_kind_${n++}`);
        const bulk = ((ops: unknown[], options?: Record<string, unknown>) =>
          (coll as unknown as { bulkWrite: Bulk }).bulkWrite(ops, options)) as Bulk;
        let caught: unknown;
        try {
          await bulk([{ insertOne: { document: { _id: 0 } } }, entry], { ordered });
        } catch (err) {
          caught = err;
        }
        assert.ok(caught, 'bulkWrite accepted an entry that is no operation');
        const err = caught as Error;
        assert.strictEqual(err.name, 'MongoInvalidArgumentError', err.message);
        assert.strictEqual(
          err.message,
          'bulkWrite only supports insertOne, updateOne, updateMany, deleteOne, deleteMany'
        );
        assert.strictEqual(await coll.countDocuments({}), 0, 'a valid entry before it ran');
      });
    }
  }
});
