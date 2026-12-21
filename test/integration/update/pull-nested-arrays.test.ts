/**
 * `$pull` with an operator condition tests each element as a field value, so an element that is
 * itself an array is searched too (MAN-64). Expected results taken from mongod 8.2.4: the
 * matcher's `$elemMatch` does not descend, `$pull` does.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

describe(`$pull on nested arrays (${getTestModeName()})`, () => {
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

  const cases: Array<[string, Record<string, unknown>, unknown[]]> = [
    ['$gt: 2', { $gt: 2 }, [[1], 1]],
    ['$eq: 5', { $eq: 5 }, [[1], 1]],
    ['$in: [5]', { $in: [5] }, [[1], 1]],
    ['$lt: 9', { $lt: 9 }, []],
    ['$ne: 5', { $ne: 5 }, [[5], 5]],
    ['$gte: [5]', { $gte: [5] }, [[1], 5, 1]],
  ];

  for (const [label, condition, expected] of cases) {
    it(`$pull {${label}} from [[5], [1], 5, 1]`, async () => {
      const collection = client.db(dbName).collection<{ _id: number; a: unknown[] }>('pull_nested');
      await collection.deleteMany({});
      await collection.insertOne({ _id: 1, a: [[5], [1], 5, 1] });
      await collection.updateOne({ _id: 1 }, { $pull: { a: condition } } as never);
      const doc = await collection.findOne({ _id: 1 });
      assert.deepStrictEqual(doc?.a, expected);
    });
  }
});
