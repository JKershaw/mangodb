/**
 * countDocuments honours `skip` and `limit` (MAN-74, a piece of MAN-65, finding-86f19d93).
 *
 * `countDocuments(filter)` took no options, so `{ skip: 2 }` returned 3 where mongod
 * returns 1. The driver builds `[$match, $skip, $limit, $group]`, so skip is applied
 * before limit and the server's own $skip/$limit checks apply. Expected values below
 * were probed on mongod 8.2.4 through the driver (6.21), not written from memory:
 *
 *   {skip: 2} -> 1        {limit: 1} -> 1       {skip: 5} -> 0
 *   {skip: 1, limit: 1} -> 1                    {skip: 0} -> 3
 *   {limit: 0}  -> code 15958 "the limit must be positive"   (NOT "no limit")
 *   {skip: -1}  -> code 5107200, {limit: -1} -> code 5107201, {skip: 1.5} -> code 5107200
 *
 * Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { assertServerError } from '../errors/assert-server-error.ts';

type CountWithOptions = (filter: unknown, options?: Record<string, unknown>) => Promise<number>;

describe(`countDocuments skip and limit (${getTestModeName()})`, () => {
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

  /** A fresh collection of three documents; `count` takes the options the types do not yet declare. */
  async function threeDocs() {
    const coll = client.db(dbName).collection(`count_opts_${n++}`);
    await coll.insertMany([
      { _id: 1, v: 1 },
      { _id: 2, v: 2 },
      { _id: 3, v: 3 },
    ]);
    const count = ((filter: unknown, options?: Record<string, unknown>) =>
      (coll as unknown as { countDocuments: CountWithOptions }).countDocuments(
        filter,
        options
      )) as CountWithOptions;
    return { coll, count };
  }

  it('skip drops that many matches before counting', async () => {
    const { count } = await threeDocs();
    assert.strictEqual(await count({}, { skip: 2 }), 1);
    assert.strictEqual(await count({}, { skip: 1 }), 2);
    assert.strictEqual(await count({}, { skip: 0 }), 3);
  });

  it('skip beyond the count gives 0', async () => {
    const { count } = await threeDocs();
    assert.strictEqual(await count({}, { skip: 3 }), 0);
    assert.strictEqual(await count({}, { skip: 5 }), 0);
  });

  it('limit caps the count', async () => {
    const { count } = await threeDocs();
    assert.strictEqual(await count({}, { limit: 1 }), 1);
    assert.strictEqual(await count({}, { limit: 2 }), 2);
    assert.strictEqual(await count({}, { limit: 10 }), 3);
  });

  it('skip is applied before limit', async () => {
    const { count } = await threeDocs();
    assert.strictEqual(await count({}, { skip: 1, limit: 1 }), 1);
    assert.strictEqual(await count({}, { skip: 2, limit: 5 }), 1);
    assert.strictEqual(await count({}, { skip: 3, limit: 1 }), 0);
  });

  it('skip and limit apply to the matches of the filter, not the collection', async () => {
    const { count } = await threeDocs();
    assert.strictEqual(await count({ v: { $gt: 1 } }, { skip: 1 }), 1);
    assert.strictEqual(await count({ v: { $gt: 1 } }, { limit: 1 }), 1);
    assert.strictEqual(await count({ v: { $gt: 5 } }, { skip: 1 }), 0);
  });

  it('skip and limit work when an index serves the filter', async () => {
    const { coll, count } = await threeDocs();
    await coll.createIndex({ v: 1 });
    assert.strictEqual(await count({ v: { $gte: 1 } }, { skip: 1 }), 2);
    assert.strictEqual(await count({ v: { $gte: 1 } }, { limit: 2 }), 2);
  });

  it('counts an empty or missing collection as 0 with skip/limit', async () => {
    const coll = client.db(dbName).collection(`count_opts_missing_${n++}`);
    const count = (coll as unknown as { countDocuments: CountWithOptions }).countDocuments.bind(
      coll
    );
    assert.strictEqual(await count({}, { skip: 1 }), 0);
    assert.strictEqual(await count({}, { limit: 1 }), 0);
  });

  it('limit: 0 is an error, as on the server (it does not mean "no limit")', async () => {
    const { count } = await threeDocs();
    await assertServerError(() => count({}, { limit: 0 }), {
      code: 15958,
      codeName: 'Location15958',
      message: 'the limit must be positive',
    });
  });

  it('a negative or fractional skip and a negative limit are errors, as on the server', async () => {
    const { count } = await threeDocs();
    await assertServerError(() => count({}, { skip: -1 }), {
      code: 5107200,
      codeName: 'Location5107200',
      message: 'invalid argument to $skip stage: Expected a non-negative number in: $skip: -1',
    });
    await assertServerError(() => count({}, { skip: 1.5 }), {
      code: 5107200,
      codeName: 'Location5107200',
      message: 'invalid argument to $skip stage: Expected an integer: $skip: 1.5',
    });
    await assertServerError(() => count({}, { limit: -1 }), {
      code: 5107201,
      codeName: 'Location5107201',
      message: 'invalid argument to $limit stage: Expected a non-negative number in: $limit: -1',
    });
  });
});
