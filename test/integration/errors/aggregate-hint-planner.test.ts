/**
 * The planner text of an aggregate's bad-hint error prints what the server pushed into the
 * query (MAN-74, finding-72bd1e3f). Probed on mongod 8.2.4 through the driver 6.21, hint
 * 'bogus_1' on a collection that exists:
 *
 *   [$match {a:1}]                      Tree: a $eq 1          Sort: {}
 *   [$match {a:1}, $sort {a:1}]         Tree: a $eq 1          Sort: { a: 1 }
 *   [$match {a:1}, $sort, $limit 2]     ns=<db>.<coll> limit=2 Sort: { a: 1 }
 *   [$match {a:1}, $limit 2]            ns=<db>.<coll> limit=2 Sort: {}
 *   [$sort {a:1}]                       Tree: $and             Sort: { a: 1 }
 *
 * A later `$project` or `$group` also prints a projection (`Proj:`); that is not reproduced.
 *
 * Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

type Agg = (
  pipeline: unknown[],
  options: Record<string, unknown>
) => { toArray(): Promise<unknown> };

describe(`aggregate hint planner text (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    await client.db(dbName).collection('agg_hint_planner').insertOne({ _id: 1, a: 1 });
  });

  after(async () => {
    await cleanup();
  });

  const CASES: Array<{ name: string; pipeline: unknown[]; head: string; sort: string }> = [
    { name: '$match', pipeline: [{ $match: { a: 1 } }], head: 'Tree: a $eq 1', sort: '{}' },
    {
      name: '$match, $sort',
      pipeline: [{ $match: { a: 1 } }, { $sort: { a: 1 } }],
      head: 'Tree: a $eq 1',
      sort: '{ a: 1 }',
    },
    {
      name: '$match, $sort, $limit',
      pipeline: [{ $match: { a: 1 } }, { $sort: { a: 1 } }, { $limit: 2 }],
      head: ' limit=2Tree: a $eq 1',
      sort: '{ a: 1 }',
    },
    {
      name: '$match, $limit',
      pipeline: [{ $match: { a: 1 } }, { $limit: 2 }],
      head: ' limit=2Tree: a $eq 1',
      sort: '{}',
    },
    { name: '$sort', pipeline: [{ $sort: { a: 1 } }], head: 'Tree: $and', sort: '{ a: 1 }' },
  ];

  for (const { name, pipeline, head, sort } of CASES) {
    it(`[${name}] prints what the server planned`, async () => {
      const coll = client.db(dbName).collection('agg_hint_planner');
      let caught: unknown;
      try {
        await (coll as unknown as { aggregate: Agg })
          .aggregate(pipeline, { hint: 'bogus_1' })
          .toArray();
      } catch (err) {
        caught = err;
      }
      const err = caught as { code?: number; message?: string } | undefined;
      assert.ok(err, 'aggregate accepted a hint naming no index');
      assert.strictEqual(err.code, 2);
      const message = String(err.message);
      assert.ok(message.includes(`agg_hint_planner${head}\n`), message);
      assert.ok(message.includes(`\nSort: ${sort}\n`), message);
    });
  }
});
