/**
 * Indexed query results must match a full scan (MAN-51).
 *
 * Two ways the index path used to return fewer rows than a scan:
 * 1. Index data was built once per client and never noticed writes made by
 *    another client (another process) on the same data folder.
 * 2. A regex on an indexed field was looked up as if it were an exact value.
 *
 * Each test checks the indexed query against expected rows and against the
 * same filter run on an unindexed twin of the collection (`scan-baseline.ts`),
 * which is a full scan whatever the query analyzer plans. On MongoDB the twin
 * is an unindexed collection, which scans too.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { ScanBaseline, scanOnTwin } from './scan-baseline.ts';

type Doc = { _id: string; k?: number; name?: string };

async function ids(
  collection: TestCollection<Doc>,
  filter: Record<string, unknown>
): Promise<string[]> {
  const docs = await collection.find(filter).toArray();
  return docs.map((d) => d._id).sort();
}

let baseline: ScanBaseline;

async function assertMatchesScan(
  collection: TestCollection<Doc>,
  filter: Record<string, unknown>,
  expected: string[]
): Promise<void> {
  const indexed = await ids(collection, filter);
  const twin = await baseline.scanOf(collection);
  const scanned = await scanOnTwin(twin, filter, JSON.stringify(filter), () => ids(twin, filter));
  assert.deepStrictEqual(scanned, expected, 'scan result');
  assert.deepStrictEqual(indexed, scanned, 'indexed result must match the scan');
}

describe(`Index results match a scan (${getTestModeName()})`, () => {
  let client: TestClient;
  let peer: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    baseline = new ScanBaseline(client.db(dbName));
    peer = result.openPeerClient();
    await peer.connect();
  });

  after(async () => {
    await cleanup();
  });

  describe("another client's writes", () => {
    it("finds a row another client inserted after this client's index was built", async () => {
      const mine = client.db(dbName).collection<Doc>('peer_insert');
      const theirs = peer.db(dbName).collection<Doc>('peer_insert');

      await mine.createIndex({ k: 1 });
      await mine.insertOne({ _id: 'a', k: 1 });
      // Query once so this client builds its index data
      assert.deepStrictEqual(await ids(mine, { k: 1 }), ['a']);

      await theirs.insertOne({ _id: 'b', k: 1 });

      await assertMatchesScan(mine, { k: 1 }, ['a', 'b']);
      await assertMatchesScan(mine, { k: { $gte: 1 } }, ['a', 'b']);
      const one = await mine.findOne({ k: 1, _id: 'b' });
      assert.strictEqual(one?._id, 'b');
    });

    it('sees an indexed field another client updated', async () => {
      const mine = client.db(dbName).collection<Doc>('peer_update');
      const theirs = peer.db(dbName).collection<Doc>('peer_update');

      await mine.createIndex({ k: 1 });
      await mine.insertMany([
        { _id: 'a', k: 1 },
        { _id: 'b', k: 2 },
      ]);
      assert.deepStrictEqual(await ids(mine, { k: 1 }), ['a']);

      await theirs.updateOne({ _id: 'a' }, { $set: { k: 2 } });

      await assertMatchesScan(mine, { k: 1 }, []);
      await assertMatchesScan(mine, { k: 2 }, ['a', 'b']);
    });

    it('drops a row another client deleted', async () => {
      const mine = client.db(dbName).collection<Doc>('peer_delete');
      const theirs = peer.db(dbName).collection<Doc>('peer_delete');

      await mine.createIndex({ k: 1 });
      await mine.insertMany([
        { _id: 'a', k: 1 },
        { _id: 'b', k: 1 },
      ]);
      assert.deepStrictEqual(await ids(mine, { k: 1 }), ['a', 'b']);

      await theirs.deleteOne({ _id: 'a' });

      await assertMatchesScan(mine, { k: 1 }, ['b']);
    });

    it("still sees this client's own writes", async () => {
      const mine = client.db(dbName).collection<Doc>('own_writes');

      await mine.createIndex({ k: 1 });
      await mine.insertOne({ _id: 'a', k: 1 });
      assert.deepStrictEqual(await ids(mine, { k: 1 }), ['a']);

      await mine.insertOne({ _id: 'b', k: 1 });
      await mine.updateOne({ _id: 'a' }, { $set: { k: 3 } });
      await mine.insertOne({ _id: 'c', k: 1 });
      await mine.deleteOne({ _id: 'c' });

      await assertMatchesScan(mine, { k: 1 }, ['b']);
      await assertMatchesScan(mine, { k: 3 }, ['a']);
    });
  });

  describe('regex on an indexed field', () => {
    it('matches an _id regex by pattern', async () => {
      const collection = client.db(dbName).collection<Doc>('regex_id');
      await collection.insertMany([
        { _id: 'user-1', k: 1 },
        { _id: 'user-2', k: 2 },
        { _id: 'team-1', k: 3 },
      ]);

      await assertMatchesScan(collection, { _id: /^user-/ }, ['user-1', 'user-2']);
      await assertMatchesScan(collection, { _id: { $in: [/-1$/] } }, ['team-1', 'user-1']);
      await assertMatchesScan(collection, { _id: /^user-/, k: 2 }, ['user-2']);
      const one = await collection.findOne({ _id: /^team-/ } as Record<string, unknown>);
      assert.strictEqual(one?._id, 'team-1');
    });

    it('matches a regex on a secondary indexed field by pattern', async () => {
      const collection = client.db(dbName).collection<Doc>('regex_field');
      await collection.createIndex({ name: 1 });
      await collection.createIndex({ k: 1 });
      await collection.insertMany([
        { _id: 'a', name: 'alice', k: 1 },
        { _id: 'b', name: 'bob', k: 1 },
        { _id: 'c', name: 'alfred', k: 2 },
      ]);

      await assertMatchesScan(collection, { name: /^al/ }, ['a', 'c']);
      await assertMatchesScan(collection, { name: { $in: [/^b/] } }, ['b']);
      // The regex field falls back to filtering; the k index still applies
      await assertMatchesScan(collection, { name: /^al/, k: 1 }, ['a']);
    });
  });
});
