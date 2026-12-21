/**
 * MangoDB only: `dropIndexes(names)` is not a driver method (the driver's `dropIndexes` takes
 * options and drops everything), so there is no server to compare it with. It goes through
 * `dropIndex`, which does nothing for an index that does not exist, as on MongoDB 8.3
 * (`dropIndex` itself is covered on both targets in test/integration/errors/write-index.test.ts).
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { MangoClient } from '../../src/index.ts';

describe('dropIndexes with a name that does not exist', () => {
  let dir: string;
  let client: MangoClient;

  before(async () => {
    dir = await fs.mkdtemp(path.join(os.tmpdir(), 'mangodb-dropidx-'));
    client = new MangoClient(dir);
    await client.connect();
  });

  after(async () => {
    await client.close();
    await fs.rm(dir, { recursive: true, force: true });
  });

  async function indexed() {
    const coll = client.db('t').collection(`c_${Math.random().toString(36).slice(2)}`);
    await coll.insertOne({ a: 1, b: 1 });
    await coll.createIndex({ a: 1 });
    await coll.createIndex({ b: 1 });
    return coll;
  }

  it('ignores the missing name and drops the others', async () => {
    const coll = await indexed();
    await coll.dropIndexes(['nope_1', 'a_1']);
    assert.deepStrictEqual(
      (await coll.indexes()).map((i) => i.name),
      ['_id_', 'b_1']
    );
  });

  it('changes nothing when every name is missing', async () => {
    const coll = await indexed();
    await coll.dropIndexes(['nope_1']);
    assert.deepStrictEqual(
      (await coll.indexes()).map((i) => i.name),
      ['_id_', 'a_1', 'b_1']
    );
  });

  it('still refuses to drop _id_', async () => {
    const coll = await indexed();
    await assert.rejects(() => coll.dropIndexes(['_id_']), { code: 72 });
  });
});
