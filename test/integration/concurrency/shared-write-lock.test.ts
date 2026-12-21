/**
 * MAN-61: every write to one collection queues behind every other write to
 * it, whichever handle, client or aggregation stage makes it.
 *
 * Dual-target: the server serialises writes per document, so each of these
 * ends with the same count on mongod (40, 50, 200).
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

describe(`Writes share one lock per collection (${getTestModeName()})`, () => {
  let client: TestClient;
  let peer: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    peer = result.openPeerClient();
    await client.connect();
    await peer.connect();
  });

  after(async () => {
    await cleanup();
  });

  it('$merge into a collection does not lose concurrent $inc updates', async () => {
    const db = client.db(dbName);
    const target = db.collection('merge_inc_target');
    const source = db.collection('merge_inc_source');
    await target.insertOne({ _id: 0, n: 0 });
    await source.insertOne({ _id: 0, tag: 'merged' });

    const work: Promise<unknown>[] = [];
    for (let i = 0; i < 40; i++) {
      work.push(target.updateOne({ _id: 0 }, { $inc: { n: 1 } }));
    }
    for (let i = 0; i < 5; i++) {
      work.push(
        source.aggregate([{ $merge: { into: 'merge_inc_target', whenMatched: 'merge' } }]).toArray()
      );
    }
    await Promise.all(work);

    const doc = await target.findOne({ _id: 0 });
    assert.strictEqual(doc?.n, 40);
    assert.strictEqual(doc?.tag, 'merged');
  });

  it('a 30-document $merge racing 20 insertOne keeps all 50 documents', async () => {
    const db = client.db(dbName);
    const target = db.collection('merge_insert_target');
    const source = db.collection('merge_insert_source');
    await source.insertMany(
      Array.from({ length: 30 }, (_, i) => ({ _id: `m${i}`, from: 'merge' }))
    );

    const work: Promise<unknown>[] = [
      source.aggregate([{ $merge: { into: 'merge_insert_target' } }]).toArray(),
    ];
    for (let i = 0; i < 20; i++) {
      work.push(target.insertOne({ _id: `i${i}`, from: 'insert' }));
    }
    await Promise.all(work);

    assert.strictEqual(await target.countDocuments(), 50);
  });

  it('two clients on one data folder do not lose concurrent $inc updates', async () => {
    const mine = client.db(dbName).collection('two_clients');
    const theirs = peer.db(dbName).collection('two_clients');
    await mine.insertOne({ _id: 0, n: 0 });

    const work: Promise<unknown>[] = [];
    for (let i = 0; i < 200; i++) {
      work.push((i % 2 === 0 ? mine : theirs).updateOne({ _id: 0 }, { $inc: { n: 1 } }));
    }
    await Promise.all(work);

    assert.strictEqual((await mine.findOne({ _id: 0 }))?.n, 200);
  });

  describe('every mutating entry point, against $inc on another client', () => {
    // Each case writes something of its own, which must all arrive, while
    // 40 $inc on document 0 go through the other client; `n` must reach 40.
    // A new entry point that does not take the shared lock fails here.
    type Coll = ReturnType<TestClient['db']> extends { collection(n: string): infer C } ? C : never;
    interface Case {
      name: string;
      seed?: Record<string, unknown>[];
      /** The i-th write, made through the peer client. */
      write: (
        c: Coll,
        i: number,
        db: ReturnType<TestClient['db']>,
        coll: string
      ) => Promise<unknown>;
      /** Documents expected besides document 0, as a count. */
      expectOthers: number;
      check?: (others: Record<string, unknown>[]) => void;
    }
    const writes = 10;
    const cases: Case[] = [
      {
        name: 'insertOne',
        write: (c, i) => c.insertOne({ _id: `o${i}` }),
        expectOthers: writes,
      },
      {
        name: 'insertMany',
        write: (c, i) => c.insertMany([{ _id: `a${i}` }, { _id: `b${i}` }]),
        expectOthers: writes * 2,
      },
      {
        name: 'updateOne $inc on another document',
        seed: [{ _id: 'other', hits: 0 }],
        write: (c) => c.updateOne({ _id: 'other' }, { $inc: { hits: 1 } }),
        expectOthers: 1,
        check: (others) => assert.strictEqual(others[0].hits, writes),
      },
      {
        name: 'updateOne upsert',
        write: (c, i) => c.updateOne({ _id: `u${i}` }, { $set: { v: i } }, { upsert: true }),
        expectOthers: writes,
      },
      {
        name: 'replaceOne',
        seed: Array.from({ length: writes }, (_, i) => ({ _id: `r${i}`, v: 0 })),
        write: (c, i) => c.replaceOne({ _id: `r${i}` }, { v: 1 }),
        expectOthers: writes,
        check: (others) => assert.ok(others.every((d) => d.v === 1)),
      },
      {
        name: 'deleteOne',
        seed: Array.from({ length: writes + 3 }, (_, i) => ({ _id: `d${i}` })),
        write: (c, i) => c.deleteOne({ _id: `d${i}` }),
        expectOthers: 3,
      },
      {
        name: 'deleteMany',
        seed: Array.from({ length: writes + 3 }, (_, i) => ({ _id: `m${i}`, kill: i < writes })),
        write: (c, i) => c.deleteMany({ _id: `m${i}` }),
        expectOthers: 3,
      },
      {
        name: 'findOneAndUpdate',
        seed: [{ _id: 'other', hits: 0 }],
        write: (c) => c.findOneAndUpdate({ _id: 'other' }, { $inc: { hits: 1 } }),
        expectOthers: 1,
        check: (others) => assert.strictEqual(others[0].hits, writes),
      },
      {
        name: 'findOneAndReplace',
        seed: Array.from({ length: writes }, (_, i) => ({ _id: `f${i}`, v: 0 })),
        write: (c, i) => c.findOneAndReplace({ _id: `f${i}` }, { v: 1 }),
        expectOthers: writes,
        check: (others) => assert.ok(others.every((d) => d.v === 1)),
      },
      {
        name: 'findOneAndDelete',
        seed: Array.from({ length: writes + 3 }, (_, i) => ({ _id: `x${i}` })),
        write: (c, i) => c.findOneAndDelete({ _id: `x${i}` }),
        expectOthers: 3,
      },
      {
        name: 'bulkWrite',
        write: (c, i) => c.bulkWrite([{ insertOne: { document: { _id: `bw${i}` } } }]),
        expectOthers: writes,
      },
      {
        name: '$merge from another collection',
        write: async (_c, i, db, coll) => {
          const src = db.collection(`${coll}_src${i}`);
          await src.insertOne({ _id: `mg${i}` });
          await src.aggregate([{ $merge: { into: coll } }]).toArray();
        },
        expectOthers: writes,
      },
    ];

    for (const c of cases) {
      it(c.name, async () => {
        const coll = `entry_${c.name.replace(/[^a-z]/gi, '_')}`;
        const mine = client.db(dbName).collection(coll);
        const theirs = peer.db(dbName).collection(coll);
        await mine.insertOne({ _id: 0, n: 0 });
        if (c.seed) await mine.insertMany(c.seed);

        const work: Promise<unknown>[] = [];
        for (let i = 0; i < 40; i++) {
          work.push(mine.updateOne({ _id: 0 }, { $inc: { n: 1 } }));
        }
        for (let i = 0; i < writes; i++) {
          work.push(c.write(theirs, i, peer.db(dbName), coll));
        }
        await Promise.all(work);

        assert.strictEqual((await mine.findOne({ _id: 0 }))?.n, 40);
        const others = await mine.find({ _id: { $ne: 0 } } as never).toArray();
        const live = others.filter((d) => d.kill !== true);
        assert.strictEqual(live.length, c.expectOthers);
        c.check?.(live);
      });
    }
  });

  describe('$out replaces the target in one step', () => {
    it('a reader never sees the target empty or partial', async () => {
      const db = client.db(dbName);
      const target = db.collection('out_target');
      const source = db.collection('out_source');
      await target.insertMany(Array.from({ length: 50 }, (_, i) => ({ _id: i, gen: 0 })));
      await source.insertMany(Array.from({ length: 50 }, (_, i) => ({ _id: i, gen: 1 })));

      let done = false;
      const seen: number[] = [];
      const reader = (async () => {
        while (!done) {
          seen.push(await target.countDocuments());
          seen.push((await target.find({}).toArray()).length);
        }
      })();

      for (let round = 0; round < 8; round++) {
        await source.aggregate([{ $out: 'out_target' }]).toArray();
      }
      done = true;
      await reader;

      assert.ok(seen.length > 0, 'the reader ran');
      assert.deepStrictEqual(
        seen.filter((count) => count !== 50),
        [],
        'every read saw all 50 documents'
      );
      assert.strictEqual(await target.countDocuments({ gen: 1 }), 50);
    });

    it('a failing $out leaves the old target as it was', async () => {
      const db = client.db(dbName);
      const target = db.collection('out_dup_target');
      const source = db.collection('out_dup_source');
      await target.insertMany([
        { _id: 'old1', gen: 0 },
        { _id: 'old2', gen: 0 },
      ]);
      await source.insertMany([{ k: 1 }, { k: 2 }]);

      await assert.rejects(
        source.aggregate([{ $addFields: { _id: 'same' } }, { $out: 'out_dup_target' }]).toArray(),
        (error: { code?: number }) => error.code === 11000
      );

      const left = await target.find({}).sort({ _id: 1 }).toArray();
      assert.deepStrictEqual(
        left.map((d) => d._id),
        ['old1', 'old2']
      );
    });

    it('$out of no documents leaves an existing, empty collection', async () => {
      const db = client.db(dbName);
      const target = db.collection('out_none_target');
      const source = db.collection('out_none_source');
      await target.insertOne({ _id: 1 });
      await source.insertOne({ _id: 1 });

      await source
        .aggregate([{ $match: { _id: 'nothing' } }, { $out: 'out_none_target' }])
        .toArray();

      assert.strictEqual(await target.countDocuments(), 0);
      const listed = await db.listCollections({ name: 'out_none_target' }).toArray();
      assert.strictEqual(listed.length, 1);
    });

    it("$out keeps the target collection's indexes", async () => {
      const db = client.db(dbName);
      const target = db.collection('out_idx_target');
      const source = db.collection('out_idx_source');
      await target.createIndex({ email: 1 }, { unique: true });
      await source.insertOne({ email: 'a@x' });

      await source.aggregate([{ $out: 'out_idx_target' }]).toArray();

      await assert.rejects(target.insertOne({ email: 'a@x' }), (error: { code?: number }) => {
        return error.code === 11000;
      });
    });
  });
});
