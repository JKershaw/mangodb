/**
 * MAN-82, MangoDB only: inserts check `_id` and unique keys against resident
 * key state instead of the stored documents (src/key-state.ts).
 *
 * - B2: `collectWriteErrors` is one body; the array source and the key-state
 *   source give the same errors and the same resulting keys.
 * - B3: the state is never stale: every way the files change is seen.
 * - B4: the state is bounded and evicted state is not kept.
 * The guards the state stands in for are tried at the end of B2's section.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import { randomUUID } from 'node:crypto';
import { chmod, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient, MangoCollection } from '../../../src/index.ts';
import { IndexManager } from '../../../src/index-manager.ts';
import { databaseDir, fileFor } from '../../../src/storage-paths.ts';
import {
  keyStateCount,
  keyStateCounters,
  keyStateKeyCount,
  resetKeyState,
  setKeyStateCap,
} from '../../../src/key-state.ts';
import { isMongoDBMode } from '../../test-harness.ts';

type Doc = Record<string, unknown>;

/** Small deterministic generator (mulberry32), so a failure replays from its seed. */
function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

describe('Key state (MangoDB only)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let client: MangoClient;
  const db = 'kdb';

  beforeEach(async () => {
    dataDir = join(tmpdir(), `mangodb_keystate_${randomUUID()}`);
    await mkdir(dataDir, { recursive: true });
    resetKeyState();
    client = new MangoClient(dataDir);
    await client.connect();
  });

  afterEach(async () => {
    setKeyStateCap();
    resetKeyState();
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  const coll = (name = 'c') => client.db(db).collection<Doc>(name);
  const dataFile = (name = 'c') => fileFor(databaseDir(dataDir, db), name, 'data');
  const codeOf = async (work: Promise<unknown>) => {
    try {
      await work;
    } catch (error) {
      return (error as { code?: number }).code;
    }
    return undefined;
  };

  describe('B2: one validator, two sources', () => {
    interface Scenario {
      name: string;
      indexes: Array<{ key: Record<string, 1 | -1>; options: Record<string, unknown> }>;
      make: (r: () => number) => Doc;
    }
    const pick = <T>(r: () => number, values: T[]): T => values[Math.floor(r() * values.length)];
    const scenarios: Scenario[] = [
      {
        name: 'unique single field',
        indexes: [{ key: { a: 1 }, options: { unique: true } }],
        make: (r) => ({ _id: pick(r, [1, 2, 3, 4, 5, 6]), a: pick(r, [1, 2, 3, 'x', null]) }),
      },
      {
        name: 'unique compound',
        indexes: [{ key: { a: 1, b: -1 }, options: { unique: true } }],
        make: (r) => ({
          _id: pick(r, [1, 2, 3, 4, 5, 6, 7, 8]),
          a: pick(r, [1, 2]),
          b: pick(r, ['p', 'q', null]),
        }),
      },
      {
        name: 'unique multikey',
        indexes: [{ key: { tags: 1 }, options: { unique: true } }],
        make: (r) => ({
          _id: pick(r, [1, 2, 3, 4, 5, 6, 7, 8]),
          tags: pick(r, [['x'], ['y', 'z'], ['x', 'y'], [], 'x', ['z', 'z']]),
        }),
      },
      {
        name: 'unique sparse',
        indexes: [{ key: { s: 1 }, options: { unique: true, sparse: true } }],
        make: (r) => {
          const doc: Doc = { _id: pick(r, [1, 2, 3, 4, 5, 6, 7, 8]) };
          const s = pick(r, [1, 2, undefined, undefined, null]);
          if (s !== undefined) doc.s = s;
          return doc;
        },
      },
      {
        name: 'unique partial',
        indexes: [
          {
            key: { p: 1 },
            options: { unique: true, partialFilterExpression: { flag: true } },
          },
        ],
        make: (r) => ({
          _id: pick(r, [1, 2, 3, 4, 5, 6, 7, 8]),
          p: pick(r, [1, 2, 3]),
          flag: pick(r, [true, false]),
        }),
      },
      {
        name: 'compound with parallel arrays',
        indexes: [{ key: { x: 1, y: 1 }, options: { unique: true } }],
        make: (r) => ({
          _id: pick(r, [1, 2, 3, 4, 5, 6, 7, 8]),
          x: pick(r, [1, 2, [1], [1, 2]]),
          y: pick(r, [1, 2, [3], [3, 4]]),
        }),
      },
      {
        name: 'two unique indexes',
        indexes: [
          { key: { a: 1 }, options: { unique: true } },
          { key: { b: 1 }, options: { unique: true } },
        ],
        make: (r) => ({
          _id: pick(r, [1, 2, 3, 4, 5, 6, 7, 8]),
          a: pick(r, [1, 2, 3]),
          b: pick(r, [1, 2, 3]),
        }),
      },
    ];

    for (const scenario of scenarios) {
      it(`gives the array result on ${scenario.name} (generated, seeded)`, async () => {
        const collection = coll('diff');
        for (const { key, options } of scenario.indexes) {
          await collection.createIndex(key, options);
        }
        const manager = new IndexManager(
          fileFor(databaseDir(dataDir, db), 'diff', 'indexes'),
          db,
          'diff'
        );
        let withErrors = 0;
        for (let seed = 1; seed <= 150; seed++) {
          const r = rng(seed);
          // Stored documents may themselves clash or hold parallel arrays
          // (an older data file): the validator must treat them as it did.
          const stored: Doc[] = Array.from({ length: Math.floor(r() * 6) }, () => scenario.make(r));
          const batch: Doc[] = Array.from({ length: 1 + Math.floor(r() * 5) }, () =>
            scenario.make(r)
          );
          const stopAtFirst = r() < 0.5;

          const sets = await manager.buildKeySets(stored);
          const state = { stamp: 'x', sets };
          const fromArray = await manager.collectWriteErrors(batch, stored, new Set(), stopAtFirst);
          const fromState = await manager.collectWriteErrors(batch, state, new Set(), stopAtFirst);

          const summarize = (errors: typeof fromArray) =>
            errors.map(({ index, error }) => ({
              index,
              code: error.code,
              message: error.message,
              keyValue: (error as { keyValue?: unknown }).keyValue,
              keyPattern: (error as { keyPattern?: unknown }).keyPattern,
            }));
          assert.deepStrictEqual(summarize(fromState), summarize(fromArray), `seed ${seed}`);
          if (fromArray.length > 0) withErrors++;

          // The state ends as the keys of what a write would then hold.
          const failed = new Set(fromArray.map((e) => e.index));
          const last = stopAtFirst && fromArray.length > 0 ? fromArray[0].index : batch.length;
          const accepted = batch.filter((_, i) => i < last && !failed.has(i));
          const expected = await manager.buildKeySets([...stored, ...accepted]);
          assert.deepStrictEqual(
            Object.fromEntries([...sets].map(([k, v]) => [k, [...v].sort()])),
            Object.fromEntries([...expected].map(([k, v]) => [k, [...v].sort()])),
            `keys after, seed ${seed}`
          );
        }
        assert.ok(withErrors > 10, `the generator should provoke errors (got ${withErrors})`);
      });
    }

    it('skips a stored document with parallel arrays and rejects an incoming one (171)', async () => {
      const c = coll();
      await c.createIndex({ x: 1, y: 1 }, { unique: true });
      // An older data file: written by hand, around the validator.
      await mkdir(databaseDir(dataDir, db), { recursive: true });
      await writeFile(dataFile(), JSON.stringify([{ _id: 1, x: [1, 2], y: [3, 4] }]));
      await c.insertOne({ _id: 2, x: 1, y: 3 }); // builds state: stored one has no keys
      assert.strictEqual(await codeOf(c.insertOne({ _id: 3, x: [1], y: [2] })), 171);
      await c.insertOne({ _id: 4, x: 1, y: 4 });
      assert.strictEqual(await codeOf(c.insertOne({ _id: 5, x: 1, y: 4 })), 11000);
    });

    it('rejects a duplicate _id: one handle, another handle, another client, after reopen', async () => {
      const c = coll();
      await c.insertOne({ _id: 1 });
      assert.strictEqual(await codeOf(c.insertOne({ _id: 1 })), 11000);
      assert.strictEqual(await codeOf(coll().insertMany([{ _id: 1 }])), 11000);

      const other = new MangoCollection<Doc>(dataDir, db, 'c');
      assert.strictEqual(await codeOf(other.insertOne({ _id: 1 })), 11000);

      const peer = new MangoClient(dataDir);
      await peer.connect();
      assert.strictEqual(
        await codeOf(peer.db(db).collection<Doc>('c').insertOne({ _id: 1 })),
        11000
      );
      await peer.db(db).collection<Doc>('c').insertOne({ _id: 2 });
      // The peer's write is a write of this process: the next insert sees it.
      assert.strictEqual(await codeOf(c.insertOne({ _id: 2 })), 11000);
      await peer.close();

      // A new process has no state: it reads the files.
      resetKeyState();
      assert.strictEqual(await codeOf(c.insertOne({ _id: 2 })), 11000);
      await c.insertOne({ _id: 3 });
    });

    it('rejects a duplicate unique key across handles, clients and a reopen', async () => {
      const c = coll();
      await c.createIndex({ email: 1 }, { unique: true });
      await c.insertOne({ email: 'a@x' });
      assert.strictEqual(await codeOf(c.insertOne({ email: 'a@x' })), 11000);
      const other = new MangoCollection<Doc>(dataDir, db, 'c');
      assert.strictEqual(await codeOf(other.insertOne({ email: 'a@x' })), 11000);
      await other.insertOne({ email: 'b@x' });
      assert.strictEqual(await codeOf(c.insertOne({ email: 'b@x' })), 11000);
      resetKeyState();
      assert.strictEqual(await codeOf(c.insertOne({ email: 'b@x' })), 11000);
    });

    it('rejects duplicates within one insertMany and applies the ordered / unordered rules', async () => {
      const c = coll();
      await c.createIndex({ k: 1 }, { unique: true });
      await c.insertOne({ k: 0 });
      await assert.rejects(c.insertMany([{ k: 1 }, { k: 1 }, { k: 2 }]), (error: unknown) => {
        const e = error as { code?: number; result?: { insertedCount: number } };
        return e.code === 11000 && e.result?.insertedCount === 1;
      });
      assert.deepStrictEqual((await c.find({}).toArray()).map((d) => d.k).sort(), [0, 1]);
      await assert.rejects(c.insertMany([{ k: 3 }, { k: 3 }, { k: 4 }], { ordered: false }));
      assert.deepStrictEqual((await c.find({}).toArray()).map((d) => d.k).sort(), [0, 1, 3, 4]);
    });

    it('does not keep the key of a document rolled back in the same batch', async () => {
      const c = coll();
      await c.createIndex({ a: 1 }, { unique: true });
      await c.createIndex({ b: 1 }, { unique: true });
      await c.insertOne({ _id: 0, a: 0, b: 0 });
      // Document 1 takes a:5, then fails on b:0; a:5 must be free again for document 2.
      await assert.rejects(
        c.insertMany(
          [
            { _id: 1, a: 5, b: 0 },
            { _id: 2, a: 5, b: 2 },
          ],
          { ordered: false }
        )
      );
      assert.deepStrictEqual(
        (await c.find({ _id: { $in: [1, 2] } }).toArray()).map((d) => d._id),
        [2]
      );
      // ... and the stored one still holds it.
      assert.strictEqual(await codeOf(c.insertOne({ _id: 3, a: 5, b: 3 })), 11000);
      // The rolled-back document's b:0 clash left nothing behind for b:2 either way.
      assert.strictEqual(await codeOf(c.insertOne({ _id: 4, a: 6, b: 2 })), 11000);
      await c.insertOne({ _id: 5, a: 6, b: 6 });
    });

    it('a duplicate key leaves the state as it was (no phantom keys)', async () => {
      const c = coll();
      await c.createIndex({ a: 1 }, { unique: true });
      await c.insertOne({ _id: 1, a: 1 });
      // Fails on _id after (or before) staging a:2: either way a:2 must stay free.
      assert.strictEqual(await codeOf(c.insertOne({ _id: 1, a: 2 })), 11000);
      await c.insertOne({ _id: 2, a: 2 });
      assert.strictEqual(keyStateCounters().builds, 1, 'the failure did not cost the state');
    });

    it('validates warm: no collection read for validation after the first write', async () => {
      const c = coll();
      await c.createIndex({ a: 1 }, { unique: true });
      await c.insertOne({ _id: 1, a: 1 });
      assert.deepStrictEqual(keyStateCounters(), { builds: 1, hits: 0 });
      await c.insertOne({ _id: 2, a: 2 });
      await c.insertMany([
        { _id: 3, a: 3 },
        { _id: 4, a: 4 },
      ]);
      await codeOf(c.insertOne({ _id: 5, a: 4 }));
      assert.deepStrictEqual(keyStateCounters(), { builds: 1, hits: 3 });
      assert.strictEqual(keyStateCount(), 1);
    });
  });

  describe('B3: the state is never stale', () => {
    it('sees a line appended to the file by someone else', async () => {
      const c = coll();
      await c.insertOne({ _id: 1 });
      await c.insertOne({ _id: 2 }); // warm: hit
      assert.strictEqual(keyStateCounters().hits, 1);

      const docs = JSON.parse(await readFile(dataFile(), 'utf-8')) as Doc[];
      docs.push({ _id: 99 });
      await writeFile(dataFile(), JSON.stringify(docs, null, 2));

      assert.strictEqual(await codeOf(c.insertOne({ _id: 99 })), 11000);
      assert.strictEqual(keyStateCounters().builds, 2, 'rebuilt from the files');
    });

    it('sees a unique index created and dropped between inserts', async () => {
      const c = coll();
      await c.insertOne({ _id: 1, a: 1 });
      await c.insertOne({ _id: 2, a: 2 });
      await c.insertOne({ _id: 3, a: 1 }); // no unique index yet: accepted
      await c.deleteOne({ _id: 3 });
      await c.insertOne({ _id: 4, a: 4 }); // warm
      await c.createIndex({ a: 1 }, { unique: true });
      assert.strictEqual(await codeOf(c.insertOne({ _id: 5, a: 1 })), 11000);
      await c.dropIndex('a_1');
      await c.insertOne({ _id: 5, a: 1 });
      await c.createIndex({ a: 1, _id: 1 }, { unique: true });
      assert.strictEqual(await codeOf(c.insertOne({ _id: 5, a: 1 })), 11000);
      await c.insertOne({ _id: 6, a: 1 });
    });

    it('forgets a collection when it is renamed, and learns the moved one', async () => {
      const a = coll('a');
      await a.insertOne({ _id: 1 });
      await a.insertOne({ _id: 2 });
      assert.strictEqual(keyStateCount(), 1);
      const b = await a.rename('b');
      assert.strictEqual(keyStateCount(), 0, 'released, not left to fail the stamp later');
      assert.strictEqual(await codeOf(b.insertOne({ _id: 1 })), 11000);
      // 'a' is gone: a new 'a' starts empty although state for it was resident.
      await coll('a').insertOne({ _id: 1 });
      await coll('a').insertOne({ _id: 2 });
    });

    it('forgets the replaced target of a rename with dropTarget', async () => {
      const target = coll('t');
      await target.insertOne({ _id: 1 });
      await target.insertOne({ _id: 7 }); // warm
      const source = coll('s');
      await source.insertOne({ _id: 2 });
      const renamed = await source.rename('t', { dropTarget: true });
      assert.strictEqual(keyStateCount(), 0, 'the replaced target is released too');
      await renamed.insertOne({ _id: 1 }); // accepted: the old target is gone
      assert.strictEqual(await codeOf(renamed.insertOne({ _id: 2 })), 11000);
    });

    it('forgets a dropped collection', async () => {
      const c = coll();
      await c.insertOne({ _id: 1 });
      await c.insertOne({ _id: 2 });
      assert.strictEqual(keyStateCount(), 1);
      await c.drop();
      assert.strictEqual(keyStateCount(), 0);
      await c.insertOne({ _id: 1 });
      await c.insertOne({ _id: 2 });
    });

    it('forgets every collection of a dropped database', async () => {
      const c = coll();
      await c.insertOne({ _id: 1 });
      await c.insertOne({ _id: 2 });
      assert.strictEqual(keyStateCount(), 1);
      await client.db(db).dropDatabase();
      assert.strictEqual(keyStateCount(), 0);
      await coll().insertOne({ _id: 1 });
      await coll().insertOne({ _id: 2 });
    });

    it('follows $out replacing a warm collection', async () => {
      const target = coll('out');
      await target.insertOne({ _id: 1 });
      await target.insertOne({ _id: 2 });
      const source = coll('src');
      await source.insertMany([{ _id: 10 }, { _id: 11 }]);
      await source.aggregate([{ $out: 'out' }]).toArray();
      await target.insertOne({ _id: 1 }); // gone with the replaced contents
      assert.strictEqual(await codeOf(target.insertOne({ _id: 10 })), 11000);
    });

    it('follows deleteMany, update and replace', async () => {
      const c = coll();
      await c.createIndex({ a: 1 }, { unique: true });
      await c.insertMany([
        { _id: 1, a: 1 },
        { _id: 2, a: 2 },
        { _id: 3, a: 3 },
      ]);
      await c.insertOne({ _id: 4, a: 4 }); // warm
      assert.strictEqual(keyStateCount(), 1);
      await c.deleteMany({ a: { $lt: 3 } });
      assert.strictEqual(keyStateCount(), 0, 'a rewrite releases the state');
      await c.insertOne({ _id: 1, a: 1 }); // previously deleted keys are free
      await c.insertOne({ _id: 2, a: 2 });
      assert.strictEqual(await codeOf(c.insertOne({ _id: 9, a: 3 })), 11000);
      await c.updateOne({ _id: 3 }, { $set: { a: 30 } });
      await c.insertOne({ _id: 9, a: 3 }); // the old key of an updated document is free
      assert.strictEqual(await codeOf(c.insertOne({ _id: 10, a: 30 })), 11000);
      await c.replaceOne({ _id: 9 }, { a: 90 });
      await c.insertOne({ _id: 11, a: 3 });
    });

    it('does not keep the keys of a write that failed', async (t) => {
      if (process.platform === 'win32' || process.getuid?.() === 0) {
        t.skip('needs a folder this process cannot write to');
        return;
      }
      const c = coll();
      await c.insertOne({ _id: 1 });
      await c.insertOne({ _id: 2 }); // warm
      // The read works, the rewrite cannot create its temp file: a failed write.
      await chmod(databaseDir(dataDir, db), 0o500);
      try {
        await assert.rejects(c.insertOne({ _id: 3 }));
      } finally {
        await chmod(databaseDir(dataDir, db), 0o700);
      }
      assert.strictEqual(keyStateCount(), 0, 'state taken by the failed write is not put back');
      await c.insertOne({ _id: 3 }); // not 11000: _id 3 was never stored
      assert.strictEqual(await codeOf(c.insertOne({ _id: 3 })), 11000);
    });
  });

  describe('B4: bounded memory', () => {
    it('stays under the cap with interleaved collections, all still correct', async () => {
      setKeyStateCap(6);
      const names = ['c0', 'c1', 'c2', 'c3'];
      for (let round = 0; round < 5; round++) {
        for (const name of names) {
          const c = coll(name);
          await c.insertOne({ _id: round });
          assert.strictEqual(await codeOf(c.insertOne({ _id: round })), 11000, `${name} ${round}`);
          assert.ok(keyStateKeyCount() <= 6, `resident keys ${keyStateKeyCount()}`);
        }
      }
      for (const name of names) {
        assert.deepStrictEqual(
          (await coll(name).find({}).toArray()).map((d) => d._id),
          [0, 1, 2, 3, 4]
        );
      }
    });

    it('does not retain a collection that alone exceeds the cap', async () => {
      setKeyStateCap(3);
      const c = coll();
      await c.insertMany([{ _id: 1 }, { _id: 2 }]);
      assert.strictEqual(keyStateCount(), 1);
      await c.insertMany([{ _id: 3 }, { _id: 4 }]);
      assert.strictEqual(keyStateCount(), 0, 'evicted state is not retained');
      assert.strictEqual(keyStateKeyCount(), 0);
      assert.strictEqual(await codeOf(c.insertOne({ _id: 4 })), 11000, 'rebuilt from disk');
      await c.insertOne({ _id: 5 });
    });

    it('evicts the least recently used collection first', async () => {
      setKeyStateCap(4);
      await coll('x').insertMany([{ _id: 1 }, { _id: 2 }]);
      await coll('y').insertMany([{ _id: 1 }, { _id: 2 }]);
      await coll('x').insertOne({ _id: 3 }); // x is now the more recent; 3 + 2 > 4 evicts y
      assert.strictEqual(keyStateCount(), 1);
      const before = keyStateCounters();
      await coll('x').insertOne({ _id: 4 });
      assert.strictEqual(keyStateCounters().hits, before.hits + 1, 'x was kept');
    });
  });
});
