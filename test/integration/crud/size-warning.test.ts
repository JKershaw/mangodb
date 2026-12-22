/**
 * The collection size warning (MAN-45), MangoDB only: the real server has no
 * such warning. A collection that reaches 10,000 documents emits one process
 * warning per file per process; `warnOnCollectionSize: false` silences it.
 *
 * "Once per process" is process-wide state, so every test uses its own data
 * folder (a fresh path is a fresh key).
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import { mkdtemp, rm, writeFile, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient, MangoDb, MangoCollection } from '../../../src/index.ts';
import type { PipelineStage } from '../../../src/index.ts';
import { fileReadCounters, setAppendFaultHook } from '../../../src/collection-file.ts';
import { resetKeyState } from '../../../src/key-state.ts';
import {
  COLLECTION_SIZE_WARNING_CODE,
  COLLECTION_SIZE_WARNING_THRESHOLD,
} from '../../../src/size-warning.ts';
import { isMongoDBMode } from '../../test-harness.ts';

const N = COLLECTION_SIZE_WARNING_THRESHOLD;

/** `$merge` and `$documents` run, but are not in the exported `PipelineStage` union. */
const stages = (pipeline: unknown[]) => pipeline as unknown as PipelineStage[];

const docs = (from: number, to: number) =>
  Array.from({ length: to - from }, (_, i) => ({ _id: `d${from + i}`, n: from + i }));

describe('Collection size warning (MangoDB)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let clients: MangoClient[];
  let seen: Error[];
  const listener = (w: Error) => {
    if ((w as Error & { code?: string }).code === COLLECTION_SIZE_WARNING_CODE) seen.push(w);
  };

  const open = async (options?: { warnOnCollectionSize?: boolean }) => {
    const client = new MangoClient(dataDir, options);
    await client.connect();
    clients.push(client);
    return client;
  };
  /** Warnings are emitted on the next tick. */
  const warnings = async () => {
    await new Promise((resolve) => setImmediate(resolve));
    return seen;
  };
  /** `count` documents in app.<name>, written by a silenced client. */
  const seed = async (name: string, count: number) => {
    const quiet = await open({ warnOnCollectionSize: false });
    await quiet.db('app').collection(name).insertMany(docs(0, count));
    assert.strictEqual((await warnings()).length, 0, 'seeding with a silenced client is silent');
  };

  beforeEach(async () => {
    dataDir = await mkdtemp(join(tmpdir(), 'mango-size-'));
    clients = [];
    seen = [];
    resetKeyState();
    process.on('warning', listener);
  });

  afterEach(async () => {
    process.off('warning', listener);
    setAppendFaultHook(undefined);
    await Promise.all(clients.map((c) => c.close()));
    await rm(dataDir, { recursive: true, force: true });
  });

  it('pins the threshold the docs state (README, COMPATIBILITY, TROUBLESHOOTING say 10,000)', () => {
    assert.strictEqual(COLLECTION_SIZE_WARNING_THRESHOLD, 10_000);
  });

  describe('crossing the line by inserts', () => {
    it('stays silent at 9,999 and warns once, with the right text, at 10,000', async () => {
      const client = await open();
      const items = client.db('app').collection('items');
      await items.insertMany(docs(0, N - 1));
      assert.strictEqual((await warnings()).length, 0, 'guard: 9,999 documents do not warn');

      await items.insertOne({ _id: 'one-more' });
      const [warning] = await warnings();
      assert.strictEqual(seen.length, 1);
      const w = warning as Error & { code: string };
      assert.strictEqual(w.name, 'MangoDBWarning');
      assert.strictEqual(w.code, COLLECTION_SIZE_WARNING_CODE);
      assert.match(w.message, /app\.items/);
      assert.match(w.message, /10,000 documents/);
      assert.match(w.message, /insertMany/);
      assert.match(w.message, /warnOnCollectionSize: false/);

      await items.insertOne({ _id: 'and-another' });
      await items.find({}).toArray();
      await items.estimatedDocumentCount();
      await items.updateMany({}, { $set: { touched: true } });
      const other = await open();
      await other.db('app').collection('items').find({}).toArray();
      assert.strictEqual((await warnings()).length, 1, 'never a second warning for the file');
    });

    it('the crossing append performs no extra read', async () => {
      const client = await open();
      const items = client.db('app').collection('items');
      await items.insertMany(docs(0, N - 1));
      await items.insertOne({ _id: 'warm' }); // crosses; key state is warm after the first insert
      await warnings();
      const fresh = await open();
      const again = fresh.db('app').collection('again');
      await again.insertMany(docs(0, N - 2));
      await again.insertOne({ _id: 'x' }); // 9,999, warm
      const before = fileReadCounters().documentsRead;
      await again.insertOne({ _id: 'y' }); // 10,000
      assert.strictEqual(fileReadCounters().documentsRead, before);
      assert.strictEqual((await warnings()).length, 2);
    });

    it('counts only what was committed by a partial bulk insert', async () => {
      const client = await open();
      const items = client.db('app').collection('items');
      await items.insertMany(docs(0, N - 2)); // 9,998
      await assert.rejects(() =>
        items.insertMany([{ _id: 'a' }, { _id: 'd0' }, { _id: 'b' }], { ordered: true })
      );
      assert.strictEqual(await items.countDocuments({}), N - 1);
      assert.strictEqual((await warnings()).length, 0, 'the ordered insert committed one');

      await items.insertMany([{ _id: 'c' }, { _id: 'e' }]);
      assert.strictEqual((await warnings()).length, 1);
    });

    it('emits nothing for an append that fails after crossing', async () => {
      const client = await open();
      const items = client.db('app').collection('items');
      await items.insertMany(docs(0, N - 1));
      setAppendFaultHook((step) => {
        if (step === 'sync-commit') throw new Error('disk gone');
      });
      await assert.rejects(() => items.insertOne({ _id: 'fails' }));
      setAppendFaultHook(undefined);
      assert.strictEqual((await warnings()).length, 0);
    });
  });

  describe('a collection already past the line', () => {
    it('warns on a full scan, with "at least"', async () => {
      await seed('big', N + 5);
      const client = await open();
      await client.db('app').collection('big').find({}).toArray();
      const [w] = await warnings();
      assert.match(w.message, /app\.big holds at least 10,000 documents/);
    });

    it('warns on estimatedDocumentCount', async () => {
      await seed('big', N);
      const client = await open();
      assert.strictEqual(await client.db('app').collection('big').estimatedDocumentCount(), N);
      assert.strictEqual((await warnings()).length, 1);
    });

    it('does not warn for a read that stops early', async () => {
      await seed('big', N);
      const client = await open();
      const big = client.db('app').collection('big');
      await big.findOne({});
      // Iterating a cursor streams, so stopping early never counts 10,000
      // (`toArray()` materializes the whole collection, and does warn).
      for await (const _doc of big.find({})) break;
      assert.strictEqual((await warnings()).length, 0);
    });

    it('warns the same for a legacy JSON-array file', async () => {
      await mkdir(join(dataDir, 'app'), { recursive: true });
      await writeFile(join(dataDir, 'app', 'legacy.json'), JSON.stringify(docs(0, N)));
      const client = await open();
      await client.db('app').collection('legacy').find({}).toArray();
      const [w] = await warnings();
      assert.match(w.message, /app\.legacy/);
    });

    it('a rewrite by updateMany or deleteMany warns once', async () => {
      await seed('u', N);
      await seed('d', N + 1);
      const client = await open();
      await client
        .db('app')
        .collection('u')
        .updateMany({ _id: 'd1' }, { $set: { x: 1 } });
      // updateMany scans (warns on the stream); the rewrite then does not warn again
      assert.strictEqual((await warnings()).length, 1);
      await client.db('app').collection('d').deleteMany({ _id: 'd1' });
      assert.strictEqual(seen.length, 2);
      assert.match(seen[0].message, /app\.u /);
      assert.match(seen[1].message, /app\.d /);
    });

    it('$out into a new collection warns for the target', async () => {
      await seed('src', N);
      const client = await open();
      // Silence the source read by warning for it first, so only $out's write is new.
      await client.db('app').collection('src').estimatedDocumentCount();
      await warnings();
      seen.length = 0;
      await client
        .db('app')
        .collection('src')
        .aggregate([{ $limit: 3 }, { $out: 'small' }])
        .toArray();
      assert.strictEqual((await warnings()).length, 0, 'a three-document $out is small');

      await client
        .db('app')
        .collection('src')
        .aggregate([{ $out: 'copy' }])
        .toArray();
      assert.strictEqual((await warnings()).length, 1);
      assert.match(seen[0].message, /app\.copy /);
    });

    it('$merge into a large collection and rename warn for the right namespace', async () => {
      await seed('src', N);
      await seed('target', N);
      const client = await open();
      await client.db('app').collection('src').estimatedDocumentCount();
      await warnings();
      seen.length = 0;
      await client
        .db('app')
        .collection('src')
        .aggregate(stages([{ $limit: 1 }, { $merge: { into: 'target' } }]))
        .toArray();
      assert.strictEqual(seen.length, 1);
      assert.match(seen[0].message, /app\.target /);

      const renamed = await client.db('app').collection('src').rename('moved');
      await renamed.estimatedDocumentCount();
      await renamed.find({}).toArray();
      assert.strictEqual(
        (await warnings()).length,
        2,
        'the destination warns once, under its own path'
      );
      assert.match(seen[1].message, /app\.moved /);
    });
  });

  describe('warnOnCollectionSize: false', () => {
    it('is silent for every route, and never uses the warning up', async () => {
      const quiet = await open({ warnOnCollectionSize: false });
      const q = quiet.db('app');
      await q.collection('big').insertMany(docs(0, N));
      await q.collection('other').insertMany(docs(0, N));
      await q.collection('big').find({}).toArray();
      await q.collection('big').estimatedDocumentCount();
      await q.collection('big').updateMany({ _id: 'd1' }, { $set: { x: 1 } });
      await q.collection('big').deleteMany({ _id: 'd2' });
      await q.collection('small').insertOne({ _id: 'x', k: 'd1' });
      await q
        .collection('small')
        .aggregate([{ $lookup: { from: 'big', localField: 'k', foreignField: '_id', as: 'hit' } }])
        .toArray();
      await q
        .collection('big')
        .aggregate([{ $out: 'copy' }])
        .toArray();
      await q
        .collection('big')
        .aggregate(stages([{ $limit: 2 }, { $merge: { into: 'other' } }]))
        .toArray();
      const moved = await q.collection('big').rename('moved');
      await moved.find({}).toArray();
      await moved.insertOne({ _id: 'fresh' });
      // a database-level aggregate that reads a large collection through $lookup
      await q
        .aggregate(
          stages([
            { $documents: [{ k: 'd1' }] },
            { $lookup: { from: 'copy', localField: 'k', foreignField: '_id', as: 'hit' } },
          ])
        )
        .toArray();
      assert.strictEqual((await warnings()).length, 0);

      // a default client on the same file still warns: the silenced handle used nothing up
      const loud = await open();
      await loud.db('app').collection('moved').find({}).toArray();
      assert.strictEqual((await warnings()).length, 1);
      assert.match(seen[0].message, /app\.moved /);
    });

    it('is silent for a $lookup run by a database-level aggregate, and a default client still warns', async () => {
      await seed('big', N);
      const lookup = stages([
        { $documents: [{ k: 'd1' }] },
        { $lookup: { from: 'big', localField: 'k', foreignField: '_id', as: 'hit' } },
      ]);
      const quiet = await open({ warnOnCollectionSize: false });
      await quiet.db('app').aggregate(lookup).toArray();
      assert.strictEqual((await warnings()).length, 0);

      const loud = await open();
      await loud.db('app').aggregate(lookup).toArray();
      assert.strictEqual((await warnings()).length, 1);
      assert.match(seen[0].message, /app\.big /);
    });

    it('rejects an unknown or non-boolean option', () => {
      assert.throws(
        () =>
          new MangoClient(dataDir, { warnOnCollectionSize: 'no' } as unknown as {
            warnOnCollectionSize: boolean;
          }),
        /must be a boolean/
      );
      assert.throws(
        () =>
          new MangoClient(dataDir, { warnOnCollectoinSize: false } as unknown as {
            warnOnCollectionSize: boolean;
          }),
        /Unknown MangoDB option 'warnOnCollectoinSize'/
      );
      assert.throws(() => new MangoClient(dataDir, null as never), /must be an object/);
      assert.throws(() => new MangoDb(dataDir, 'app', { nope: 1 } as never), /Unknown/);
      assert.throws(
        () => new MangoCollection(dataDir, 'app', 'c', { warnOnCollectionSize: 1 } as never),
        /must be a boolean/
      );
    });
  });

  describe('one warning per file', () => {
    it('is shared by two handles and two clients', async () => {
      const a = await open();
      const b = await open();
      const items = a.db('app').collection('items');
      await items.insertMany(docs(0, N - 1));
      await b.db('app').collection('items').insertOne({ _id: 'x' });
      await items.insertOne({ _id: 'y' });
      await a.db('app').collection('items').find({}).toArray();
      assert.strictEqual((await warnings()).length, 1);
    });

    it('does not warn again after drop and recreate', async () => {
      const client = await open();
      const items = client.db('app').collection('items');
      await items.insertMany(docs(0, N));
      assert.strictEqual((await warnings()).length, 1);
      await items.drop();
      await items.insertMany(docs(0, N));
      assert.strictEqual((await warnings()).length, 1);
    });
  });
});
