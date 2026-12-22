/**
 * MAN-61, MangoDB only: the one-lock-per-file registry itself, and what the
 * server does not promise (how paths are spelled, that a drop or rename
 * queues behind writes in flight, lock order). The behaviour any client can
 * see is in shared-write-lock.test.ts, which runs against both targets.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import { randomUUID } from 'node:crypto';
import { mkdir, readdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, relative } from 'node:path';
import { MangoClient, MangoCollection, GridFSBucket } from '../../../src/index.ts';
import { lockCount } from '../../../src/lock-registry.ts';
import { isMongoDBMode } from '../../test-harness.ts';
import { readStoredFile } from '../../helpers/stored-file.ts';

/** A test that never finishes is a deadlock: fail it instead of hanging. */
function within<T>(ms: number, work: Promise<T>, what: string): Promise<T> {
  let timer: NodeJS.Timeout;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what}: still running after ${ms}ms`)), ms);
  });
  return Promise.race([work, timeout]).finally(() => clearTimeout(timer));
}

describe('Lock registry (MangoDB only)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let client: MangoClient;

  beforeEach(async () => {
    dataDir = join(tmpdir(), `mangodb_lock_${randomUUID()}`);
    await mkdir(dataDir, { recursive: true });
    client = new MangoClient(dataDir);
    await client.connect();
  });

  afterEach(async () => {
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  it('different spellings of one data folder share one lock', async () => {
    const spellings = [
      dataDir,
      dataDir + '/',
      join(dataDir, 'sub', '..'),
      relative(process.cwd(), dataDir),
    ];
    const handles = spellings.map(
      (dir) => new MangoCollection<{ _id: number; n: number }>(dir, 'db', 'c')
    );
    await handles[0].insertOne({ _id: 0, n: 0 });

    await Promise.all(
      Array.from({ length: 40 }, (_, i) =>
        handles[i % handles.length].updateOne({ _id: 0 }, { $inc: { n: 1 } })
      )
    );

    assert.strictEqual((await handles[0].findOne({ _id: 0 }))?.n, 40);
  });

  it('a fresh handle for every write shares the lock with the cached one', async () => {
    const cached = client.db('db').collection<{ _id: number; n: number }>('c');
    await cached.insertOne({ _id: 0, n: 0 });

    await Promise.all(
      Array.from({ length: 40 }, (_, i) =>
        i % 2 === 0
          ? cached.updateOne({ _id: 0 }, { $inc: { n: 1 } })
          : new MangoCollection(dataDir, 'db', 'c').updateOne({ _id: 0 }, { $inc: { n: 1 } })
      )
    );

    assert.strictEqual((await cached.findOne({ _id: 0 }))?.n, 40);
  });

  it('an idle lock is removed, and none is left after a burst of writes', async () => {
    assert.strictEqual(lockCount(), 0);
    const c = client.db('db').collection('c');

    const pending = Array.from({ length: 10 }, (_, i) => c.insertOne({ i }));
    assert.strictEqual(lockCount(), 1, 'one lock for the file while writes are queued');
    await Promise.all(pending);
    assert.strictEqual(lockCount(), 0);

    await c
      .insertOne({ fails: true, _id: 'x' })
      .then(() => c.insertOne({ _id: 'x' }))
      .catch(() => {});
    assert.strictEqual(lockCount(), 0, 'a failed write releases and removes its lock');

    await client.db('db').dropDatabase();
    assert.strictEqual(lockCount(), 0);
  });

  it('dropDatabase queues behind a write in flight and leaves no files', async () => {
    const db = client.db('db');
    const c = db.collection('c');
    await c.insertOne({ seed: true });

    const big = Array.from({ length: 3000 }, (_, i) => ({ i, pad: 'x'.repeat(50) }));
    const insert = c.insertMany(big);
    const drop = db.dropDatabase();
    await within(10_000, Promise.all([insert, drop]), 'insertMany + dropDatabase');

    const left = await readdir(join(dataDir, 'db')).catch((e: NodeJS.ErrnoException) => {
      assert.strictEqual(e.code, 'ENOENT');
      return [] as string[];
    });
    assert.deepStrictEqual(left, [], 'no data, index or temp file survives the drop');
  });

  it('dropDatabase also waits for a write to a collection that has no file yet', async () => {
    const db = client.db('db');
    const insert = db
      .collection('new_one')
      .insertMany(Array.from({ length: 3000 }, (_, i) => ({ i, pad: 'x'.repeat(50) })));
    const drop = db.dropDatabase();
    await within(10_000, Promise.all([insert, drop]), 'insertMany + dropDatabase');

    const left = await readdir(join(dataDir, 'db')).catch(() => [] as string[]);
    assert.deepStrictEqual(left, []);
  });

  it('rename with dropTarget racing insertOne into the target leaves one valid file', async () => {
    const db = client.db('db');
    const source = db.collection('a');
    await source.insertMany(Array.from({ length: 5 }, (_, i) => ({ _id: `a${i}` })));
    await db.collection('b').insertOne({ _id: 'old' });

    const results = await within(
      10_000,
      Promise.allSettled([
        source.rename('b', { dropTarget: true }),
        db.collection('b').insertOne({ _id: 'late' }),
      ]),
      'rename + insertOne'
    );
    assert.ok(results.every((r) => r.status === 'fulfilled'));

    const stored = await readStoredFile(join(dataDir, 'db', 'b.json'));
    const ids = stored.map((d) => d._id as string).sort();
    // The insert ran before the rename (its document went with the old
    // target) or after it (it joins the renamed documents). Never a mix that
    // loses the five renamed ones.
    const renamed = ['a0', 'a1', 'a2', 'a3', 'a4'];
    assert.ok(
      JSON.stringify(ids) === JSON.stringify(renamed) ||
        JSON.stringify(ids) === JSON.stringify([...renamed, 'late']),
      `got ${ids}`
    );
    await assert.rejects(readFile(join(dataDir, 'db', 'a.json')), { code: 'ENOENT' });
  });

  it('opposite renames finish (locks are taken in one order)', async () => {
    const db = client.db('db');
    await db.collection('a').insertOne({ _id: 'a' });
    await db.collection('b').insertOne({ _id: 'b' });

    for (let round = 0; round < 20; round++) {
      await within(
        10_000,
        Promise.allSettled([
          db.collection('a').rename('b', { dropTarget: true }),
          new MangoCollection(dataDir, 'db', 'b').rename('a', { dropTarget: true }),
        ]),
        `rename round ${round}`
      );
      // Put both back for the next round whatever the outcome was.
      await db
        .collection('a')
        .insertOne({ _id: 'a' })
        .catch(() => {});
      await db
        .collection('b')
        .insertOne({ _id: 'b' })
        .catch(() => {});
    }
    assert.strictEqual(lockCount(), 0);
  });

  it('a GridFS upload racing dropDatabase finishes (bucket lock, then collection lock)', async () => {
    const db = client.db('db');
    const bucket = new GridFSBucket(db);

    for (let round = 0; round < 10; round++) {
      const upload = new Promise<void>((resolve) => {
        const stream = bucket.openUploadStream(`f${round}.txt`);
        stream.on('finish', () => resolve());
        stream.on('error', () => resolve());
        stream.end('hello');
      });
      // The test is about liveness: neither side may wait for the other. The
      // upload's temp bytes are written into the bucket folder outside any
      // lock, so the drop's `rm` may meet them and fail with ENOTEMPTY; that
      // hazard is known and left as it is (project finding on MAN-61).
      const drop = db.dropDatabase().catch((e: NodeJS.ErrnoException) => {
        assert.strictEqual(e.code, 'ENOTEMPTY');
      });
      await within(10_000, Promise.all([upload, drop]), `upload/drop round ${round}`);
    }
    await within(
      10_000,
      bucket.drop().catch(() => {}),
      'bucket.drop'
    );
    assert.strictEqual(lockCount(), 0);
  });

  it('two clients and a bucket on one folder share the GridFS lock', async () => {
    const other = new MangoClient(dataDir);
    await other.connect();
    try {
      const a = new GridFSBucket(client.db('db'));
      const b = new GridFSBucket(other.db('db'));
      const ids = await Promise.all(
        Array.from({ length: 10 }, (_, i) => {
          const bucket = i % 2 === 0 ? a : b;
          return new Promise<unknown>((resolve, reject) => {
            const stream = bucket.openUploadStream(`f${i}`);
            stream.on('finish', () => resolve(stream.id));
            stream.on('error', reject);
            stream.end(`bytes ${i}`);
          });
        })
      );
      assert.strictEqual(ids.length, 10);
      assert.strictEqual(
        await a
          .find({})
          .toArray()
          .then((rows) => rows.length),
        10
      );
    } finally {
      await other.close();
    }
  });

  it('two clients appending to one collection cannot interleave frames (MAN-44)', async () => {
    const other = new MangoClient(dataDir);
    await other.connect();
    try {
      const a = client.db('db').collection('c');
      const b = other.db('db').collection('c');
      await a.insertOne({ _id: 'seed' });
      await Promise.all(
        Array.from({ length: 60 }, (_, i) =>
          i % 3 === 0
            ? (i % 2 === 0 ? a : b).insertMany([{ _id: `m${i}a` }, { _id: `m${i}b` }])
            : (i % 2 === 0 ? a : b).insertOne({ _id: `o${i}` })
        )
      );
      // every document once, and the file is one valid sequence of whole frames
      const ids = (await a.find({}).toArray()).map((d) => d._id as string);
      assert.strictEqual(ids.length, 1 + 20 * 2 + 40);
      assert.strictEqual(new Set(ids).size, ids.length);
      const stored = await readStoredFile(join(dataDir, 'db', 'c.json'));
      assert.deepStrictEqual(
        stored.map((d) => d._id),
        ids
      );
      assert.strictEqual(await b.countDocuments({}), ids.length);

      // the same _id from both clients at once: one wins, the other gets 11000
      const results = await Promise.allSettled([
        a.insertOne({ _id: 'race' }),
        b.insertOne({ _id: 'race' }),
      ]);
      assert.deepStrictEqual(results.map((r) => r.status).sort(), ['fulfilled', 'rejected']);
      assert.strictEqual(await a.countDocuments({ _id: 'race' } as never), 1);
    } finally {
      await other.close();
    }
  });
});
