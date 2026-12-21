/**
 * Path containment (MAN-59). MangoDB only: the real server has no `dataDir`.
 *
 * Database and collection names are caller input that becomes a file path.
 * Whatever name a caller supplies, through any API that takes one, nothing
 * outside `dataDir` may be read, written, created or deleted.
 *
 * Layout of the scratch folder:
 *   <scratch>/store/            the dataDir (holds a `canary` db that must survive)
 *   <scratch>/victim.json       sentinel files beside the dataDir, and
 *   <scratch>/victim.indexes.json
 *   <scratch>/sentinel-dir/     a sentinel folder with a file in it
 * A snapshot (path, size, content hash) of everything outside `store` is taken
 * before and after each case and must be identical.
 */
import { describe, it, before, after, beforeEach } from 'node:test';
import assert from 'node:assert';
import { createHash, randomUUID } from 'node:crypto';
import { mkdir, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient, MangoCollection } from '../../../src/index.ts';
import { isMongoDBMode, type TestClient, type TestDb } from '../../test-harness.ts';

type Snapshot = Record<string, string>;

async function snapshot(dir: string, skip: string, prefix = ''): Promise<Snapshot> {
  const out: Snapshot = {};
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const rel = join(prefix, entry.name);
    if (rel === skip) continue;
    const full = join(dir, entry.name);
    if (entry.isDirectory()) {
      out[rel + '/'] = 'dir';
      Object.assign(out, await snapshot(full, skip, rel));
    } else {
      const bytes = await readFile(full);
      out[rel] = `${(await stat(full)).size}:${createHash('sha256').update(bytes).digest('hex')}`;
    }
  }
  return out;
}

const REJECTED_COLLECTION = '../../victim';
const REJECTED_MESSAGE = `Collection names cannot start with '.': ${REJECTED_COLLECTION}`;
/** A name the server accepts that still climbs: it must be encoded, not followed. */
const CLIMBING_COLLECTION = 'x/../../../victim';

describe('Path containment (MangoDB)', { skip: isMongoDBMode() }, () => {
  let scratch: string;
  let store: string;
  let client: TestClient;
  let db: TestDb;
  let before0: Snapshot;

  const SENTINEL = JSON.stringify([{ _id: 'keep', v: 'ORIGINAL' }]);
  const INDEX_SENTINEL = JSON.stringify({ indexes: [] });

  async function outside(): Promise<Snapshot> {
    return snapshot(scratch, 'store');
  }

  /** Nothing beside the store changed and the store itself is still there. */
  async function assertUntouched(label: string): Promise<void> {
    assert.deepStrictEqual(await outside(), before0, `${label}: outside the store changed`);
    assert.strictEqual(
      await readFile(join(store, 'canary', 'keep.json'), 'utf-8'),
      JSON.stringify([{ _id: 1, v: 'canary' }]),
      `${label}: the canary collection inside the store changed`
    );
  }

  before(async () => {
    scratch = join(tmpdir(), `mangodb_contain_${randomUUID()}`);
    store = join(scratch, 'store');
    await mkdir(join(scratch, 'sentinel-dir'), { recursive: true });
    await mkdir(join(store, 'canary'), { recursive: true });
    await writeFile(join(store, 'canary', 'keep.json'), JSON.stringify([{ _id: 1, v: 'canary' }]));
  });

  beforeEach(async () => {
    // Fresh sentinels each case, in case a failing case damaged them.
    await writeFile(join(scratch, 'victim.json'), SENTINEL);
    await writeFile(join(scratch, 'victim.indexes.json'), INDEX_SENTINEL);
    await writeFile(join(scratch, 'sentinel-dir', 'file.txt'), 'untouched');
    await writeFile(join(store, 'canary', 'keep.json'), JSON.stringify([{ _id: 1, v: 'canary' }]));
    client = new MangoClient(store) as unknown as TestClient;
    await client.connect();
    db = client.db('d');
    await db.dropDatabase();
    await db.collection('s').insertMany([
      { _id: 1, a: 1 },
      { _id: 2, a: 2 },
    ]);
    before0 = await outside();
  });

  after(async () => {
    await client.close();
    await rm(scratch, { recursive: true, force: true });
  });

  async function rejects(
    label: string,
    fn: () => unknown,
    expected: object | typeof Error
  ): Promise<void> {
    await assert.rejects(async () => fn(), expected, `${label}: should be refused`);
    await assertUntouched(label);
  }

  describe('database names', () => {
    for (const name of ['..', '.', 'a/../..', '../x']) {
      it(`db(${JSON.stringify(name)}).dropDatabase() refuses and deletes nothing`, async () => {
        await rejects(name, () => client.db(name).dropDatabase(), {
          name: 'MongoInvalidArgumentError',
          message: "Database names cannot contain the character '.'",
        });
      });
    }

    it("db('') refuses (the driver would silently use 'test')", async () => {
      await rejects('empty', () => client.db('').dropDatabase(), {
        code: 73,
        codeName: 'InvalidNamespace',
        message: "Invalid database name: ''",
      });
    });

    for (const name of ['a/b', 'a\\b', '/abs', 'a b', 'a"b', 'a$b', 'a\0b']) {
      it(`db(${JSON.stringify(name)}) refuses for every operation`, async () => {
        for (const op of [
          (d: TestDb) => d.dropDatabase(),
          (d: TestDb) => d.listCollections().toArray(),
          (d: TestDb) => d.stats(),
          (d: TestDb) => d.collection('x').insertOne({ _id: 1 }),
          (d: TestDb) => d.aggregate([{ $documents: [{ a: 1 }] }]).toArray(),
        ]) {
          await rejects(name, () => op(client.db(name)), {
            code: 73,
            codeName: 'InvalidNamespace',
          });
        }
      });
    }

    it('a MangoCollection built directly cannot be pointed at another folder', async () => {
      for (const bad of ['..', 'a/b', '', '.']) {
        await rejects(bad, () => new MangoCollection(store, bad, 'c'), Error);
      }
    });
  });

  describe('collection names the server rejects', () => {
    const name = REJECTED_COLLECTION;
    const refused = { code: 73, codeName: 'InvalidNamespace', message: REJECTED_MESSAGE };

    it('updateOne / insertOne / find / countDocuments', async () => {
      await rejects(
        'updateOne',
        () => db.collection(name).updateOne({ _id: 1 }, { $set: { v: 'X' } }, { upsert: true }),
        refused
      );
      await rejects('insertOne', () => db.collection(name).insertOne({ _id: 1, v: 'X' }), refused);
      await rejects('find', () => db.collection(name).find({}).toArray(), refused);
      await rejects('count', () => db.collection(name).countDocuments(), refused);
    });

    it('drop and createIndex', async () => {
      await rejects('drop', () => db.collection(name).drop(), refused);
      await rejects('createIndex', () => db.collection(name).createIndex({ a: 1 }), refused);
    });

    it('rename: as target (with dropTarget) and as source', async () => {
      await rejects('rename target', () => db.collection('s').rename(name), refused);
      await rejects(
        'rename target dropTarget',
        () => db.collection('s').rename(name, { dropTarget: true }),
        refused
      );
      await rejects('rename source', () => db.collection(name).rename('z'), refused);
    });

    it('$out, $merge, $lookup, $graphLookup, $unionWith', async () => {
      const s = db.collection('s');
      await rejects('$out', () => s.aggregate([{ $out: name }]).toArray(), refused);
      await rejects(
        '$out coll',
        () => s.aggregate([{ $out: { db: 'd', coll: name } }]).toArray(),
        refused
      );
      await rejects('$merge', () => s.aggregate([{ $merge: { into: name } }]).toArray(), refused);
      await rejects(
        '$merge coll',
        () => s.aggregate([{ $merge: { into: { db: 'd', coll: name } } }]).toArray(),
        refused
      );
      await rejects(
        '$lookup',
        () =>
          s
            .aggregate([{ $lookup: { from: name, localField: 'a', foreignField: 'a', as: 'r' } }])
            .toArray(),
        refused
      );
      await rejects(
        '$graphLookup',
        () =>
          s
            .aggregate([
              {
                $graphLookup: {
                  from: name,
                  startWith: '$a',
                  connectFromField: 'next',
                  connectToField: 'a',
                  as: 'r',
                },
              },
            ])
            .toArray(),
        refused
      );
      await rejects('$unionWith', () => s.aggregate([{ $unionWith: name }]).toArray(), refused);
      await rejects(
        '$unionWith coll',
        () => s.aggregate([{ $unionWith: { coll: name } }]).toArray(),
        refused
      );
    });

    it('database-level aggregate', async () => {
      await rejects(
        'db $lookup',
        () =>
          db
            .aggregate([
              { $documents: [{ a: 1 }] },
              { $lookup: { from: name, localField: 'a', foreignField: 'a', as: 'r' } },
            ])
            .toArray(),
        refused
      );
    });

    it('$out to a fresh path creates nothing outside', async () => {
      await rejects(
        '$out fresh',
        () =>
          db
            .collection('s')
            .aggregate([{ $out: '../../fresh' }])
            .toArray(),
        {
          code: 73,
          message: "Collection names cannot start with '.': ../../fresh",
        }
      );
      await assert.rejects(stat(join(scratch, 'fresh.json')), { code: 'ENOENT' });
    });

    it('non-string names never reach the file system', async () => {
      for (const bad of [
        5,
        null,
        undefined,
        { toString: () => '../../victim' },
        ['../../victim'],
      ]) {
        await rejects(
          String(bad),
          () => db.collection(bad as unknown as string).insertOne({ _id: 1 }),
          Error
        );
      }
      await rejects(
        'lookup from object',
        () =>
          db
            .collection('s')
            .aggregate([
              {
                $lookup: {
                  from: { toString: () => '../../victim' },
                  localField: 'a',
                  foreignField: 'a',
                  as: 'r',
                },
              },
            ])
            .toArray(),
        Error
      );
    });
  });

  describe('collection names the server accepts but that climb', () => {
    const name = CLIMBING_COLLECTION;

    async function assertOnlyInsideDb(label: string): Promise<void> {
      assert.deepStrictEqual(await outside(), before0, `${label}: outside the store changed`);
      for (const file of await readdir(join(store, 'd'))) {
        assert.ok(!file.includes('/') && !file.includes('\\'), `${label}: ${file}`);
      }
    }

    it('works as an ordinary collection and stays inside the database folder', async () => {
      const c = db.collection(name);
      await c.updateOne({ _id: 1 }, { $set: { v: 'X' } }, { upsert: true });
      await c.insertOne({ _id: 2, v: 'Y' });
      await c.createIndex({ v: 1 });
      assert.deepStrictEqual(await c.find({}).sort({ _id: 1 }).toArray(), [
        { _id: 1, v: 'X' },
        { _id: 2, v: 'Y' },
      ]);
      await assertOnlyInsideDb('writes');
      assert.deepStrictEqual(
        (await db.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name).sort(),
        [name, 's'].sort()
      );
      assert.strictEqual(await c.drop(), true);
      await assertOnlyInsideDb('drop');
    });

    it('rename onto it with dropTarget deletes only the file inside the database', async () => {
      await db.collection(name).insertOne({ _id: 1 });
      const renamed = await db.collection('s').rename(name, { dropTarget: true });
      assert.strictEqual((renamed as unknown as { collectionName: string }).collectionName, name);
      assert.strictEqual(await renamed.countDocuments(), 2);
      await assertOnlyInsideDb('rename in');
      const back = await renamed.rename('s2');
      assert.strictEqual(await back.countDocuments(), 2);
      await assertOnlyInsideDb('rename out');
    });

    it('is a valid source and target for the aggregation stages', async () => {
      const s = db.collection('s');
      await s.aggregate([{ $out: name }]).toArray();
      assert.strictEqual(await db.collection(name).countDocuments(), 2);
      await s.aggregate([{ $merge: { into: name } }]).toArray();
      const looked = await s
        .aggregate([{ $lookup: { from: name, localField: 'a', foreignField: 'a', as: 'r' } }])
        .toArray();
      assert.strictEqual(looked.length, 2);
      await s
        .aggregate([
          {
            $graphLookup: {
              from: name,
              startWith: '$a',
              connectFromField: 'next',
              connectToField: 'a',
              as: 'g',
            },
          },
        ])
        .toArray();
      assert.strictEqual((await s.aggregate([{ $unionWith: name }]).toArray()).length, 4);
      await assertOnlyInsideDb('stages');
    });
  });

  describe('cross-database $out / $merge', () => {
    it('a database name that fails validation is refused with the stage message', async () => {
      const s = db.collection('s');
      for (const bad of ['..', 'a/b', 'a/../..', '']) {
        await rejects(
          `$out ${bad}`,
          () => s.aggregate([{ $out: { db: bad, coll: 'x' } }]).toArray(),
          { code: 73, message: `Invalid $out target namespace, ${bad}.x` }
        );
      }
      for (const bad of ['a/b', 'a b']) {
        await rejects(
          `$merge ${bad}`,
          () => s.aggregate([{ $merge: { into: { db: bad, coll: 'x' } } }]).toArray(),
          { code: 73, message: `Invalid $merge target namespace: '${bad}.x'` }
        );
      }
    });

    it('a non-string db is a parse error, not a path', async () => {
      const s = db.collection('s');
      await rejects(
        '$out db',
        () => s.aggregate([{ $out: { db: { toString: () => '..' }, coll: 'x' } }]).toArray(),
        { code: 14 }
      );
      await rejects(
        '$merge db',
        () => s.aggregate([{ $merge: { into: { db: ['..'], coll: 'x' } } }]).toArray(),
        { code: 14 }
      );
    });
  });

  describe('listing and stats', () => {
    it('only list files that a collection could have written', async () => {
      const dir = join(store, 'd');
      await writeFile(join(dir, '.DS_Store'), 'x');
      await writeFile(join(dir, 'stray.txt'), 'x');
      await writeFile(join(dir, 'a%2Eb.json'), '[]'); // not a name the encoder writes
      await mkdir(join(dir, 'folder.json')); // e.g. a GridFS bucket folder named x.json
      assert.deepStrictEqual(
        (await db.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name),
        ['s']
      );
      assert.strictEqual((await db.stats()).collections, 1);
    });
  });
});
