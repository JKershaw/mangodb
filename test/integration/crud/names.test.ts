/**
 * Collection and database names (MAN-59), on both targets.
 *
 * MongoDB accepts `a.json.b`, `x.indexes` and `plain` as collection names.
 * MangoDB keeps one JSON file per collection, so it has to map each of them to
 * a file and back without losing or merging any. It also refuses the names the
 * server refuses, with the server's code and message.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
} from '../../test-harness.ts';
import { assertServerError } from '../errors/assert-server-error.ts';

const THREE = ['a.json.b', 'x.indexes', 'plain'];

describe(`Collection and database names (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let openPeerClient: () => TestClient;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    openPeerClient = result.openPeerClient;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  describe('names that are awkward as file names', () => {
    it('listCollections and stats see every one of a.json.b, x.indexes, plain', async () => {
      const db = client.db(`${dbName}_three`);
      for (const name of THREE) await db.collection(name).insertOne({ _id: 1, name });

      const listed = await db.listCollections().toArray();
      assert.deepStrictEqual(listed.map((c) => c.name).sort(), [...THREE].sort());
      const nameOnly = await db.listCollections({}, { nameOnly: true }).toArray();
      assert.deepStrictEqual(nameOnly.map((c) => c.name).sort(), [...THREE].sort());
      assert.deepStrictEqual(
        (await db.listCollections({ name: 'a.json.b' }).toArray()).map((c) => c.name),
        ['a.json.b']
      );
      assert.strictEqual((await db.stats()).collections, 3);
      assert.strictEqual((await db.stats()).objects, 3);
      await db.dropDatabase();
    });

    it('keeps each one separate: data, indexes, drop', async () => {
      const db = client.db(`${dbName}_sep`);
      for (const name of THREE) {
        await db.collection(name).insertOne({ _id: 1, name });
        await db.collection(name).createIndex({ name: 1 }, { name: `idx_${name}` });
      }
      // 'x' next to 'x.indexes': the data file of one must not be the index file of the other.
      await db.collection('x').insertOne({ _id: 9 });
      await db.collection('x').createIndex({ k: 1 }, { name: 'k_1' });
      for (const name of THREE) {
        assert.deepStrictEqual(await db.collection(name).find({}).toArray(), [{ _id: 1, name }]);
        const names = (await db.collection(name).indexes()).map((i) => i.name).sort();
        assert.deepStrictEqual(names, ['_id_', `idx_${name}`].sort(), name);
      }
      assert.deepStrictEqual(await db.collection('x').find({}).toArray(), [{ _id: 9 }]);
      assert.deepStrictEqual((await db.collection('x').indexes()).map((i) => i.name).sort(), [
        '_id_',
        'k_1',
      ]);

      assert.strictEqual(await db.collection('x.indexes').drop(), true);
      assert.deepStrictEqual(
        (await db.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name).sort(),
        ['a.json.b', 'plain', 'x']
      );
      assert.deepStrictEqual(await db.collection('x').find({}).toArray(), [{ _id: 9 }]);
      await db.dropDatabase();
    });

    it('rename between them', async () => {
      const db = client.db(`${dbName}_ren`);
      for (const name of THREE) await db.collection(name).insertOne({ _id: 1, name });
      const r1 = await db.collection('plain').rename('p.json');
      assert.deepStrictEqual(await r1.find({}).toArray(), [{ _id: 1, name: 'plain' }]);
      const r2 = await db.collection('x.indexes').rename('y.indexes');
      assert.deepStrictEqual(await r2.find({}).toArray(), [{ _id: 1, name: 'x.indexes' }]);
      const r3 = await db.collection('a.json.b').rename('plain');
      assert.deepStrictEqual(await r3.find({}).toArray(), [{ _id: 1, name: 'a.json.b' }]);
      assert.deepStrictEqual(
        (await db.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name).sort(),
        ['p.json', 'plain', 'y.indexes']
      );
      await db.dropDatabase();
    });

    it('data and indexes survive a client restart', async () => {
      const name = `${dbName}_restart`;
      const db = client.db(name);
      for (const coll of THREE) {
        await db.collection(coll).insertOne({ _id: 1, coll });
        await db.collection(coll).createIndex({ coll: 1 }, { name: 'by_coll' });
      }
      const peer = openPeerClient();
      await peer.connect();
      const pdb = peer.db(name);
      assert.deepStrictEqual(
        (await pdb.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name).sort(),
        [...THREE].sort()
      );
      for (const coll of THREE) {
        assert.deepStrictEqual(await pdb.collection(coll).find({}).toArray(), [{ _id: 1, coll }]);
        assert.ok(
          (await pdb.collection(coll).indexes()).some((i) => i.name === 'by_coll'),
          coll
        );
      }
      await peer.close();
      await db.dropDatabase();
    });

    it('names with / and \\ and a leading-dot-free climb are ordinary collections', async () => {
      const db = client.db(`${dbName}_slash`);
      const names = ['a/b', 'a\\b', 'x/../../../victim', 'a..b', 'a b', 'Upper'];
      for (const name of names) await db.collection(name).insertOne({ _id: 1, name });
      for (const name of names) {
        assert.deepStrictEqual(await db.collection(name).find({}).toArray(), [{ _id: 1, name }]);
      }
      assert.deepStrictEqual(
        (await db.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name).sort(),
        [...names].sort()
      );
      assert.strictEqual((await db.stats()).collections, names.length);
      await db.dropDatabase();
    });
  });

  describe('names the server rejects', () => {
    const invalidDb = (n: string) => ({
      code: 73,
      codeName: 'InvalidNamespace',
      message: `Invalid database name: '${n}'`,
    });

    for (const bad of ['a/b', 'a b', 'a"b', 'a\\b']) {
      it(`database ${JSON.stringify(bad)}`, async () => {
        await assertServerError(() => client.db(bad).dropDatabase(), invalidDb(bad));
        await assertServerError(() => client.db(bad).stats(), invalidDb(bad));
        await assertServerError(() => client.db(bad).listCollections().toArray(), invalidDb(bad));
      });
    }

    it('database a$b is refused for writes', async () => {
      await assertServerError(() => client.db('a$b').collection('x').insertOne({ _id: 1 }), {
        code: 73,
        codeName: 'InvalidNamespace',
        message: /a\$b/,
      });
    });

    it("database a.b is the driver's own error", async () => {
      assert.throws(() => client.db('a.b'), {
        name: 'MongoInvalidArgumentError',
        message: "Database names cannot contain the character '.'",
      });
    });

    for (const bad of ['../../victim', '.hidden', '.', '..']) {
      it(`collection ${JSON.stringify(bad)}`, async () => {
        const db = client.db(dbName);
        await assertServerError(async () => db.collection(bad).insertOne({ _id: 1 }), {
          code: 73,
          codeName: 'InvalidNamespace',
          message: `Collection names cannot start with '.': ${bad}`,
        });
        await assertServerError(async () => db.collection(bad).drop(), {
          code: 73,
          codeName: 'InvalidNamespace',
          message: `Collection names cannot start with '.': ${bad}`,
        });
      });
    }

    it('collection with an embedded NUL', async () => {
      await assertServerError(
        async () => client.db(dbName).collection('a\0b').insertOne({ _id: 1 }),
        {
          code: 73,
          codeName: 'InvalidNamespace',
          message: 'namespaces cannot have embedded null characters',
        }
      );
    });

    it('rename to a name starting with a dot', async () => {
      const db = client.db(`${dbName}_rn`);
      await db.collection('s').insertOne({ _id: 1 });
      await assertServerError(() => db.collection('s').rename('../x'), {
        code: 73,
        codeName: 'InvalidNamespace',
        message: "Collection names cannot start with '.': ../x",
      });
      await db.dropDatabase();
    });

    it('$lookup, $graphLookup and $unionWith naming a dotted collection', async () => {
      const s = client.db(`${dbName}_agg`).collection('s');
      await s.insertOne({ _id: 1, a: 1 });
      const refused = {
        code: 73,
        codeName: 'InvalidNamespace',
        message: "Collection names cannot start with '.': ../x",
      };
      await assertServerError(
        () =>
          s
            .aggregate([{ $lookup: { from: '../x', localField: 'a', foreignField: 'a', as: 'r' } }])
            .toArray(),
        refused
      );
      await assertServerError(
        () =>
          s
            .aggregate([
              {
                $graphLookup: {
                  from: '../x',
                  startWith: '$a',
                  connectFromField: 'a',
                  connectToField: 'a',
                  as: 'r',
                },
              },
            ])
            .toArray(),
        refused
      );
      await assertServerError(() => s.aggregate([{ $unionWith: '../x' }]).toArray(), refused);
      await client.db(`${dbName}_agg`).dropDatabase();
    });
  });

  it('is running against the expected target', () => {
    assert.strictEqual(isMongoDBMode(), getTestModeName() === 'MongoDB');
  });
});
