/**
 * $out and $merge with a `db` field (MAN-59), on both targets.
 *
 * The server writes to the named database. MangoDB used to ignore `$out.db`
 * (writing to the source database) and refuse `$merge.into.db` with a bare
 * Error. A database name that is not valid is refused with the server's stage
 * message, before anything is written.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { assertServerError } from '../errors/assert-server-error.ts';

describe(`$out / $merge across databases (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await client.db(`${dbName}_b`).dropDatabase();
    await cleanup();
  });

  const src = () => client.db(dbName).collection('src');
  const otherDb = () => client.db(`${dbName}_b`);

  it('$out with db writes to that database and leaves the source database alone', async () => {
    await src().insertMany([
      { _id: 1, v: 'a' },
      { _id: 2, v: 'b' },
    ]);
    await src()
      .aggregate([{ $out: { db: `${dbName}_b`, coll: 'dest_out' } }])
      .toArray();
    assert.deepStrictEqual(
      await otherDb().collection('dest_out').find({}).sort({ _id: 1 }).toArray(),
      [
        { _id: 1, v: 'a' },
        { _id: 2, v: 'b' },
      ]
    );
    assert.deepStrictEqual(await client.db(dbName).collection('dest_out').find({}).toArray(), []);
    assert.ok(
      !(await client.db(dbName).listCollections({}, { nameOnly: true }).toArray()).some(
        (c) => c.name === 'dest_out'
      ),
      'dest_out must not appear in the source database'
    );
  });

  it('$out with db replaces what the target collection held', async () => {
    await otherDb().collection('dest_replace').insertOne({ _id: 99, old: true });
    await src()
      .aggregate([{ $out: { db: `${dbName}_b`, coll: 'dest_replace' } }])
      .toArray();
    assert.deepStrictEqual(
      (await otherDb().collection('dest_replace').find({}).toArray()).map((d) => d._id).sort(),
      [1, 2]
    );
  });

  it('$out with db equal to the source database is the same as the string form', async () => {
    await src()
      .aggregate([{ $out: { db: dbName, coll: 'dest_same' } }])
      .toArray();
    assert.strictEqual(await client.db(dbName).collection('dest_same').countDocuments(), 2);
  });

  it('$merge into { db, coll } writes to that database', async () => {
    await src()
      .aggregate([{ $merge: { into: { db: `${dbName}_b`, coll: 'dest_merge' } } }])
      .toArray();
    assert.strictEqual(await otherDb().collection('dest_merge').countDocuments(), 2);
    assert.strictEqual(await client.db(dbName).collection('dest_merge').countDocuments(), 0);
    // A second run merges into what is there.
    await src()
      .aggregate([
        { $set: { v: 'changed' } },
        { $merge: { into: { db: `${dbName}_b`, coll: 'dest_merge' }, whenMatched: 'replace' } },
      ])
      .toArray();
    assert.deepStrictEqual(
      (await otherDb().collection('dest_merge').find({}).sort({ _id: 1 }).toArray()).map(
        (d) => d.v
      ),
      ['changed', 'changed']
    );
  });

  it('a database-level aggregate can $merge into another database', async () => {
    await client
      .db(dbName)
      .aggregate([
        { $documents: [{ _id: 7, from: 'docs' }] },
        { $merge: { into: { db: `${dbName}_b`, coll: 'dest_docs' } } },
      ])
      .toArray();
    assert.deepStrictEqual(await otherDb().collection('dest_docs').find({}).toArray(), [
      { _id: 7, from: 'docs' },
    ]);
  });

  it('refuses a bad database name with the stage message and writes nothing', async () => {
    for (const bad of ['a/b', 'a b', 'a"b']) {
      await assertServerError(
        () =>
          src()
            .aggregate([{ $out: { db: bad, coll: 'x' } }])
            .toArray(),
        {
          code: 73,
          codeName: 'InvalidNamespace',
          message: `Invalid $out target namespace, ${bad}.x`,
        }
      );
      await assertServerError(
        () =>
          src()
            .aggregate([{ $merge: { into: { db: bad, coll: 'x' } } }])
            .toArray(),
        {
          code: 73,
          codeName: 'InvalidNamespace',
          message: `Invalid $merge target namespace: '${bad}.x'`,
        }
      );
    }
  });

  it('a non-string db is a type error', async () => {
    await assertServerError(
      () =>
        src()
          .aggregate([{ $out: { db: 5, coll: 'x' } }])
          .toArray(),
      {
        code: 14,
        codeName: 'TypeMismatch',
        message: "BSON field '$out.db' is the wrong type 'int', expected type 'string'",
      }
    );
    await assertServerError(
      () =>
        src()
          .aggregate([{ $merge: { into: { db: 5, coll: 'x' } } }])
          .toArray(),
      {
        code: 14,
        codeName: 'TypeMismatch',
        message: "BSON field 'into.db' is the wrong type 'int', expected type 'string'",
      }
    );
  });

  it('$merge into { db } with no coll is refused', async () => {
    await assertServerError(
      () =>
        src()
          .aggregate([{ $merge: { into: { db: `${dbName}_b` } } }])
          .toArray(),
      {
        code: 5786801,
        codeName: 'Location5786801',
        message: "$merge 'into' field must specify a 'coll' that is not empty, null or undefined",
      }
    );
  });
});
