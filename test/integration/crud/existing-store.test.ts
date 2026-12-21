/**
 * An existing store reads unchanged (MAN-59). MangoDB only: the files are
 * written by hand in the layout every earlier version used.
 *
 * The name-to-file rule now escapes some names, but only the ones that could
 * not be a plain file name. Every name that worked before keeps its file, so
 * data on disk is still found under the same collection name.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { randomUUID } from 'node:crypto';
import { mkdir, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient } from '../../../src/index.ts';
import { isMongoDBMode } from '../../test-harness.ts';

describe('Existing store layout (MangoDB)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let client: MangoClient;
  const dbDir = () => join(dataDir, 'old');

  // Names that worked before MAN-59, and that must keep working.
  const OLD_NAMES = ['Users', 'a.b', 'a.json.b', 'x.json', '50%', '%41', 'a b', 'ünï'];

  before(async () => {
    dataDir = join(tmpdir(), `mangodb_existing_${randomUUID()}`);
    await mkdir(dbDir(), { recursive: true });
    for (const name of OLD_NAMES) {
      await writeFile(join(dbDir(), `${name}.json`), JSON.stringify([{ _id: 1, from: name }]));
    }
    // Collection `Users` also had an index file of the old shape.
    await writeFile(
      join(dbDir(), 'Users.indexes.json'),
      JSON.stringify({
        indexes: [
          { v: 2, key: { _id: 1 }, name: '_id_' },
          { v: 2, key: { from: 1 }, name: 'from_1' },
        ],
      })
    );
    client = new MangoClient(dataDir);
    await client.connect();
  });

  after(async () => {
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  it('finds the documents of every old file under the same collection name', async () => {
    for (const name of OLD_NAMES) {
      assert.deepStrictEqual(
        await client.db('old').collection(name).find({}).toArray(),
        [{ _id: 1, from: name }],
        name
      );
    }
  });

  it('reads the old index file', async () => {
    const names = (await client.db('old').collection('Users').indexes()).map((i) => i.name);
    assert.deepStrictEqual(names.sort(), ['_id_', 'from_1']);
  });

  it('lists every old collection, and only those', async () => {
    const listed = await client.db('old').listCollections({}, { nameOnly: true }).toArray();
    assert.deepStrictEqual(listed.map((c) => c.name).sort(), [...OLD_NAMES].sort());
    assert.strictEqual((await client.db('old').stats()).collections, OLD_NAMES.length);
  });

  it('writes back to the same file, not a new one', async () => {
    const before = (await readdir(dbDir())).sort();
    await client.db('old').collection('a.json.b').insertOne({ _id: 2, from: 'again' });
    await client
      .db('old')
      .collection('Users')
      .updateOne({ _id: 1 }, { $set: { seen: true } });
    assert.deepStrictEqual((await readdir(dbDir())).sort(), before);
    assert.strictEqual(await client.db('old').collection('a.json.b').countDocuments(), 2);
  });
});
