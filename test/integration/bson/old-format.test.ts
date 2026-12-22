/**
 * Files written before MAN-68 read unchanged. MangoDB only: the files are written by hand in
 * the format every earlier version used (`$oid`, `$date` as an ISO string, `$binary`).
 *
 * The new Extended JSON forms (`$numberDecimal`, `$numberLong`, ...) are additions: the three
 * old wire forms keep their shape, so an ObjectId, a Date or a Binary written by an older
 * version is read, queried and written back exactly as before, and a collection written now
 * has the same wire form for them.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { randomUUID } from 'node:crypto';
import { mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient } from '../../../src/index.ts';
import { isMongoDBMode } from '../../test-harness.ts';
import { describeValue, foreignBson, ownBson } from './bson-helpers.ts';
import { readStoredFile } from '../../helpers/stored-file.ts';

describe('Files in the old format (MangoDB)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  const file = () => join(dataDir, 'old', 'things.json');
  const OLD_FILE = [
    {
      _id: { $oid: '507f1f77bcf86cd799439011' },
      when: { $date: '2024-01-02T03:04:05.678Z' },
      bin: { $binary: { base64: 'AQID', subType: '00' } },
      n: 7,
      s: 'text',
      nested: {
        id: { $oid: '507f1f77bcf86cd799439012' },
        list: [{ $date: '2020-01-01T00:00:00.000Z' }],
      },
    },
  ];

  before(async () => {
    dataDir = join(tmpdir(), `mangodb_oldformat_${randomUUID()}`);
    await mkdir(join(dataDir, 'old'), { recursive: true });
    await writeFile(file(), JSON.stringify(OLD_FILE));
  });

  after(async () => {
    await rm(dataDir, { recursive: true, force: true });
  });

  it('reads an ObjectId, a Date and a Binary as before', async () => {
    const client = new MangoClient(dataDir);
    await client.connect();
    try {
      const doc = await client.db('old').collection('things').findOne({});
      assert.strictEqual(
        describeValue(doc),
        '{_id: ObjectId(507f1f77bcf86cd799439011), when: Date(2024-01-02T03:04:05.678Z), bin: Binary(0, 010203), n: number:7, s: string:text, nested: {id: ObjectId(507f1f77bcf86cd799439012), list: [Date(2020-01-01T00:00:00.000Z)]}}'
      );
      assert.ok(doc!._id instanceof ownBson.ObjectId);
    } finally {
      await client.close();
    }
  });

  it('finds the old rows by ObjectId, from either bson copy', async () => {
    const client = new MangoClient(dataDir);
    await client.connect();
    try {
      const c = client.db('old').collection('things');
      for (const copy of [ownBson, foreignBson]) {
        const id = new copy.ObjectId('507f1f77bcf86cd799439011');
        assert.ok(await c.findOne({ _id: id } as never), copy === ownBson ? 'own' : 'foreign');
      }
    } finally {
      await client.close();
    }
  });

  it('writes the three old forms in the old shape, and reads the file back after close and reopen', async () => {
    const client = new MangoClient(dataDir);
    await client.connect();
    const c = client.db('old').collection('written');
    await c.insertOne({
      _id: new foreignBson.ObjectId('507f1f77bcf86cd799439013'),
      when: new Date('2024-05-06T07:08:09.010Z'),
      bin: Buffer.from([1, 2, 3]),
    } as never);
    await client.close();

    const raw = await readStoredFile(join(dataDir, 'old', 'written.json'));
    assert.deepStrictEqual(raw, [
      {
        _id: { $oid: '507f1f77bcf86cd799439013' },
        when: { $date: '2024-05-06T07:08:09.010Z' },
        bin: { $binary: { base64: 'AQID', subType: '00' } },
      },
    ]);

    const again = new MangoClient(dataDir);
    await again.connect();
    try {
      const doc = await again.db('old').collection('written').findOne({});
      assert.strictEqual(
        describeValue(doc),
        '{_id: ObjectId(507f1f77bcf86cd799439013), when: Date(2024-05-06T07:08:09.010Z), bin: Binary(0, 010203)}'
      );
    } finally {
      await again.close();
    }
  });

  it('a document is not rewritten into a new form just by being updated', async () => {
    const client = new MangoClient(dataDir);
    await client.connect();
    await client
      .db('old')
      .collection('things')
      .updateOne({}, { $set: { n: 8 } });
    await client.close();
    const raw = await readStoredFile(file());
    assert.deepStrictEqual(raw, [{ ...OLD_FILE[0], n: 8 }]);
  });
});
