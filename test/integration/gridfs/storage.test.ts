/**
 * GridFSBucket on-disk storage tests (MAN-46). MangoDB only: they check
 * where the bytes live, which has no MongoDB equivalent.
 *
 * - file rows in `<db>/<bucket>.files.json`, bytes in `<db>/<bucket>/<key>`
 * - bytes never inside the JSON
 * - delete/drop/abort/failed uploads leave nothing behind
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdir, readdir, readFile, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient, GridFSBucket, type MangoDb } from '../../../src/index.ts';
import type { GridFSBucketWriteStream } from '../../../src/gridfs.ts';
import { isMongoDBMode } from '../../test-harness.ts';
import { readStoredFile } from '../../helpers/stored-file.ts';

async function upload(stream: GridFSBucketWriteStream, data: Buffer | string): Promise<void> {
  await pipeline(Readable.from([Buffer.from(data)]), stream);
}

async function exists(path: string): Promise<boolean> {
  try {
    await stat(path);
    return true;
  } catch {
    return false;
  }
}

describe('GridFSBucket storage (MangoDB)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let client: MangoClient;
  let db: MangoDb;
  let dbDir: string;

  before(async () => {
    dataDir = join(tmpdir(), `mangodb_gridfs_${randomUUID()}`);
    client = new MangoClient(dataDir);
    await client.connect();
    db = client.db('files_db');
    dbDir = join(dataDir, 'files_db');
  });

  after(async () => {
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  it('keeps bytes as a plain file under <dataDir>/<db>/<bucket>/<id>, not in the JSON', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'attachments' });
    const data = randomBytes(64 * 1024);
    const up = bucket.openUploadStream('photo.jpg');
    await upload(up, data);

    const bytesPath = join(dbDir, 'attachments', up.id.toHexString());
    assert.ok((await readFile(bytesPath)).equals(data));

    const json = await readFile(join(dbDir, 'attachments.files.json'), 'utf-8');
    assert.ok(json.length < 1024, `files JSON should hold only the row, got ${json.length} bytes`);
    assert.ok(!json.includes(data.toString('base64').slice(0, 32)));
    assert.match(json, /"filename":"photo.jpg"/);

    // No chunks collection; the files collection is an ordinary collection.
    const names = (await db.listCollections().toArray()).map((c) => c.name);
    assert.ok(names.includes('attachments.files'));
    assert.ok(!names.some((n) => n.endsWith('.chunks')));
    const stats = await db.stats();
    assert.ok(stats.collections >= 1);
  });

  it('stores non-ObjectId ids under a filesystem-safe name', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'odd_ids' });
    await upload(bucket.openUploadStreamWithId('../../escape/../x', 'a'), 'aaa');
    await upload(bucket.openUploadStreamWithId({ nested: 'id' }, 'b'), 'bbb');

    const entries = await readdir(join(dbDir, 'odd_ids'));
    assert.strictEqual(entries.length, 2);
    for (const entry of entries) assert.match(entry, /^id-[0-9a-f]{64}$/);
    assert.ok(!(await exists(join(dataDir, 'escape'))));
  });

  it('delete removes both the row and the bytes', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'del' });
    const up = bucket.openUploadStream('gone.txt');
    await upload(up, 'bye');
    const bytesPath = join(dbDir, 'del', up.id.toHexString());
    assert.ok(await exists(bytesPath));

    await bucket.delete(up.id);
    assert.ok(!(await exists(bytesPath)));
    assert.strictEqual(await db.collection('del.files').countDocuments(), 0);
  });

  it('drop removes the bucket folder and the files collection', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'dropme' });
    await upload(bucket.openUploadStream('a'), 'a');
    await upload(bucket.openUploadStream('b'), 'b');

    await bucket.drop();
    assert.ok(!(await exists(join(dbDir, 'dropme'))));
    assert.ok(!(await exists(join(dbDir, 'dropme.files.json'))));
  });

  it('abort, destroy and a failed upload leave no bytes or temp files', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'tidy' });
    const dir = join(dbDir, 'tidy');

    const aborted = bucket.openUploadStream('aborted');
    aborted.on('error', () => {});
    aborted.write('partial data');
    await aborted.abort();

    const destroyed = bucket.openUploadStream('destroyed');
    destroyed.on('error', () => {});
    destroyed.write('partial data');
    await new Promise((resolve) =>
      destroyed.destroy(new Error('client went away')).on('close', resolve)
    );

    await upload(bucket.openUploadStreamWithId('same', 'first'), 'first');
    await assert.rejects(upload(bucket.openUploadStreamWithId('same', 'second'), 'second'), {
      code: 11000,
    });

    const entries = await readdir(dir);
    assert.strictEqual(entries.length, 1, `expected only the committed file, got ${entries}`);
    assert.strictEqual(await readFile(join(dir, entries[0]), 'utf-8'), 'first');
  });

  it('a failed row insert removes the bytes it just placed', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'rowfail' });
    const dir = join(dbDir, 'rowfail');
    const files = bucket.s._filesCollection;
    const realInsert = files.insertOne.bind(files);
    let calls = 0;
    files.insertOne = (async (...args: Parameters<typeof realInsert>) => {
      if (calls++ === 0) throw new Error('disk full');
      return realInsert(...args);
    }) as typeof files.insertOne;

    const up = bucket.openUploadStream('lost.txt');
    await assert.rejects(upload(up, 'never committed'), /disk full/);
    assert.ok(!(await exists(join(dir, up.id.toHexString()))));
    const entries = await readdir(dir);
    assert.deepStrictEqual(
      entries.filter((e) => e.endsWith('.tmp')),
      []
    );
    assert.deepStrictEqual(entries, []);
    assert.strictEqual(await files.countDocuments(), 0);
  });

  it('uploading an existing id again fails with 11000 and leaves the first bytes and no temp file', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'dupid' });
    const dir = join(dbDir, 'dupid');
    const first = randomBytes(5000);
    const second = randomBytes(7000);
    await upload(bucket.openUploadStreamWithId('X', 'first.bin'), first);

    const err = await upload(bucket.openUploadStreamWithId('X', 'second.bin'), second).catch(
      (e: unknown) => e as { code?: number; message: string }
    );
    assert.strictEqual((err as { code?: number }).code, 11000);
    assert.match(
      (err as Error).message,
      new RegExp(
        `^E11000 duplicate key error collection: files_db\\.dupid\\.files index: _id_ dup key: \\{ _id: "X" \\}$`
      )
    );

    // The first file is intact, byte for byte, and nothing else is on disk.
    assert.deepStrictEqual(await readdir(dir), [bucket._pathFor('X').split('/').pop()]);
    assert.ok((await readFile(bucket._pathFor('X'))).equals(first));
    const rows = await bucket.find({}).toArray();
    assert.deepStrictEqual(
      rows.map((r) => [r.filename, r.length]),
      [['first.bin', 5000]]
    );
    const down = bucket.openDownloadStream('X' as never);
    const parts: Buffer[] = [];
    for await (const part of down) parts.push(part as Buffer);
    assert.ok(Buffer.concat(parts).equals(first));
  });

  it('a failed move of the bytes leaves no row and throws the move error', async () => {
    const bucket = new GridFSBucket(db, { bucketName: 'movefail' });
    const dir = join(dbDir, 'movefail');
    // A non-empty folder where the bytes belong: rename cannot replace it.
    const blocker = bucket._pathFor('Y');
    await mkdir(join(blocker, 'inner'), { recursive: true });

    const err = await upload(bucket.openUploadStreamWithId('Y', 'y.bin'), 'bytes').catch(
      (e: unknown) => e as NodeJS.ErrnoException
    );
    assert.ok(err instanceof Error, 'the upload failed');
    assert.match(String((err as NodeJS.ErrnoException).code), /^(ENOTEMPTY|EISDIR|EEXIST)$/);
    assert.match((err as Error).message, /rename/);

    assert.strictEqual(await bucket.s._filesCollection.countDocuments(), 0);
    assert.deepStrictEqual(await readdir(dir), [blocker.split('/').pop()]);
    assert.deepStrictEqual(await readdir(blocker), ['inner']);
  });

  it('refuses a bucket name that would leave the database folder', () => {
    for (const bucketName of ['../evil', 'a/b', '..', '']) {
      assert.throws(() => new GridFSBucket(db, { bucketName }), {
        name: 'MongoInvalidArgumentError',
      });
    }
  });

  it('a Buffer field in an ordinary document is stored as $binary', async () => {
    const collection = db.collection('blobs');
    await collection.insertOne({ _id: 1, data: Buffer.from([1, 2, 3]) });
    const json = await readStoredFile(join(dbDir, 'blobs.json'));
    assert.deepStrictEqual(json[0]!.data, { $binary: { base64: 'AQID', subType: '00' } });
  });
});
