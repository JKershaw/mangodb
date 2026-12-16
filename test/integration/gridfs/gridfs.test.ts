/**
 * GridFSBucket compatibility tests (MAN-46).
 *
 * The same code runs against the driver's GridFSBucket on MongoDB and
 * MangoDB's GridFSBucket; only the constructor differs (see
 * createGridFSBucket in the harness). Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { once } from 'node:events';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { randomBytes } from 'node:crypto';
import { ObjectId } from 'bson';
import {
  createTestClient,
  createGridFSBucket,
  getTestModeName,
  type TestClient,
  type TestDb,
  type TestGridFSBucket,
  type TestGridFSDownloadStream,
  type TestGridFSUploadStream,
} from '../../test-harness.ts';

async function upload(stream: TestGridFSUploadStream, data: Buffer | string): Promise<void> {
  await pipeline(Readable.from([Buffer.from(data)]), stream);
}

async function readAll(stream: TestGridFSDownloadStream): Promise<Buffer> {
  const parts: Buffer[] = [];
  for await (const part of stream) parts.push(part as Buffer);
  return Buffer.concat(parts);
}

/** Read a stream to its end and return the error it failed with. */
async function readError(stream: TestGridFSDownloadStream): Promise<Error & { code?: unknown }> {
  try {
    await readAll(stream);
  } catch (error) {
    return error as Error & { code?: unknown };
  }
  assert.fail('expected the download stream to fail');
}

async function uploadError(
  stream: TestGridFSUploadStream,
  data: string
): Promise<Error & { code?: unknown }> {
  try {
    await upload(stream, data);
  } catch (error) {
    return error as Error & { code?: unknown };
  }
  assert.fail('expected the upload to fail');
}

describe(`GridFSBucket (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let db: TestDb;
  let n = 0;
  /** A fresh bucket per test so tests do not see each other's files. */
  const bucket = (options: { chunkSizeBytes?: number } = {}): TestGridFSBucket =>
    createGridFSBucket(db, { bucketName: `b${++n}`, ...options });

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    await client.connect();
    db = client.db(result.dbName);
  });

  after(async () => {
    await cleanup();
  });

  it('uploads, lists, downloads (whole and a byte range) and deletes a file', async () => {
    const files = bucket({ chunkSizeBytes: 4 });
    const up = files.openUploadStream('hello.txt', { metadata: { owner: 'ann' } });
    assert.ok(up.id instanceof Object, 'upload stream has an id before writing');
    await upload(up, '0123456789');

    const rows = await files.find({ filename: 'hello.txt' }).toArray();
    assert.strictEqual(rows.length, 1);
    const row = rows[0];
    assert.strictEqual(String(row._id), String(up.id));
    assert.strictEqual(row.length, 10);
    assert.strictEqual(row.chunkSize, 4);
    assert.strictEqual(row.filename, 'hello.txt');
    assert.ok(row.uploadDate instanceof Date);
    assert.deepStrictEqual(row.metadata, { owner: 'ann' });
    assert.deepStrictEqual(Object.keys(row), [
      '_id',
      'length',
      'chunkSize',
      'uploadDate',
      'filename',
      'metadata',
    ]);
    assert.deepStrictEqual(up.gridFSFile?.filename, 'hello.txt');

    assert.strictEqual((await readAll(files.openDownloadStream(up.id))).toString(), '0123456789');
    // end is exclusive, and the range may span chunk boundaries.
    assert.strictEqual(
      (await readAll(files.openDownloadStream(up.id, { start: 2, end: 7 }))).toString(),
      '23456'
    );
    assert.strictEqual(
      (await readAll(files.openDownloadStream(up.id, { start: 4, end: 8 }))).toString(),
      '4567'
    );
    assert.strictEqual(
      (await readAll(files.openDownloadStream(up.id, { end: 5 }))).toString(),
      '01234'
    );
    assert.strictEqual(
      (await readAll(files.openDownloadStream(up.id).start(6).end(10))).toString(),
      '6789'
    );

    await files.delete(up.id);
    assert.deepStrictEqual(await files.find({}).toArray(), []);
    const err = await readError(files.openDownloadStream(up.id));
    assert.strictEqual(err.message, `FileNotFound: file ${up.id} was not found`);
  });

  it('creates the {filename: 1, uploadDate: 1} index on the files collection on first upload', async () => {
    const files = createGridFSBucket(db, { bucketName: 'idxcheck' });
    await upload(files.openUploadStream('a.txt'), 'a');
    const indexes = await db.collection('idxcheck.files').listIndexes().toArray();
    assert.ok(
      indexes.some(
        (idx) => JSON.stringify(idx.key) === JSON.stringify({ filename: 1, uploadDate: 1 })
      ),
      `expected a {filename:1, uploadDate:1} index, got ${JSON.stringify(indexes.map((i) => i.key))}`
    );
  });

  it('round-trips binary content larger than several chunks', async () => {
    const files = bucket({ chunkSizeBytes: 1024 });
    const data = randomBytes(10 * 1024 + 17);
    const up = files.openUploadStream('blob.bin');
    // Write in uneven pieces to cross chunk boundaries mid-write.
    await pipeline(
      Readable.from([data.subarray(0, 1000), data.subarray(1000, 5000), data.subarray(5000)]),
      up
    );
    assert.ok((await readAll(files.openDownloadStream(up.id))).equals(data));
    assert.ok(
      (await readAll(files.openDownloadStream(up.id, { start: 1000, end: 9000 }))).equals(
        data.subarray(1000, 9000)
      )
    );
  });

  it('openUploadStreamWithId uses the given id, of any type', async () => {
    const files = bucket();
    const oid = new ObjectId();
    await upload(files.openUploadStreamWithId(oid, 'a.txt'), 'by objectid');
    await upload(files.openUploadStreamWithId('custom-id', 'b.txt'), 'by string');
    await upload(files.openUploadStreamWithId(42, 'c.txt'), 'by number');

    assert.strictEqual((await readAll(files.openDownloadStream(oid))).toString(), 'by objectid');
    assert.strictEqual(
      (await readAll(files.openDownloadStream('custom-id'))).toString(),
      'by string'
    );
    assert.strictEqual((await readAll(files.openDownloadStream(42))).toString(), 'by number');
    // '42' (string) is a different id from 42 (number).
    const err = await readError(files.openDownloadStream('42'));
    assert.strictEqual(err.message, 'FileNotFound: file 42 was not found');
  });

  it('openDownloadStreamByName picks revisions by upload date', async () => {
    const files = bucket();
    for (const content of ['v1', 'v2', 'v3']) {
      await upload(files.openUploadStream('doc.txt'), content);
      // uploadDate has millisecond precision; keep revisions distinct.
      await new Promise((r) => setTimeout(r, 5));
    }
    const byName = async (revision?: number) =>
      (
        await readAll(
          files.openDownloadStreamByName(
            'doc.txt',
            revision === undefined ? undefined : { revision }
          )
        )
      ).toString();
    assert.strictEqual(await byName(), 'v3');
    assert.strictEqual(await byName(-1), 'v3');
    assert.strictEqual(await byName(-2), 'v2');
    assert.strictEqual(await byName(0), 'v1');
    assert.strictEqual(await byName(2), 'v3');

    const err = await readError(files.openDownloadStreamByName('doc.txt', { revision: 5 }));
    assert.strictEqual(err.message, 'FileNotFound: file doc.txt was not found');
    assert.strictEqual(err.code, 'ENOENT');
  });

  it('find works like any other query, with sort', async () => {
    const files = bucket();
    await upload(files.openUploadStream('b.txt', { metadata: { kind: 'note' } }), 'bb');
    await upload(files.openUploadStream('a.txt', { metadata: { kind: 'note' } }), 'a');
    await upload(files.openUploadStream('c.png', { metadata: { kind: 'image' } }), 'ccc');

    const notes = await files
      .find({ 'metadata.kind': 'note' }, { sort: { filename: 1 } })
      .toArray();
    assert.deepStrictEqual(
      notes.map((f) => [f.filename, f.length]),
      [
        ['a.txt', 1],
        ['b.txt', 2],
      ]
    );
    const big = await files.find({ length: { $gte: 2 } }).toArray();
    assert.strictEqual(big.length, 2);
  });

  it('rename changes the filename', async () => {
    const files = bucket();
    const up = files.openUploadStream('old.txt');
    await upload(up, 'x');
    await files.rename(up.id, 'new.txt');
    const rows = await files.find({}).toArray();
    assert.deepStrictEqual(
      rows.map((r) => r.filename),
      ['new.txt']
    );
    assert.strictEqual((await readAll(files.openDownloadStreamByName('new.txt'))).toString(), 'x');
  });

  it('drop removes every file', async () => {
    const files = bucket();
    const up = files.openUploadStream('a.txt');
    await upload(up, 'aaa');
    await upload(files.openUploadStream('b.txt'), 'bbb');

    await files.drop();
    assert.deepStrictEqual(await files.find({}).toArray(), []);
    const err = await readError(files.openDownloadStream(up.id));
    assert.strictEqual(err.message, `FileNotFound: file ${up.id} was not found`);

    // The bucket is usable again after a drop.
    const again = files.openUploadStream('c.txt');
    await upload(again, 'ccc');
    assert.strictEqual((await readAll(files.openDownloadStream(again.id))).toString(), 'ccc');
  });

  it('stores and reads an empty file', async () => {
    const files = bucket();
    const up = files.openUploadStream('empty.txt');
    up.end();
    await once(up, 'finish');
    const [row] = await files.find({}).toArray();
    assert.strictEqual(row.length, 0);
    assert.strictEqual((await readAll(files.openDownloadStream(up.id))).length, 0);
    // Range checks are skipped for an empty file, as in the driver.
    assert.strictEqual((await readAll(files.openDownloadStream(up.id, { start: 3 }))).length, 0);
  });

  describe('errors match the driver', () => {
    it('download of a missing file fails with FileNotFound / ENOENT', async () => {
      const files = bucket();
      const id = new ObjectId('000000000000000000000001');
      const err = await readError(files.openDownloadStream(id));
      assert.strictEqual(err.name, 'MongoRuntimeError');
      assert.strictEqual(err.message, 'FileNotFound: file 000000000000000000000001 was not found');
      assert.strictEqual(err.code, 'ENOENT');

      const byName = await readError(files.openDownloadStreamByName('nope.txt'));
      assert.strictEqual(byName.message, 'FileNotFound: file nope.txt was not found');
      assert.strictEqual(byName.code, 'ENOENT');
    });

    it('delete and rename of a missing file throw', async () => {
      const files = bucket();
      const id = new ObjectId('000000000000000000000001');
      await assert.rejects(files.delete(id), {
        name: 'MongoRuntimeError',
        message: 'File not found for id 000000000000000000000001',
      });
      await assert.rejects(files.rename('nope', 'x'), {
        name: 'MongoRuntimeError',
        message: 'File with id nope not found',
      });
    });

    it('range options are checked like the driver', async () => {
      const files = bucket({ chunkSizeBytes: 4 });
      const up = files.openUploadStream('r.txt');
      await upload(up, '0123456789');

      const cases: Array<[{ start?: number; end?: number }, string]> = [
        [
          { start: 11, end: 11 },
          'Stream start (11) must not be more than the length of the file (10)',
        ],
        [{ end: 11 }, 'Stream end (11) must not be more than the length of the file (10)'],
        [{ start: -1 }, 'Stream start (-1) must not be negative'],
        [{ start: 6, end: 3 }, 'Stream start (6) must not be greater than stream end (3)'],
        // The driver defaults end to 0, so start alone fails: pass both.
        [{ start: 3 }, 'Stream start (3) must not be greater than stream end (0)'],
      ];
      for (const [options, message] of cases) {
        const err = await readError(files.openDownloadStream(up.id, options));
        assert.strictEqual(err.name, 'MongoInvalidArgumentError', JSON.stringify(options));
        assert.strictEqual(err.message, message, JSON.stringify(options));
      }

      // Edge ranges that succeed.
      assert.strictEqual(
        (await readAll(files.openDownloadStream(up.id, { start: 5, end: 5 }))).length,
        0
      );
      assert.strictEqual(
        (await readAll(files.openDownloadStream(up.id, { start: 0, end: 0 }))).toString(),
        '0123456789'
      );
      assert.strictEqual(
        (await readAll(files.openDownloadStream(up.id, { start: 0, end: 10 }))).toString(),
        '0123456789'
      );
    });

    it('options cannot change once a download has started', async () => {
      const files = bucket();
      const up = files.openUploadStream('s.txt');
      await upload(up, 'abc');
      const down = files.openDownloadStream(up.id);
      const done = readAll(down);
      await once(down, 'file');
      assert.throws(() => down.start(1), {
        name: 'MongoGridFSStreamError',
        message: 'Options cannot be changed after the stream is initialized',
      });
      assert.strictEqual((await done).toString(), 'abc');
    });

    it('uploading with an existing id fails with a duplicate key error and keeps the original', async () => {
      const files = bucket();
      await upload(files.openUploadStreamWithId('dup', 'first.txt'), 'first');
      const err = await uploadError(files.openUploadStreamWithId('dup', 'second.txt'), 'second');
      assert.strictEqual(err.code, 11000);
      assert.match(err.message, /E11000 duplicate key error/);

      const rows = await files.find({}).toArray();
      assert.deepStrictEqual(
        rows.map((r) => r.filename),
        ['first.txt']
      );
      assert.strictEqual((await readAll(files.openDownloadStream('dup'))).toString(), 'first');
    });

    it('abort discards the upload and rejects misuse', async () => {
      const files = bucket();
      const up = files.openUploadStream('aborted.txt');
      up.on('error', () => {});
      up.write('partial');
      await up.abort();
      await assert.rejects(up.abort(), {
        name: 'MongoAPIError',
        message: 'Cannot call abort() on a stream twice',
      });
      assert.deepStrictEqual(await files.find({}).toArray(), []);

      const finished = files.openUploadStream('done.txt');
      await upload(finished, 'x');
      await assert.rejects(finished.abort(), {
        name: 'MongoAPIError',
        message: 'Cannot abort a stream that has already completed',
      });
    });
  });
});
