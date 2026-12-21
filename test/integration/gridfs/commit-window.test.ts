/**
 * MAN-75: GridFS `_commit` writes the file row first and moves the bytes into
 * place second (so a duplicate id is refused before anything on disk is
 * touched). Between the two steps a reader can find a row whose bytes are not
 * there yet. This is what that reader sees.
 *
 * MangoDB only: MongoDB's GridFS is the driver's own and has no such window.
 *
 * The window is held open without a sleep or a test hook in the production
 * code: `insertOne` on the bucket's `.files` collection is wrapped so that,
 * once the row is in, it waits on a gate before returning. `_commit` renames
 * only after `insertOne` returns, so while the gate is closed the row exists
 * and the bytes do not. The upload holds the bucket lock for that time; a
 * reader that needed the bucket lock would deadlock the test.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { randomBytes, randomUUID } from 'node:crypto';
import { readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MangoClient, GridFSBucket, type MangoDb } from '../../../src/index.ts';
import { isMongoDBMode } from '../../test-harness.ts';

async function upload(stream: NodeJS.WritableStream, data: Buffer | string): Promise<void> {
  await pipeline(Readable.from([Buffer.from(data)]), stream);
}

async function readAll(stream: Readable): Promise<Buffer> {
  const parts: Buffer[] = [];
  for await (const part of stream) parts.push(part as Buffer);
  return Buffer.concat(parts);
}

async function failure(promise: Promise<unknown>): Promise<Error & { code?: unknown }> {
  try {
    await promise;
  } catch (error) {
    return error as Error & { code?: unknown };
  }
  assert.fail('expected a failure');
}

describe('GridFSBucket commit window (MangoDB)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let client: MangoClient;
  let db: MangoDb;
  let n = 0;

  before(async () => {
    dataDir = join(tmpdir(), `mangodb_window_${randomUUID()}`);
    client = new MangoClient(dataDir);
    await client.connect();
    db = client.db('window_db');
  });

  after(async () => {
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  /**
   * Start uploading `data` as id `W` and return once its row is stored and
   * its bytes are not. `release()` lets the upload finish; `done` settles
   * when it has.
   */
  async function openWindow(
    bucket: GridFSBucket,
    data: Buffer
  ): Promise<{ release: () => void; done: Promise<void> }> {
    const files = bucket.s._filesCollection;
    const realInsert = files.insertOne.bind(files);
    let reached!: () => void;
    const inWindow = new Promise<void>((resolve) => (reached = resolve));
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    files.insertOne = (async (...args: Parameters<typeof realInsert>) => {
      const result = await realInsert(...args);
      reached();
      await gate;
      return result;
    }) as typeof files.insertOne;

    const done = upload(bucket.openUploadStreamWithId('W', 'w.bin'), data);
    // If the upload fails before the row is in, surface that instead of hanging.
    await Promise.race([inWindow, done]);
    return { release, done };
  }

  it(
    'a download opened in the window fails with FileNotFound, by id and by name',
    {
      timeout: 20_000,
    },
    async () => {
      const bucket = new GridFSBucket(db, { bucketName: `w${n++}` });
      const data = randomBytes(4096);
      const { release, done } = await openWindow(bucket, data);
      try {
        // The row is visible to find() ...
        const rows = await bucket.find({}).toArray();
        assert.deepStrictEqual(
          rows.map((r) => [r._id, r.filename, r.length]),
          [['W', 'w.bin', 4096]]
        );
        // ... and its bytes are not on disk.
        const dir = join(dataDir, 'window_db', bucket.s.options.bucketName);
        assert.deepStrictEqual(
          (await readdir(dir)).filter((f) => !f.endsWith('.tmp')),
          []
        );

        // The reader finishes while the upload still holds the bucket lock, so
        // it takes none. It gets the error for a missing file, not a raw ENOENT,
        // not an empty or short body.
        const opens: Array<[() => Readable, string]> = [
          [() => bucket.openDownloadStream('W'), 'FileNotFound: file W was not found'],
          [
            () => bucket.openDownloadStreamByName('w.bin'),
            'FileNotFound: file w.bin was not found',
          ],
        ];
        for (const [open, message] of opens) {
          const err = await failure(readAll(open()));
          assert.strictEqual(err.name, 'MongoRuntimeError');
          assert.strictEqual(err.code, 'ENOENT');
          assert.strictEqual(err.message, message);
        }
      } finally {
        release();
        await done;
      }

      // Once the upload has finished, the same download returns every byte.
      assert.ok((await readAll(bucket.openDownloadStream('W'))).equals(data));
      assert.ok((await readAll(bucket.openDownloadStreamByName('w.bin'))).equals(data));
    }
  );

  it(
    'an empty file has nothing to wait for: its download is empty, not an error',
    {
      timeout: 20_000,
    },
    async () => {
      const bucket = new GridFSBucket(db, { bucketName: `w${n++}` });
      const { release, done } = await openWindow(bucket, Buffer.alloc(0));
      try {
        assert.strictEqual((await readAll(bucket.openDownloadStream('W'))).length, 0);
      } finally {
        release();
        await done;
      }
    }
  );
});
