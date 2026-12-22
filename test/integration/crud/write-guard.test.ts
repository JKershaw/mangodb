/**
 * Guard (MAN-44, piece 3), MangoDB only: a collection's data file is changed only
 * by `appendFrame` (an insert) and `writeCollectionFile` (every rewrite), both in
 * src/collection-file.ts. Any other code that writes bytes into a data file, or
 * renames something over one, skips the framing, the fsync order, recovery and
 * key-state handling, so this fails when a new write path appears.
 *
 * It spies on the fs calls that put bytes in a file (FileHandle write, writeFile
 * and truncate, `fs/promises` writeFile and appendFile, and rename) while the
 * CRUD verbs, `$out`, `$merge`, GridFS, index changes, rename and drop run, and
 * looks at who called.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import fsp from 'node:fs/promises';
import { once } from 'node:events';
import { syncBuiltinESMExports } from 'node:module';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { MangoClient, GridFSBucket } from '../../../src/index.ts';
import { nameFor } from '../../../src/storage-paths.ts';
import { isMongoDBMode } from '../../test-harness.ts';

interface Write {
  op: string;
  path: string;
  stack: string;
}

describe(
  'Collection files are written only by the append writer and the rewrite (MangoDB)',
  {
    skip: isMongoDBMode(),
  },
  () => {
    let dataDir: string;
    let client: MangoClient;
    const writes: Write[] = [];
    const restore: Array<() => void> = [];

    /** Replace `target[name]` with a recording wrapper until `restore` runs. */
    function spy(
      target: Record<string, unknown>,
      name: string,
      record: (args: unknown[], self: unknown) => void
    ) {
      const real = target[name] as (...args: unknown[]) => unknown;
      target[name] = function (this: unknown, ...args: unknown[]) {
        record(args, this);
        return real.apply(this, args);
      };
      restore.push(() => {
        target[name] = real;
      });
    }

    beforeEach(async () => {
      dataDir = await mkdtemp(join(tmpdir(), 'mango-guard-'));
      writes.length = 0;
      const paths = new WeakMap<object, string>();
      const note = (op: string, path: string) =>
        writes.push({ op, path, stack: new Error().stack ?? '' });

      const realOpen = fsp.open;
      const probe = await realOpen(join(dataDir, 'probe'), 'w');
      const handleProto = Object.getPrototypeOf(probe) as Record<string, unknown>;
      await probe.close();

      const fspRecord = fsp as unknown as Record<string, unknown>;
      const openWrapper = async (...args: Parameters<typeof realOpen>) => {
        const handle = await realOpen(...args);
        paths.set(handle, String(args[0]));
        return handle;
      };
      fspRecord.open = openWrapper;
      restore.push(() => {
        fspRecord.open = realOpen;
        syncBuiltinESMExports();
      });
      for (const name of ['write', 'writeFile', 'truncate']) {
        spy(handleProto, name, (_args, self) => note(name, paths.get(self as object) ?? '?'));
      }
      spy(fspRecord, 'writeFile', (args) => note('writeFile(path)', String(args[0])));
      spy(fspRecord, 'appendFile', (args) => note('appendFile', String(args[0])));
      // `collection.rename` moves a whole file under its new name: a move, not new content. A rename
      // of a temp file over a name is a write.
      spy(fspRecord, 'rename', (args) => {
        if (String(args[0]).includes('.tmp-')) note('rename', String(args[1]));
      });
      syncBuiltinESMExports();

      client = new MangoClient(dataDir);
      await client.connect();
    });

    afterEach(async () => {
      while (restore.length) restore.pop()!();
      syncBuiltinESMExports();
      await client.close();
      await rm(dataDir, { recursive: true, force: true });
    });

    /** The data file a path belongs to (a temp file is `<data file>.tmp-<uuid>`), or null. */
    function dataFileOf(path: string): string | null {
      const name = basename(path).replace(/\.tmp-[0-9a-f-]+$/, '');
      return nameFor(name)?.kind === 'data' ? name : null;
    }

    it('every write to a data file comes from src/collection-file.ts', async () => {
      const db = client.db('app');
      const c = db.collection('c');
      await c.insertOne({ _id: 1, n: 1 });
      await c.insertMany([{ _id: 2 }, { _id: 3 }]);
      await c.updateOne({ _id: 2 }, { $set: { n: 2 } });
      await c.updateOne({ _id: 7 }, { $set: { n: 7 } }, { upsert: true });
      await c.replaceOne({ _id: 8 }, { n: 8 }, { upsert: true });
      await c.findOneAndUpdate({ _id: 9 }, { $set: { n: 9 } }, { upsert: true });
      await c.findOneAndReplace({ _id: 10 }, { n: 10 }, { upsert: true });
      await c.findOneAndDelete({ _id: 10 });
      await c.deleteOne({ _id: 1 });
      await c.bulkWrite([
        { insertOne: { document: { _id: 20 } } },
        { updateOne: { filter: { _id: 21 }, update: { $set: { n: 1 } }, upsert: true } },
        { deleteOne: { filter: { _id: 20 } } },
      ]);
      await c.createIndex({ n: 1 });
      await c.aggregate([{ $match: { n: 2 } }, { $out: 'out' } as never]).toArray();
      await c.aggregate([{ $match: {} }, { $merge: { into: 'merged' } } as never]).toArray();
      await db.collection('out').rename('renamed');
      const upload = new GridFSBucket(db).openUploadStream('f.txt');
      const finished = once(upload, 'finish');
      upload.end(Buffer.from('bytes'));
      await finished;
      await db.collection('merged').drop();
      await c.deleteMany({});

      const ours = writes.filter((w) => dataFileOf(w.path) !== null);
      assert.ok(ours.length > 10, `the spy saw the data file writes (${ours.length})`);
      assert.ok(
        ours.some((w) => w.op === 'write'),
        'an append was seen'
      );
      assert.ok(
        ours.some((w) => w.op === 'rename'),
        'a rewrite was seen'
      );
      const strangers = ours.filter((w) => !w.stack.includes('src/collection-file.ts'));
      assert.deepStrictEqual(
        strangers.map((w) => `${w.op} ${w.path}`),
        [],
        'a data file was written by code other than collection-file.ts'
      );
    });
  }
);
