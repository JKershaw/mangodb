/**
 * Inserts append a framed commit in place (MAN-44, piece 3), MangoDB only: what
 * these tests pin is how many bytes reach the disk and which bytes, which no
 * driver can show.
 *
 * B1  bytes written per insert do not grow with the collection, for every
 *     insert-shaped entry point; nothing existing is read; the inode is kept.
 * B5  a crash at each boundary of an append reads back as the whole batch or
 *     none of it, and the torn tail is cut before the next write.
 * B6  a cursor opened before an append does not see it.
 * B10 insertion order is the file order, through appends and rewrites.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert';
import { mkdtemp, open, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import fsp from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { MangoClient } from '../../../src/index.ts';
import type { MangoCollection } from '../../../src/index.ts';
import {
  fileReadCounters,
  isKnownClean,
  resetCleanFiles,
  setAppendFaultHook,
  streamStoredEntries,
  type AppendStep,
} from '../../../src/collection-file.ts';
import { fileLockKey } from '../../../src/lock-registry.ts';
import { keyStateCount, resetKeyState } from '../../../src/key-state.ts';
import { isMongoDBMode } from '../../test-harness.ts';
import { readStoredFile, readStoredLines } from '../../helpers/stored-file.ts';

/** Count the bytes every FileHandle write puts on the disk until `stop()` is called. */
async function countWrittenBytes(): Promise<{ stop: () => number; bytes: () => number }> {
  const probe = await open(join(tmpdir(), `mango-probe-${process.pid}-${Date.now()}`), 'w');
  const proto = Object.getPrototypeOf(probe) as {
    write: (...args: unknown[]) => Promise<unknown>;
    writeFile: (data: string | Uint8Array, ...rest: unknown[]) => Promise<unknown>;
  };
  await probe.close();
  const realWrite = proto.write;
  const realWriteFile = proto.writeFile;
  let total = 0;
  proto.write = function (this: unknown, ...args: unknown[]) {
    const [buffer, offset, length] = args as [Uint8Array | string, number?, number?];
    total +=
      typeof buffer === 'string'
        ? Buffer.byteLength(buffer)
        : typeof length === 'number'
          ? length
          : buffer.length - (typeof offset === 'number' ? offset : 0);
    return realWrite.apply(this, args);
  };
  proto.writeFile = function (this: unknown, data: string | Uint8Array, ...rest: unknown[]) {
    total += typeof data === 'string' ? Buffer.byteLength(data) : data.length;
    return realWriteFile.call(this, data, ...rest);
  };
  return {
    bytes: () => total,
    stop: () => {
      proto.write = realWrite;
      proto.writeFile = realWriteFile;
      return total;
    },
  };
}

describe('Append path (MangoDB)', { skip: isMongoDBMode() }, () => {
  let dataDir: string;
  let client: MangoClient;
  let items: MangoCollection;
  let file: string;

  beforeEach(async () => {
    dataDir = await mkdtemp(join(tmpdir(), 'mango-append-'));
    client = new MangoClient(dataDir);
    await client.connect();
    items = client.db('app').collection('items');
    file = join(dataDir, 'app', 'items.json');
    resetKeyState();
    resetCleanFiles();
  });

  afterEach(async () => {
    setAppendFaultHook(undefined);
    await client.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  const id = (n: number) => `k${String(n).padStart(8, '0')}`;
  const body = (n: number) => ({ _id: id(n), n, pad: 'x'.repeat(60) });

  async function seed(count: number): Promise<void> {
    const collection = client.db('app').collection('items');
    for (let from = 0; from < count; from += 1000) {
      const batch = [];
      for (let i = from; i < Math.min(count, from + 1000); i++) batch.push(body(i));
      await collection.insertMany(batch);
    }
  }

  /** What a new process would start from: nothing known of any file. */
  function forgetEverything(): void {
    resetKeyState();
    resetCleanFiles();
  }

  describe('B1: an insert writes its own bytes, whatever the collection holds', () => {
    // Each entry point adds one new document with a fresh `_id`; `insertsPerCall` is how many.
    const entryPoints: Array<{
      name: string;
      /** The insert reads no existing document (an upsert must match its filter, so it scans). */
      readsNothing: boolean;
      run: (c: MangoCollection, n: number, client: MangoClient) => Promise<unknown>;
    }> = [
      { name: 'insertOne', readsNothing: true, run: (c, n) => c.insertOne(body(n)) },
      {
        name: 'insertMany',
        readsNothing: true,
        run: (c, n) => c.insertMany([body(n), { ...body(n + 500_000), n: -1 }]),
      },
      {
        name: 'updateOne upsert',
        readsNothing: false,
        run: (c, n) =>
          c.updateOne(
            { _id: id(n) } as never,
            { $set: { n, pad: 'x'.repeat(60) } },
            { upsert: true }
          ),
      },
      {
        name: 'replaceOne upsert',
        readsNothing: false,
        run: (c, n) => c.replaceOne({ _id: id(n) } as never, body(n), { upsert: true }),
      },
      {
        name: 'findOneAndUpdate upsert',
        readsNothing: false,
        run: (c, n) =>
          c.findOneAndUpdate(
            { _id: id(n) } as never,
            { $set: { n, pad: 'x'.repeat(60) } },
            { upsert: true }
          ),
      },
      {
        name: 'findOneAndReplace upsert',
        readsNothing: false,
        run: (c, n) => c.findOneAndReplace({ _id: id(n) } as never, body(n), { upsert: true }),
      },
      {
        name: 'bulkWrite upsert',
        readsNothing: false,
        run: (c, n) =>
          c.bulkWrite([
            {
              updateOne: {
                filter: { _id: id(n) },
                update: { $set: { n, pad: 'x'.repeat(60) } },
                upsert: true,
              },
            },
          ] as never),
      },
      {
        name: '$merge insert',
        readsNothing: false,
        run: async (_c, n, cl) => {
          const source = cl.db('app').collection('source');
          await source.deleteMany({});
          await source.insertOne(body(n));
          // the source is tiny; the bytes of interest are the target's
          return source
            .aggregate([
              { $merge: { into: 'items', on: '_id', whenNotMatched: 'insert' } } as never,
            ])
            .toArray();
        },
      },
    ];

    /** Bytes written per insert, warm, on a collection of `size` documents; also checks inode and reads. */
    async function warmBytesPerInsert(
      run: (c: MangoCollection, n: number, client: MangoClient) => Promise<unknown>,
      size: number,
      readsNothing: boolean,
      name: string
    ): Promise<number> {
      await seed(size);
      forgetEverything(); // a new process: the first write is cold, the rest are warm
      const c = client.db('app').collection('items');
      await run(c, size + 1, client); // warms: recovery scan and key state
      const inoBefore = (await stat(file)).ino;
      const readBefore = fileReadCounters().documentsRead;
      const writes = await countWrittenBytes();
      const inserts = 5;
      try {
        for (let i = 0; i < inserts; i++) await run(c, size + 10 + i, client);
      } finally {
        writes.stop();
      }
      assert.strictEqual(
        (await stat(file)).ino,
        inoBefore,
        `${name}: the file is appended in place`
      );
      if (readsNothing) {
        assert.strictEqual(
          fileReadCounters().documentsRead - readBefore,
          0,
          `${name}: a warm insert reads no stored document`
        );
      }
      return writes.bytes() / inserts;
    }

    for (const entry of entryPoints) {
      it(`${entry.name}: bytes per insert at 5000 documents equal those at 100`, async () => {
        const small = await warmBytesPerInsert(entry.run, 100, entry.readsNothing, entry.name);
        // a fresh folder for the large collection
        await client.close();
        await rm(dataDir, { recursive: true, force: true });
        dataDir = await mkdtemp(join(tmpdir(), 'mango-append-'));
        client = new MangoClient(dataDir);
        await client.connect();
        file = join(dataDir, 'app', 'items.json');
        const large = await warmBytesPerInsert(entry.run, 5000, entry.readsNothing, entry.name);
        assert.ok(small > 0, 'something was written');
        assert.ok(
          large <= small * 1.1,
          `${entry.name}: ${large} bytes per insert at N=5000 against ${small} at N=100`
        );
      });
    }
  });

  describe('what an append leaves in the file', () => {
    it('adds one frame after the base, rewrites nothing, and reads back in order', async () => {
      await items.insertOne({ _id: 1 });
      const before = await readFile(file, 'utf8');
      await items.insertMany([{ _id: 2 }, { _id: 3 }]);
      await items.insertOne({ _id: 4 });
      const after = await readFile(file, 'utf8');
      assert.ok(after.startsWith(before), 'the existing bytes are untouched');
      const added = (await readStoredLines(file)).slice(before.split('\n').length - 1);
      assert.deepStrictEqual(added, [
        `["begin",${'{"_id":2}\n{"_id":3}\n'.length}]`,
        '{"_id":2}',
        '{"_id":3}',
        '["commit",2]',
        '["begin",10]',
        '{"_id":4}',
        '["commit",1]',
      ]);
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        [1, 2, 3, 4]
      );
    });

    it('a duplicate key appends nothing and leaves the key state usable', async () => {
      await items.insertOne({ _id: 1 });
      await items.insertOne({ _id: 2 });
      const before = await readFile(file, 'utf8');
      await assert.rejects(() => items.insertOne({ _id: 2 }), { code: 11000 });
      await assert.rejects(() => items.insertMany([{ _id: 5 }, { _id: 1 }]), { code: 11000 });
      // the ordered insert wrote the document before the failure, as it always did
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        [1, 2, 5]
      );
      assert.ok((await readFile(file, 'utf8')).startsWith(before));
      await assert.rejects(() => items.insertOne({ _id: 5 }), { code: 11000 });
    });

    it('a legacy array file converts on its first insert, in order, and the next one appends', async () => {
      await rm(file, { force: true });
      await items.insertOne({ _id: 'seed' });
      await rm(file);
      await writeFile(file, JSON.stringify([{ _id: 'a' }, { _id: 'b' }], null, 2));
      forgetEverything();
      await items.insertOne({ _id: 'c' });
      const first = await readStoredLines(file);
      assert.strictEqual(first[0], '{"mangodb":"ndjson","v":1}');
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        ['a', 'b', 'c']
      );
      const ino = (await stat(file)).ino;
      await items.insertOne({ _id: 'd' });
      assert.strictEqual((await stat(file)).ino, ino);
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        ['a', 'b', 'c', 'd']
      );
    });
  });

  describe('B10: order', () => {
    it('insertion order survives appends, updates, deletes and upserts', async () => {
      await items.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }]);
      await items.insertOne({ _id: 4 });
      await items.updateOne({ _id: 2 }, { $set: { v: 1 } });
      await items.updateOne({ _id: 9 }, { $set: { v: 1 } }, { upsert: true });
      await items.deleteOne({ _id: 1 });
      await items.insertOne({ _id: 5 });
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        [2, 3, 4, 9, 5]
      );
      assert.deepStrictEqual(
        (await readStoredFile(file)).map((d) => d._id),
        [2, 3, 4, 9, 5]
      );
    });

    it('a delete then an insert of the same _id is accepted (key state does not keep it)', async () => {
      await items.insertMany([{ _id: 1 }, { _id: 2 }]);
      await items.deleteOne({ _id: 1 });
      await items.insertOne({ _id: 1 });
      await assert.rejects(() => items.insertOne({ _id: 1 }), { code: 11000 });
    });
  });

  describe('B5: a crash at each boundary of an append', () => {
    const batch = [
      { _id: 'b1', v: 'one' },
      { _id: 'b2', v: 'two' },
      { _id: 'b3', v: 'three' },
    ];
    const lineOf = (d: unknown) => JSON.stringify(d);
    const payload = batch.map((d) => lineOf(d) + '\n');

    /** Each point: how to stop the append there, and whether the batch is then committed. */
    const points: Array<{
      name: string;
      inject: (step: AppendStep, bytes: number) => number | void;
      committed: boolean;
    }> = [
      {
        name: 'half way through the begin line',
        inject: (s, b) => (s === 'begin' ? Math.floor(b / 2) : undefined),
        committed: false,
      },
      {
        name: 'after the begin line',
        inject: (s) => (s === 'payload' ? 0 : undefined),
        committed: false,
      },
      {
        name: 'mid-document (inside the second line)',
        inject: (s) => (s === 'payload' ? payload[0].length + 5 : undefined),
        committed: false,
      },
      {
        name: 'after 1 of 3 complete document lines',
        inject: (s) => (s === 'payload' ? payload[0].length : undefined),
        committed: false,
      },
      {
        name: 'after 2 of 3 complete document lines',
        inject: (s) => (s === 'payload' ? payload[0].length + payload[1].length : undefined),
        committed: false,
      },
      {
        name: 'after the payload, before it is synced',
        inject: (s) => {
          if (s === 'sync-payload') throw new Error('crash');
        },
        committed: false,
      },
      {
        name: 'after the payload is synced, before the commit line',
        inject: (s) => {
          if (s === 'commit') return 0;
        },
        committed: false,
      },
      {
        name: 'half way through the commit line',
        inject: (s, b) => (s === 'commit' ? Math.floor(b / 2) : undefined),
        committed: false,
      },
      {
        name: 'after the commit line, before it is acknowledged',
        inject: (s) => {
          if (s === 'sync-commit') throw new Error('crash');
        },
        committed: true,
      },
    ];

    for (const point of points) {
      it(`${point.name}: reopens to ${point.committed ? 'the whole batch' : 'none of it'}`, async () => {
        await items.insertOne({ _id: 'base' });
        const committedBytes = await readFile(file);
        let truncates = 0;
        // A crash cannot clean up after itself: every step after the injected one, including the
        // writer's own truncate, fails, so the torn bytes stay where they fell.
        let crashed = false;
        setAppendFaultHook((step, bytes) => {
          if (step === 'truncate') truncates++;
          if (crashed) throw new Error(`process is dead (${step})`);
          let result: number | void;
          try {
            result = point.inject(step, bytes);
          } catch (error) {
            crashed = true;
            throw error;
          }
          if (typeof result === 'number') crashed = true;
          return result;
        });
        await assert.rejects(() => items.insertMany(batch));
        assert.strictEqual(truncates, 1, 'the writer tried to take the bytes back and could not');
        setAppendFaultHook(undefined);

        // what a new process finds
        const onDisk = await readFile(file);
        assert.ok(
          onDisk.length > committedBytes.length,
          'bytes were left behind, as after a crash'
        );
        forgetEverything();
        await client.close();
        client = new MangoClient(dataDir);
        await client.connect();
        items = client.db('app').collection('items');
        const ids = (await items.find({}).toArray()).map((d) => d._id);
        assert.deepStrictEqual(ids, point.committed ? ['base', 'b1', 'b2', 'b3'] : ['base']);
        assert.strictEqual(await items.countDocuments({}), ids.length);

        // the torn tail is cut under the lock before the next write, and nothing else is
        const scans = fileReadCounters().recoveryScans;
        await items.insertOne({ _id: 'after' });
        assert.strictEqual(
          fileReadCounters().recoveryScans,
          scans + 1,
          'recovery ran before the write'
        );
        const expected = point.committed ? ['base', 'b1', 'b2', 'b3', 'after'] : ['base', 'after'];
        assert.deepStrictEqual(
          (await readStoredFile(file)).map((d) => d._id),
          expected
        );
        assert.deepStrictEqual(
          (await items.find({}).toArray()).map((d) => d._id),
          expected,
          'the reader accepts the file'
        );
        const text = await readFile(file, 'utf8');
        assert.ok(
          text.startsWith(committedBytes.toString('utf8')),
          'the committed bytes are exactly as they were'
        );
        for (const line of text.split('\n').filter((l) => l !== '')) JSON.parse(line); // every line is whole
        if (!point.committed) {
          assert.ok(!text.includes('b1'), 'no byte of the torn batch is left');
        }
        // and a retry of the unacknowledged batch is accepted when it was not committed, refused when it was
        const retry = items.insertMany(batch);
        if (point.committed) await assert.rejects(() => retry, { code: 11000 });
        else await retry;
      });
    }

    describe('a torn tail is cut before an upsert or a $merge insert appends', () => {
      const upserts: Array<{ name: string; run: () => Promise<unknown> }> = [
        {
          name: 'updateOne upsert',
          run: () =>
            items.updateOne({ _id: 'after' } as never, { $set: { v: 1 } }, { upsert: true }),
        },
        {
          name: '$merge insert',
          run: async () => {
            const source = client.db('app').collection('source');
            await source.insertOne({ _id: 'after', v: 1 });
            return source
              .aggregate([
                { $merge: { into: 'items', on: '_id', whenNotMatched: 'insert' } } as never,
              ])
              .toArray();
          },
        },
      ];

      for (const upsert of upserts) {
        it(upsert.name, async () => {
          await items.insertOne({ _id: 'base' });
          const committedBytes = await readFile(file);
          // A dead process: the append tears in the commit line and its own truncate fails too.
          setAppendFaultHook((step, bytes) => {
            if (step === 'truncate') throw new Error('process is dead (truncate)');
            return step === 'commit' ? Math.floor(bytes / 2) : undefined;
          });
          await assert.rejects(() => items.insertMany(batch));
          setAppendFaultHook(undefined);
          assert.ok((await readFile(file)).length > committedBytes.length, 'a torn tail is left');

          // a new process, with the collection otherwise warm
          forgetEverything();
          const scans = fileReadCounters().recoveryScans;
          await upsert.run();
          assert.strictEqual(
            fileReadCounters().recoveryScans,
            scans + 1,
            'recovery ran before the upsert appended'
          );
          const text = await readFile(file, 'utf8');
          assert.ok(
            text.startsWith(committedBytes.toString('utf8')),
            'the committed bytes are exactly as they were'
          );
          assert.ok(!text.includes('b1'), 'no byte of the torn batch is left');
          for (const line of text.split('\n').filter((l) => l !== '')) JSON.parse(line);
          assert.deepStrictEqual(
            (await readStoredFile(file)).map((d) => d._id),
            ['base', 'after']
          );
          assert.deepStrictEqual(
            (await items.find({}).toArray()).map((d) => d._id),
            ['base', 'after'],
            'the reader accepts the file'
          );
        });
      }
    });

    it('a failed append is taken back: the file is byte for byte as it was, and no recovery is needed', async () => {
      await items.insertOne({ _id: 'base' });
      await items.insertOne({ _id: 'warm' });
      const before = await readFile(file);
      const scans = fileReadCounters().recoveryScans;
      setAppendFaultHook((step) => {
        if (step === 'sync-payload') throw new Error('disk full');
      });
      await assert.rejects(() => items.insertMany(batch), /disk full/);
      setAppendFaultHook(undefined);
      assert.deepStrictEqual(await readFile(file), before);
      assert.strictEqual(keyStateCount(), 0, 'the state that staged the batch was dropped');
      assert.ok(await isKnownClean(fileLockKey(file), file), 'the rollback left a clean file');
      // the ids of the failed batch are free: no key state kept them
      await items.insertMany(batch);
      assert.strictEqual(fileReadCounters().recoveryScans, scans);
      assert.strictEqual(await items.countDocuments({}), 5);
    });

    it('an append that cannot be taken back is uncertain: key state is dropped and the next write recovers first', async () => {
      await items.insertOne({ _id: 'base' });
      await items.insertOne({ _id: 'warm' });
      assert.strictEqual(keyStateCount(), 1);
      setAppendFaultHook((step, bytes) => {
        if (step === 'payload') return Math.floor(bytes / 2); // tear the payload
        if (step === 'truncate') throw new Error('cannot truncate');
      });
      await assert.rejects(() => items.insertMany(batch), /injected torn write/);
      setAppendFaultHook(undefined);
      assert.strictEqual(keyStateCount(), 0, 'key state dropped');
      assert.ok(
        !(await isKnownClean(fileLockKey(file), file)),
        'the file is marked as needing recovery'
      );
      const scans = fileReadCounters().recoveryScans;
      await items.insertOne({ _id: 'next' });
      assert.strictEqual(fileReadCounters().recoveryScans, scans + 1);
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        ['base', 'warm', 'next']
      );
      assert.ok(!(await readFile(file, 'utf8')).includes('b1'));
    });

    it('corruption inside committed data is reported with its file and line, never skipped or cut', async () => {
      await items.insertMany([{ _id: 1 }, { _id: 2 }]);
      await items.insertOne({ _id: 3 });
      const lines = await readStoredLines(file);
      const bad = lines.indexOf('{"_id":2}');
      assert.ok(bad > 0);
      lines[bad] = '{"_id":2,"broken';
      await writeFile(file, lines.join('\n') + '\n');
      const corrupted = await readFile(file);
      forgetEverything();
      await assert.rejects(
        () => items.insertOne({ _id: 4 }),
        (error: Error) =>
          error.name === 'MongoRuntimeError' &&
          error.message.includes(file) &&
          error.message.includes(`line ${bad + 1}`)
      );
      assert.deepStrictEqual(await readFile(file), corrupted, 'nothing was written or truncated');
    });

    it('a frame whose commit line disagrees with its payload is corruption, not a torn tail', async () => {
      await items.insertOne({ _id: 1 });
      await items.insertMany([{ _id: 2 }, { _id: 3 }]);
      const text = await readFile(file, 'utf8');
      await writeFile(file, text.replace('["commit",2]', '["commit",5]'));
      forgetEverything();
      await assert.rejects(() => items.insertOne({ _id: 4 }), { name: 'MongoRuntimeError' });
      assert.ok((await readFile(file, 'utf8')).includes('["commit",5]'), 'left as found');
    });
  });

  describe('B6: a cursor opened before an append does not see it', () => {
    it('a reader opened while a frame is on disk, committed but not yet acknowledged, does not see it', async () => {
      await items.insertMany([{ _id: 1 }, { _id: 2 }]);
      await items.insertOne({ _id: 3 }); // warm
      const seenDuringAppend: unknown[] = [];
      setAppendFaultHook(async (step) => {
        if (step === 'sync-commit') {
          // the commit line is in the file; the append has not been acknowledged and may still be taken back
          for await (const doc of streamStoredEntries(file, JSON.parse)) {
            seenDuringAppend.push((doc as { _id: unknown })._id);
          }
          throw new Error('fsync failed');
        }
      });
      await assert.rejects(() => items.insertOne({ _id: 4 }), /fsync failed/);
      setAppendFaultHook(undefined);
      assert.deepStrictEqual(seenDuringAppend, [1, 2, 3]);
      assert.deepStrictEqual(
        (await items.find({}).toArray()).map((d) => d._id),
        [1, 2, 3]
      );
    });

    it('an indexed search made in that gap does not hide the document once the append is acknowledged (MAN-104)', async () => {
      await items.createIndex({ k: 1 });
      await items.insertOne({ _id: 1, k: 'a' });
      await items.insertOne({ _id: 2, k: 'a' });

      let reached!: () => void;
      let release!: () => void;
      const atSync = new Promise<void>((resolve) => (reached = resolve));
      const gate = new Promise<void>((resolve) => (release = resolve));
      setAppendFaultHook(async (step) => {
        if (step === 'sync-commit') {
          reached();
          await gate;
        }
      });
      const saving = items.insertOne({ _id: 3, k: 'a' });
      await atSync;
      // The file already has its final size and time; the reader stops at the old end.
      assert.strictEqual((await items.find({ k: 'a' }).toArray()).length, 2);
      release();
      await saving;
      setAppendFaultHook(undefined);

      assert.deepStrictEqual(
        (await items.find({ k: 'a' }).toArray()).map((d) => d._id),
        [1, 2, 3]
      );
    });

    it('an indexed search whose first stamp is slow does not hide a document appended meanwhile (MAN-104)', async () => {
      await items.createIndex({ k: 1 });
      await items.insertOne({ _id: 1, k: 'a' });
      await items.insertOne({ _id: 2, k: 'a' });

      // Park the search's stat of the data file: first before it runs (stage 1), then, once
      // the documents are read, before the closing stamp (stage 2).
      const realStat = fsp.stat;
      const fspRecord = fsp as unknown as Record<string, unknown>;
      let parkNext: { parked: () => void; resume: Promise<void> } | null = null;
      fspRecord.stat = async (...args: Parameters<typeof realStat>) => {
        const park = String(args[0]) === file ? parkNext : null;
        if (park) {
          parkNext = null;
          park.parked();
          await park.resume;
        }
        return realStat(...args);
      };
      syncBuiltinESMExports();
      const parkStat = () => {
        let parked!: () => void;
        let resume!: () => void;
        const atStat = new Promise<void>((r) => (parked = r));
        const resumed = new Promise<void>((r) => (resume = r));
        parkNext = { parked, resume: resumed };
        return { atStat, resume };
      };

      let reached!: () => void;
      let release!: () => void;
      const atSync = new Promise<void>((r) => (reached = r));
      const gate = new Promise<void>((r) => (release = r));
      try {
        const first = parkStat();
        const searching = items.find({ k: 'a' }).toArray();
        await first.atStat; // the search has not yet looked at the file

        setAppendFaultHook(async (step) => {
          if (step === 'sync-commit') {
            reached();
            await gate;
          }
        });
        const saving = items.insertOne({ _id: 3, k: 'a' });
        await atSync; // the commit line is written, the append is not acknowledged
        const second = parkStat();
        first.resume(); // the first stamp now already names the final file
        await second.atStat; // the search has read its documents, which stop at the old end
        release();
        await saving; // the append is acknowledged before the closing stamp
        setAppendFaultHook(undefined);
        second.resume();
        assert.strictEqual((await searching).length, 2);
      } finally {
        setAppendFaultHook(undefined);
        fspRecord.stat = realStat;
        syncBuiltinESMExports();
      }

      assert.deepStrictEqual(
        (await items.find({ k: 'a' }).toArray()).map((d) => d._id),
        [1, 2, 3]
      );
    });
  });
});
