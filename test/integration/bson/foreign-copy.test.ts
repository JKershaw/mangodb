/**
 * A differential sweep over every entry point that takes a value (MAN-68, finding-3662e016,
 * finding-b9587d01). Dual-target.
 *
 * Each scenario runs twice, once with values made by MangoDB's own copy of `bson` and once
 * with values from the second copy (the one the `mongodb` driver loads), against fresh
 * collections with the same data. The two outcomes, results or the server error, must be
 * equal. A place that tests `instanceof ObjectId` (or a sibling class) instead of the tag
 * gives different outcomes here, so a new entry point added later and missed by the shared
 * predicate fails this test without anyone having to remember it.
 *
 * It does not say the outcome is what mongod does (the dual-target tests beside it do);
 * on mongod it checks the driver treats the two copies alike.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import {
  createTestClient,
  createGridFSBucket,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { describeValue, outcome, foreignBson, ownBson } from './bson-helpers.ts';

type Bson = typeof ownBson;

/** One value of each kind, made by `b`. `n` varies the value so two differ. */
const KINDS: Record<string, (b: Bson, n: number) => unknown> = {
  ObjectId: (b, n) => new b.ObjectId(`507f1f77bcf86cd7994390${10 + n}`),
  Binary: (b, n) => new b.Binary(Buffer.from([n, n + 1]), 0),
  Decimal128: (b, n) => b.Decimal128.fromString(`${n}.50`),
  Long: (b, n) => b.Long.fromString(`${9007199254740990 + n}`),
  Timestamp: (b, n) => new b.Timestamp({ t: 100 + n, i: 1 }),
  MinKey: (b) => new b.MinKey(),
  MaxKey: (b) => new b.MaxKey(),
  Int32: (b, n) => new b.Int32(n),
  Double: (b, n) => new b.Double(n + 0.5),
  BSONRegExp: (b, n) => new b.BSONRegExp(`a${n}`, 'i'),
};

interface Ctx {
  c: TestCollection;
  otherName: string;
  x: (n: number) => unknown;
}

const FILTER_OPS: [string, (x: unknown) => Record<string, unknown>][] = [
  ['implicit equality', (x) => ({ v: x })],
  ['$eq', (x) => ({ v: { $eq: x } })],
  ['$ne', (x) => ({ v: { $ne: x } })],
  ['$in', (x) => ({ v: { $in: [x] } })],
  ['$nin', (x) => ({ v: { $nin: [x] } })],
  ['$gt', (x) => ({ v: { $gt: x } })],
  ['$gte', (x) => ({ v: { $gte: x } })],
  ['$lt', (x) => ({ v: { $lt: x } })],
  ['$lte', (x) => ({ v: { $lte: x } })],
  ['$all', (x) => ({ arr: { $all: [x] } })],
  ['array element equality', (x) => ({ arr: x })],
  ['$elemMatch', (x) => ({ arr: { $elemMatch: { $eq: x } } })],
  ['$not', (x) => ({ v: { $not: { $eq: x } } })],
  ['$and/$or', (x) => ({ $or: [{ v: x }, { $and: [{ k: 99 }, { v: x }] }] })],
  ['embedded field', (x) => ({ 'sub.v': x })],
  ['$expr $eq', (x) => ({ $expr: { $eq: ['$v', x] } })],
  [
    '$type',
    () => ({
      v: {
        $type: [
          'objectId',
          'decimal',
          'long',
          'timestamp',
          'minKey',
          'maxKey',
          'binData',
          'regex',
          'int',
          'double',
        ],
      },
    }),
  ],
];

const SCENARIOS: [string, (ctx: Ctx) => Promise<unknown>][] = [
  ...FILTER_OPS.map(
    ([name, filter]) =>
      [
        `find with ${name}`,
        (ctx: Ctx) => ctx.c.find(filter(ctx.x(1)) as never, { sort: { _id: 1 } }).toArray(),
      ] as [string, (ctx: Ctx) => Promise<unknown>]
  ),
  ['findOne by _id', ({ c, x }) => c.findOne({ _id: x(1) } as never)],
  ['_id $in', ({ c, x }) => c.find({ _id: { $in: [x(1), x(2)] } } as never).toArray()],
  ['_id $ne', ({ c, x }) => c.find({ _id: { $ne: x(1) } } as never).toArray()],
  ['countDocuments', ({ c, x }) => c.countDocuments({ v: x(1) } as never)],
  ['distinct', async ({ c }) => (await c.distinct('v')).length],
  [
    'deleteOne by _id',
    async ({ c, x }) => [
      (await c.deleteOne({ _id: x(1) } as never)).deletedCount,
      await c.countDocuments({}),
    ],
  ],
  [
    'replaceOne by _id',
    async ({ c, x }) => [
      (await c.replaceOne({ _id: x(1) } as never, { _id: x(1), v: 'replaced' } as never))
        .modifiedCount,
      await c.findOne({ _id: x(1) } as never),
    ],
  ],
  [
    'updateOne $set',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, { $set: { v: x(7), 'sub.v': x(7) } });
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne $min',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, { $min: { v: x(0) } });
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne $max',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, { $max: { v: x(9) } });
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne $addToSet',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, { $addToSet: { arr: x(1) } });
      await c.updateOne({ k: 1 }, { $addToSet: { arr: x(2) } });
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne $push',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, { $push: { arr: x(3) } });
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne $pull',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, { $pull: { arr: x(1) } });
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne $pullAll',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, { $pullAll: { arr: [x(1)] } });
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne upsert with a typed filter',
    async ({ c, x }) => {
      await c.updateOne({ _id: x(5) } as never, { $set: { fresh: true } }, { upsert: true });
      return c.findOne({ _id: x(5) } as never);
    },
  ],
  [
    'updateOne pipeline $set with a typed literal',
    async ({ c, x }) => {
      await c.updateOne({ k: 1 }, [{ $set: { v: x(7), 'sub.v': x(7) } }]);
      return c.find({}).toArray();
    },
  ],
  [
    'updateMany pipeline compares a field with a typed literal',
    async ({ c, x }) => {
      await c.updateMany({}, [{ $set: { same: { $cond: [{ $eq: ['$v', x(1)] }, 'y', 'n'] } } }]);
      return c.find({}).toArray();
    },
  ],
  [
    'updateOne pipeline upsert with a typed filter',
    async ({ c, x }) => {
      await c.updateOne({ _id: x(5) } as never, [{ $set: { fresh: true } }], { upsert: true });
      return c.findOne({ _id: x(5) } as never);
    },
  ],
  [
    'findOneAndUpdate pipeline returns the typed value',
    ({ c, x }) =>
      c.findOneAndUpdate({ v: x(1) } as never, [{ $set: { z: 1 } }], { returnDocument: 'after' }),
  ],
  [
    'bulk updateMany pipeline with a typed literal',
    async ({ c, x }) => {
      await c.bulkWrite([{ updateMany: { filter: {}, update: [{ $set: { w: x(3) } }] } }]);
      return c.find({}).toArray();
    },
  ],
  [
    'findOneAndUpdate returns the typed value',
    ({ c, x }) =>
      c.findOneAndUpdate({ v: x(1) } as never, { $set: { z: 1 } }, { returnDocument: 'after' }),
  ],
  ['aggregate $match', ({ c, x }) => c.aggregate([{ $match: { v: x(1) } }]).toArray()],
  [
    'aggregate $match $in',
    ({ c, x }) => c.aggregate([{ $match: { v: { $in: [x(1), x(2)] } } }]).toArray(),
  ],
  [
    'aggregate $group by the value',
    ({ c }) =>
      c
        .aggregate([{ $group: { _id: '$v', n: { $sum: 1 } } }, { $sort: { n: -1, _id: 1 } }])
        .toArray(),
  ],
  [
    'aggregate $group by a literal typed key',
    ({ c, x }) => c.aggregate([{ $group: { _id: x(1), n: { $sum: 1 } } }]).toArray(),
  ],
  [
    'aggregate $sort',
    ({ c }) => c.aggregate([{ $sort: { v: 1, _id: 1 } }, { $project: { _id: 1 } }]).toArray(),
  ],
  [
    'aggregate $addToSet',
    ({ c }) =>
      c
        .aggregate([
          { $group: { _id: null, all: { $addToSet: '$v' } } },
          { $project: { n: { $size: '$all' } } },
        ])
        .toArray(),
  ],
  [
    'aggregate $push',
    ({ c }) => c.aggregate([{ $group: { _id: null, all: { $push: '$v' } } }]).toArray(),
  ],
  [
    'aggregate $setUnion',
    ({ c, x }) =>
      c
        .aggregate([
          { $project: { _id: 1, u: { $size: { $setUnion: ['$arr', [x(1), x(2)]] } } } },
          { $sort: { _id: 1 } },
        ])
        .toArray(),
  ],
  [
    'aggregate $setIntersection',
    ({ c, x }) =>
      c
        .aggregate([
          { $project: { _id: 1, u: { $setIntersection: ['$arr', [x(1)]] } } },
          { $sort: { _id: 1 } },
        ])
        .toArray(),
  ],
  [
    'aggregate $in',
    ({ c, x }) =>
      c
        .aggregate([{ $project: { _id: 1, u: { $in: [x(1), '$arr'] } } }, { $sort: { _id: 1 } }])
        .toArray(),
  ],
  [
    'aggregate $indexOfArray',
    ({ c, x }) =>
      c
        .aggregate([
          { $project: { _id: 1, u: { $indexOfArray: ['$arr', x(1)] } } },
          { $sort: { _id: 1 } },
        ])
        .toArray(),
  ],
  [
    'aggregate $eq and $cond',
    ({ c, x }) =>
      c
        .aggregate([
          { $project: { _id: 1, same: { $cond: [{ $eq: ['$v', x(1)] }, 'y', 'n'] } } },
          { $sort: { _id: 1 } },
        ])
        .toArray(),
  ],
  [
    'aggregate $toString',
    ({ c }) =>
      c
        .aggregate([{ $project: { _id: 0, s: { $toString: '$v' } } }, { $sort: { s: 1 } }])
        .toArray(),
  ],
  [
    'aggregate $toString of a literal',
    ({ c, x }) =>
      c.aggregate([{ $limit: 1 }, { $project: { _id: 0, s: { $toString: x(1) } } }]).toArray(),
  ],
  [
    'aggregate $type',
    ({ c }) =>
      c.aggregate([{ $project: { _id: 1, t: { $type: '$v' } } }, { $sort: { _id: 1 } }]).toArray(),
  ],
  [
    'aggregate $type of a literal',
    ({ c, x }) =>
      c.aggregate([{ $limit: 1 }, { $project: { _id: 0, t: { $type: x(1) } } }]).toArray(),
  ],
  [
    'aggregate $convert to objectId',
    ({ c, x }) =>
      c.aggregate([{ $limit: 1 }, { $project: { _id: 0, t: { $toObjectId: x(1) } } }]).toArray(),
  ],
  [
    'aggregate $toDate of a literal',
    ({ c, x }) =>
      c.aggregate([{ $limit: 1 }, { $project: { _id: 0, t: { $toDate: x(1) } } }]).toArray(),
  ],
  [
    'aggregate $year of a literal',
    ({ c, x }) =>
      c.aggregate([{ $limit: 1 }, { $project: { _id: 0, t: { $year: x(1) } } }]).toArray(),
  ],
  [
    'aggregate $lookup',
    ({ c, otherName }) =>
      c
        .aggregate([
          { $lookup: { from: otherName, localField: 'v', foreignField: 'v', as: 'm' } },
          { $project: { _id: 1, m: { $size: '$m' } } },
          { $sort: { _id: 1 } },
        ])
        .toArray(),
  ],
  [
    'aggregate $replaceRoot with a typed literal',
    ({ c, x }) => c.aggregate([{ $limit: 1 }, { $replaceWith: { v: x(1), n: [x(2)] } }]).toArray(),
  ],
  [
    'aggregate $addFields with a typed literal',
    ({ c, x }) => c.aggregate([{ $addFields: { lit: x(1) } }, { $sort: { _id: 1 } }]).toArray(),
  ],
  [
    'aggregate $project with a typed literal inside $literal',
    ({ c, x }) =>
      c.aggregate([{ $limit: 1 }, { $project: { _id: 0, l: { $literal: x(1) } } }]).toArray(),
  ],
  [
    'aggregate $unset and $project keep typed values',
    ({ c }) =>
      c
        .aggregate([{ $unset: 'k' }, { $project: { v: 1, arr: 1 } }, { $sort: { _id: 1 } }])
        .toArray(),
  ],
  [
    'aggregate $redact keeps typed values',
    ({ c }) => c.aggregate([{ $redact: '$$KEEP' }, { $sort: { _id: 1 } }]).toArray(),
  ],
  [
    'aggregate $count after $match',
    ({ c, x }) => c.aggregate([{ $match: { v: x(1) } }, { $count: 'n' }]).toArray(),
  ],
];

describe(`foreign bson copy against own copy (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let seq = 0;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  /** Fresh collections holding the same data, built from the values of `b`. */
  async function seed(
    b: Bson,
    kind: string,
    mode: 'field' | 'id',
    index: string | null
  ): Promise<Ctx> {
    const make = KINDS[kind];
    const x = (n: number) => make(b, n);
    const db = client.db(dbName);
    const otherName = `sweep_${seq++}_other`;
    const c = db.collection(`sweep_${seq++}`);
    const other = db.collection(otherName);
    const docs =
      mode === 'id'
        ? [
            { _id: x(1), k: 1, v: x(1), arr: [x(1), x(2)], sub: { v: x(1) } },
            { _id: x(2), k: 2, v: x(2), arr: [x(2)], sub: { v: x(2) } },
            { _id: x(3), k: 3, v: 'plain', arr: [], sub: { v: 'plain' } },
          ]
        : [
            { _id: 1, k: 1, v: x(1), arr: [x(1), x(2)], sub: { v: x(1) } },
            { _id: 2, k: 2, v: x(2), arr: [x(2)], sub: { v: x(2) } },
            { _id: 3, k: 3, v: 'plain', arr: [], sub: { v: 'plain' } },
            { _id: 4, k: 4, v: x(1), arr: [x(1)] },
            { _id: 5, k: 5 },
          ];
    await c.insertMany(docs as never);
    await other.insertMany([
      { _id: 1, v: x(1) },
      { _id: 2, v: x(3) },
    ] as never);
    if (index === 'asc') await c.createIndex({ v: 1 });
    if (index === 'hashed') await c.createIndex({ v: 'hashed' });
    if (index === 'unique') await c.createIndex({ v: 1, k: 1 }, { unique: true });
    return { c, otherName, x };
  }

  const variants: ['field' | 'id', string | null][] = [
    ['field', null],
    ['field', 'asc'],
    ['field', 'hashed'],
    ['field', 'unique'],
    ['id', null],
  ];

  for (const kind of Object.keys(KINDS)) {
    describe(kind, () => {
      for (const [mode, index] of variants) {
        for (const [name, run] of SCENARIOS) {
          if (
            mode === 'id' &&
            !/_id|findOne by|upsert|aggregate \$(match|sort|count)/.test(name) &&
            !name.startsWith('find with')
          )
            continue;
          it(`${name} (${mode === 'id' ? '_id holds the value' : index ? `${index} index` : 'no index'})`, async () => {
            const own = await outcome(() => seed(ownBson, kind, mode, index).then(run));
            const foreign = await outcome(() => seed(foreignBson, kind, mode, index).then(run));
            assert.strictEqual(foreign, own);
          });
        }
      }
    });
  }

  describe('GridFS id', () => {
    for (const [label, b] of [
      ['own', ownBson],
      ['foreign', foreignBson],
    ] as const) {
      it(`uploads, downloads, renames and deletes by an ObjectId from the ${label} copy`, async () => {
        const bucket = createGridFSBucket(client.db(dbName), { bucketName: `fs_${label}` });
        const id = new b.ObjectId('507f1f77bcf86cd799439021');
        await pipeline(
          Readable.from([Buffer.from('hello')]),
          bucket.openUploadStreamWithId(id, 'a.txt')
        );
        const parts: Buffer[] = [];
        for await (const part of bucket.openDownloadStream(id)) parts.push(part as Buffer);
        assert.strictEqual(Buffer.concat(parts).toString(), 'hello');
        await bucket.rename(id, 'b.txt');
        const files = await bucket.find({ _id: id }).toArray();
        assert.deepStrictEqual(
          files.map((f) => f.filename),
          ['b.txt']
        );
        await bucket.delete(id);
        assert.strictEqual((await bucket.find({ _id: id }).toArray()).length, 0);
      });
    }
  });

  it('describeValue treats the two copies alike (the sweep compares by it)', () => {
    for (const kind of Object.keys(KINDS)) {
      assert.strictEqual(
        describeValue(KINDS[kind](foreignBson, 1)),
        describeValue(KINDS[kind](ownBson, 1)),
        kind
      );
    }
  });
});
