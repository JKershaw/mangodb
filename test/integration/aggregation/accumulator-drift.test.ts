/**
 * Anti-drift: `$group` and a whole-collection `$setWindowFields` are one engine (MAN-77,
 * finding-259570fe). MangoDB only.
 *
 * For each of the eight accumulators that window and group share (`$sum`, `$avg`, `$min`,
 * `$max`, `$push`, `$addToSet`, `$stdDevPop`, `$stdDevSamp`), a `$group` over a set must equal the
 * result a whole-collection window gives on every row of the same set. This is the test that
 * fails the day someone re-implements one of them in the window code: `$min`/`$max` once
 * compared only values of the same `typeof`, so over 1, 'x', true the window said 1 and the
 * group said true. `$count`, `$first` and `$last` stay hand-written in the window code (no
 * comparison logic to drift); they are rows here so any difference shows.
 *
 * The same equality holds on mongod (it was run there once while writing this), so a failure
 * is MangoDB's. It is MangoDB-only because the server cannot drift from itself, and the
 * dual-target rows for each operator are in `accumulator-engine.test.ts`.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
} from '../../test-harness.ts';

type Doc = Record<string, unknown>;

const ENGINE_OPS = [
  '$sum',
  '$avg',
  '$min',
  '$max',
  '$push',
  '$addToSet',
  '$stdDevPop',
  '$stdDevSamp',
] as const;

const SETS: Record<string, { docs: Doc[]; field: string }> = {
  ticket: { docs: [{ m: 1 }, { m: 'x' }, { m: true }], field: '$m' },
  mixedTypes: {
    docs: [{ m: 1 }, { m: 'x' }, { m: true }, { m: null }, {}, { m: [1, 2] }],
    field: '$m',
  },
  numbers: {
    docs: [{ m: 2 }, { m: 4 }, { m: 4 }, { m: 4 }, { m: 5 }, { m: 5 }, { m: 7 }, { m: 9 }],
    field: '$m',
  },
  numbersWithNoise: {
    docs: [{ m: 2 }, { m: 'x' }, { m: null }, {}, { m: 5 }, { m: 9.5 }, { m: -3 }],
    field: '$m',
  },
  strings: { docs: [{ m: 'b' }, { m: 'a' }, { m: 'c' }, { m: 'B' }], field: '$m' },
  dates: {
    docs: [
      { m: new Date('2024-03-01T00:00:00Z') },
      { m: new Date('2024-01-01T00:00:00Z') },
      { m: new Date('2024-02-01T00:00:00Z') },
    ],
    field: '$m',
  },
  objectsAndArrays: {
    docs: [{ m: { k: 2 } }, { m: { k: 1 } }, { m: [3] }, { m: [1, 2] }, { m: [] }, { m: {} }],
    field: '$m',
  },
  oneDocument: { docs: [{ m: 7 }], field: '$m' },
  oneDocumentNoField: { docs: [{ other: 1 }], field: '$m' },
  nothingNumeric: { docs: [{ m: 'a' }, { m: null }, { m: true }], field: '$m' },
  everyDocumentMissing: { docs: [{ a: 1 }, { a: 2 }], field: '$m' },
  pathThroughArrays: {
    docs: [{ a: [{ b: 1 }, { b: 5 }] }, { a: [{ b: 3 }] }, { a: { b: 2 } }, { a: [] }],
    field: '$a.b',
  },
  expression: {
    docs: [
      { m: 1, k: 10 },
      { m: 2, k: 20 },
      { m: 3, k: 'x' },
    ],
    field: { $add: ['$m', 1] } as unknown as string,
  },
  rootVariable: { docs: [{ m: 1 }, { m: 'x' }, { m: true }, { m: 8 }], field: '$$ROOT.m' },
};

/** Round floats and sort `$addToSet`, so two correct orders and last-bit noise compare equal. */
function canon(op: string, value: unknown): unknown {
  const round = (v: unknown): unknown => {
    if (typeof v === 'number') return Number(v.toFixed(9));
    if (Array.isArray(v)) return v.map(round);
    return v;
  };
  const rounded = round(value);
  if (op === '$addToSet' && Array.isArray(rounded)) {
    return [...rounded].sort((a, b) => (JSON.stringify(a) < JSON.stringify(b) ? -1 : 1));
  }
  return rounded;
}

describe(
  `$group and a whole-collection window are one engine (${getTestModeName()})`,
  {
    skip: isMongoDBMode(),
  },
  () => {
    let client: TestClient;
    let cleanup: () => Promise<void>;
    let dbName: string;

    before(async () => {
      const result = await createTestClient();
      client = result.client;
      cleanup = result.cleanup;
      dbName = result.dbName;
      await client.connect();
      for (const [name, set] of Object.entries(SETS)) {
        await client
          .db(dbName)
          .collection(name)
          .insertMany(set.docs.map((doc, i) => ({ _id: i + 1, ...doc })));
      }
    });

    after(async () => {
      await cleanup();
    });

    async function grouped(set: string, op: string, arg: unknown): Promise<unknown> {
      const rows = (await client
        .db(dbName)
        .collection(set)
        .aggregate([{ $sort: { _id: 1 } }, { $group: { _id: null, r: { [op]: arg } } }])
        .toArray()) as Doc[];
      assert.strictEqual(rows.length, 1);
      return rows[0].r;
    }

    /** The window result on every row; with no window the frame is the whole collection. */
    async function windowed(set: string, op: string, arg: unknown): Promise<unknown[]> {
      const rows = (await client
        .db(dbName)
        .collection(set)
        .aggregate([
          { $setWindowFields: { sortBy: { _id: 1 }, output: { r: { [op]: arg } } } },
          { $sort: { _id: 1 } },
        ])
        .toArray()) as Doc[];
      return rows.map((row) => row.r);
    }

    for (const op of ENGINE_OPS) {
      describe(op, () => {
        for (const [name, set] of Object.entries(SETS)) {
          it(`${name}: $group equals the whole-collection window on every row`, async () => {
            const fromGroup = canon(op, await grouped(name, op, set.field));
            const fromWindow = await windowed(name, op, set.field);
            assert.strictEqual(fromWindow.length, set.docs.length);
            for (const [i, value] of fromWindow.entries()) {
              assert.deepStrictEqual(canon(op, value), fromGroup, `row ${i + 1}`);
            }
          });
        }
      });
    }

    describe('$count, $first and $last (hand-written in the window code)', () => {
      for (const [name, set] of Object.entries(SETS)) {
        it(`${name}: $count`, async () => {
          const fromGroup = await grouped(name, '$count', {});
          const fromWindow = await windowed(name, '$count', {});
          for (const value of fromWindow) assert.deepStrictEqual(value, fromGroup);
        });

        for (const op of ['$first', '$last']) {
          it(`${name}: ${op}`, async () => {
            const fromGroup = await grouped(name, op, set.field);
            const fromWindow = await windowed(name, op, set.field);
            for (const value of fromWindow) assert.deepStrictEqual(value, fromGroup);
          });
        }
      }
    });
  }
);
