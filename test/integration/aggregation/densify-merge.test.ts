/**
 * `$densify` returns the originals and the grid, merged (MAN-78, finding-beb950ce). Dual-target.
 *
 * Per partition the server's output is every original document exactly once, sorted by the
 * field, plus one generated document for each grid value that equals no original. The old code
 * walked the grid and looked originals up by value, so an off-grid original was never emitted,
 * duplicates collapsed, null/missing/non-number documents vanished, `full` used each
 * partition's own bounds, and originals outside explicit bounds were dropped.
 *
 * Every expected output below was read from mongod 8.2.4 (the CI pin) and asserts the WHOLE
 * output. Where a stage has partitions the server's partition order is unspecified, so the
 * output is grouped by partition (a stable sort on the partition fields) before comparing; the
 * order inside a partition is the stage's own and is compared as it comes.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

type Doc = Record<string, unknown>;
const D = (iso: string): Date => new Date(iso);
const t = (...values: unknown[]): Doc[] => values.map((v) => ({ t: v }));

interface Row {
  name: string;
  docs: Doc[];
  spec: Doc;
  expected: Doc[];
  /** The partition fields the output is grouped by before comparing. */
  groupBy?: string[];
}

const full = (step: number, extra: Doc = {}): Doc => ({
  field: 't',
  range: { step, bounds: 'full' },
  ...extra,
});

const ROWS: Row[] = [
  // --- the ticket: off-grid originals stay ------------------------------------------------
  {
    name: "'full' keeps off-grid originals",
    docs: t(0, 5, 9),
    spec: full(2),
    expected: t(0, 2, 4, 5, 6, 8, 9),
  },
  {
    name: 'explicit bounds keep originals and do not double an original on the grid',
    docs: t(0, 5, 9),
    spec: { field: 't', range: { step: 2, bounds: [1, 8] } },
    expected: t(0, 1, 3, 5, 7, 9),
  },
  {
    name: 'explicit bounds: the upper bound is exclusive even when an original is above it',
    docs: t(0, 5, 9),
    spec: { field: 't', range: { step: 2, bounds: [1, 9] } },
    expected: t(0, 1, 3, 5, 7, 9),
  },
  {
    name: 'explicit bounds wider than the data',
    docs: t(0, 5, 9),
    spec: { field: 't', range: { step: 2, bounds: [-3, 12] } },
    expected: t(-3, -1, 0, 1, 3, 5, 7, 9, 11),
  },
  {
    name: 'originals outside explicit bounds are kept',
    docs: t(0, 20),
    spec: { field: 't', range: { step: 5, bounds: [3, 13] } },
    expected: t(0, 3, 8, 20),
  },
  {
    name: 'explicit bounds with an empty upper range generate nothing',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: [3, 3] } },
    expected: t(1),
  },
  {
    name: 'an input in any order comes out sorted',
    docs: t(9, 0, 5),
    spec: full(2),
    expected: t(0, 2, 4, 5, 6, 8, 9),
  },
  {
    name: 'negative numbers',
    docs: t(-5, -1),
    spec: full(2),
    expected: t(-5, -3, -1),
  },
  {
    name: 'one value generates nothing',
    docs: t(4),
    spec: full(1),
    expected: t(4),
  },
  // --- duplicates, null, missing ----------------------------------------------------------
  {
    name: 'duplicates all stay',
    docs: t(0, 0, 3, 3),
    spec: full(1),
    expected: t(0, 0, 1, 2, 3, 3),
  },
  {
    name: 'null and missing pass through first, in input order',
    docs: [{ t: 3 }, { t: null }, { u: 1 }, { t: 0 }],
    spec: full(1),
    expected: [{ t: null }, { u: 1 }, { t: 0 }, { t: 1 }, { t: 2 }, { t: 3 }],
  },
  {
    name: 'only null and missing: nothing to densify',
    docs: [{ t: null }, { x: 1 }],
    spec: full(1),
    expected: [{ t: null }, { x: 1 }],
  },
  {
    name: 'explicit bounds with only null documents still generate the grid',
    docs: [{ t: null }, { x: 1 }],
    spec: { field: 't', range: { step: 1, bounds: [1, 4] } },
    expected: [{ t: null }, { x: 1 }, { t: 1 }, { t: 2 }, { t: 3 }],
  },
  {
    name: 'explicit bounds on an empty collection generate the grid',
    docs: [],
    spec: { field: 't', range: { step: 1, bounds: [1, 3] } },
    expected: t(1, 2),
  },
  {
    name: "'full' on an empty collection",
    docs: [],
    spec: full(1),
    expected: [],
  },
  // --- float steps ------------------------------------------------------------------------
  {
    name: 'a float step',
    docs: t(0, 1),
    spec: full(0.25),
    expected: t(0, 0.25, 0.5, 0.75, 1),
  },
  {
    name: 'a float step adds repeatedly, so the values drift as they do on the server',
    docs: t(0, 1),
    spec: full(0.1),
    expected: t(
      0,
      0.1,
      0.2,
      0.30000000000000004,
      0.4,
      0.5,
      0.6,
      0.7,
      0.7999999999999999,
      0.8999999999999999,
      0.9999999999999999,
      1
    ),
  },
  {
    name: 'a float original between grid values stays',
    docs: t(0, 1.5, 3),
    spec: full(1),
    expected: t(0, 1, 1.5, 2, 3),
  },
  // --- dates ------------------------------------------------------------------------------
  {
    name: "date 'full' with off-grid originals",
    docs: [
      { t: D('2024-01-01T00:00:00Z') },
      { t: D('2024-01-01T10:00:00Z') },
      { t: D('2024-01-02T02:00:00Z') },
      { t: D('2024-01-05T00:00:00Z') },
    ],
    spec: { field: 't', range: { step: 1, unit: 'day', bounds: 'full' } },
    expected: [
      { t: D('2024-01-01T00:00:00Z') },
      { t: D('2024-01-01T10:00:00Z') },
      { t: D('2024-01-02T00:00:00Z') },
      { t: D('2024-01-02T02:00:00Z') },
      { t: D('2024-01-03T00:00:00Z') },
      { t: D('2024-01-04T00:00:00Z') },
      { t: D('2024-01-05T00:00:00Z') },
    ],
  },
  {
    name: 'date explicit bounds: the grid starts at the lower bound, originals stay',
    docs: [
      { t: D('2024-01-01T00:00:00Z') },
      { t: D('2024-01-01T10:00:00Z') },
      { t: D('2024-01-02T02:00:00Z') },
      { t: D('2024-01-05T00:00:00Z') },
    ],
    spec: {
      field: 't',
      range: {
        step: 1,
        unit: 'day',
        bounds: [D('2024-01-01T12:00:00Z'), D('2024-01-04T12:00:00Z')],
      },
    },
    expected: [
      { t: D('2024-01-01T00:00:00Z') },
      { t: D('2024-01-01T10:00:00Z') },
      { t: D('2024-01-01T12:00:00Z') },
      { t: D('2024-01-02T02:00:00Z') },
      { t: D('2024-01-02T12:00:00Z') },
      { t: D('2024-01-03T12:00:00Z') },
      { t: D('2024-01-05T00:00:00Z') },
    ],
  },
  {
    name: 'duplicate dates stay',
    docs: [{ t: D('2024-01-01') }, { t: D('2024-01-01') }, { t: D('2024-01-03') }],
    spec: { field: 't', range: { step: 1, unit: 'day', bounds: 'full' } },
    expected: [
      { t: D('2024-01-01') },
      { t: D('2024-01-01') },
      { t: D('2024-01-02') },
      { t: D('2024-01-03') },
    ],
  },
  {
    name: 'month stepping clamps the day and drifts (Jan 31, Feb 29, Mar 29, ...)',
    docs: [{ t: D('2024-01-31T00:00:00Z') }, { t: D('2024-06-30T00:00:00Z') }],
    spec: { field: 't', range: { step: 1, unit: 'month', bounds: 'full' } },
    expected: [
      { t: D('2024-01-31T00:00:00Z') },
      { t: D('2024-02-29T00:00:00Z') },
      { t: D('2024-03-29T00:00:00Z') },
      { t: D('2024-04-29T00:00:00Z') },
      { t: D('2024-05-29T00:00:00Z') },
      { t: D('2024-06-29T00:00:00Z') },
      { t: D('2024-06-30T00:00:00Z') },
    ],
  },
  {
    name: 'month stepping with explicit date bounds',
    docs: [{ t: D('2024-01-31T00:00:00Z') }],
    spec: {
      field: 't',
      range: {
        step: 1,
        unit: 'month',
        bounds: [D('2024-01-31T00:00:00Z'), D('2024-06-01T00:00:00Z')],
      },
    },
    expected: [
      { t: D('2024-01-31T00:00:00Z') },
      { t: D('2024-02-29T00:00:00Z') },
      { t: D('2024-03-29T00:00:00Z') },
      { t: D('2024-04-29T00:00:00Z') },
      { t: D('2024-05-29T00:00:00Z') },
    ],
  },
  {
    name: 'year stepping from Feb 29 clamps to Feb 28',
    docs: [{ t: D('2024-02-29T00:00:00Z') }, { t: D('2028-03-01T00:00:00Z') }],
    spec: { field: 't', range: { step: 1, unit: 'year', bounds: 'full' } },
    expected: [
      { t: D('2024-02-29T00:00:00Z') },
      { t: D('2025-02-28T00:00:00Z') },
      { t: D('2026-02-28T00:00:00Z') },
      { t: D('2027-02-28T00:00:00Z') },
      { t: D('2028-02-28T00:00:00Z') },
      { t: D('2028-03-01T00:00:00Z') },
    ],
  },
  {
    name: 'quarter stepping',
    docs: [{ t: D('2024-01-01T00:00:00Z') }, { t: D('2024-12-01T00:00:00Z') }],
    spec: { field: 't', range: { step: 1, unit: 'quarter', bounds: 'full' } },
    expected: [
      { t: D('2024-01-01T00:00:00Z') },
      { t: D('2024-04-01T00:00:00Z') },
      { t: D('2024-07-01T00:00:00Z') },
      { t: D('2024-10-01T00:00:00Z') },
      { t: D('2024-12-01T00:00:00Z') },
    ],
  },
  {
    name: 'week stepping',
    docs: [{ t: D('2024-01-01T00:00:00Z') }, { t: D('2024-01-20T00:00:00Z') }],
    spec: { field: 't', range: { step: 1, unit: 'week', bounds: 'full' } },
    expected: [
      { t: D('2024-01-01T00:00:00Z') },
      { t: D('2024-01-08T00:00:00Z') },
      { t: D('2024-01-15T00:00:00Z') },
      { t: D('2024-01-20T00:00:00Z') },
    ],
  },
  {
    name: 'millisecond stepping',
    docs: [{ t: D('2024-01-01T00:00:00.000Z') }, { t: D('2024-01-01T00:00:00.003Z') }],
    spec: { field: 't', range: { step: 1, unit: 'millisecond', bounds: 'full' } },
    expected: [
      { t: D('2024-01-01T00:00:00.000Z') },
      { t: D('2024-01-01T00:00:00.001Z') },
      { t: D('2024-01-01T00:00:00.002Z') },
      { t: D('2024-01-01T00:00:00.003Z') },
    ],
  },
  {
    name: 'explicit date bounds on an empty collection',
    docs: [],
    spec: {
      field: 't',
      range: {
        step: 1,
        unit: 'day',
        bounds: [D('2024-01-01T00:00:00Z'), D('2024-01-03T00:00:00Z')],
      },
    },
    expected: [{ t: D('2024-01-01T00:00:00Z') }, { t: D('2024-01-02T00:00:00Z') }],
  },
  // --- nested field -----------------------------------------------------------------------
  {
    name: 'a dotted field',
    docs: [{ a: { t: 1, z: 5 } }, { a: { t: 3 } }],
    spec: { field: 'a.t', range: { step: 1, bounds: 'full' } },
    expected: [{ a: { t: 1, z: 5 } }, { a: { t: 2 } }, { a: { t: 3 } }],
  },
  // --- partitions -------------------------------------------------------------------------
  {
    name: "partitioned 'full': the grid is shared, bounds are over all partitions",
    docs: [
      { p: 'a', t: 1 },
      { p: 'a', t: 3 },
      { p: 'b', t: 6 },
      { p: 'b', t: 7 },
    ],
    spec: { field: 't', partitionByFields: ['p'], range: { step: 2, bounds: 'full' } },
    groupBy: ['p'],
    expected: [
      { p: 'a', t: 1 },
      { p: 'a', t: 3 },
      { p: 'a', t: 5 },
      { p: 'a', t: 7 },
      { p: 'b', t: 1 },
      { p: 'b', t: 3 },
      { p: 'b', t: 5 },
      { p: 'b', t: 6 },
      { p: 'b', t: 7 },
    ],
  },
  {
    name: "partitioned 'partition': each partition's own bounds",
    docs: [
      { p: 'a', t: 1 },
      { p: 'a', t: 4 },
      { p: 'b', t: 6 },
      { p: 'b', t: 7 },
    ],
    spec: { field: 't', partitionByFields: ['p'], range: { step: 2, bounds: 'partition' } },
    groupBy: ['p'],
    expected: [
      { p: 'a', t: 1 },
      { p: 'a', t: 3 },
      { p: 'a', t: 4 },
      { p: 'b', t: 6 },
      { p: 'b', t: 7 },
    ],
  },
  {
    name: 'partitioned explicit bounds apply to every partition',
    docs: [
      { p: 'a', t: 1 },
      { p: 'b', t: 6 },
    ],
    spec: { field: 't', partitionByFields: ['p'], range: { step: 2, bounds: [0, 5] } },
    groupBy: ['p'],
    expected: [
      { p: 'a', t: 0 },
      { p: 'a', t: 1 },
      { p: 'a', t: 2 },
      { p: 'a', t: 4 },
      { p: 'b', t: 0 },
      { p: 'b', t: 2 },
      { p: 'b', t: 4 },
      { p: 'b', t: 6 },
    ],
  },
  {
    name: 'a partition key that is missing is its own partition, apart from null',
    docs: [
      { p: 'a', t: 1 },
      { p: 'a', t: 4 },
      { t: 6 },
      { t: 9 },
      { p: null, t: 0 },
      { p: null, t: 3 },
    ],
    spec: { field: 't', partitionByFields: ['p'], range: { step: 2, bounds: 'partition' } },
    groupBy: ['p'],
    expected: [
      { p: 'a', t: 1 },
      { p: 'a', t: 3 },
      { p: 'a', t: 4 },
      { p: null, t: 0 },
      { p: null, t: 2 },
      { p: null, t: 3 },
      { t: 6 },
      { t: 8 },
      { t: 9 },
    ],
  },
  {
    name: 'two partition fields; a generated document carries both',
    docs: [
      { a: 1, b: 1, t: 1 },
      { a: 1, b: 2, t: 3 },
      { a: 1, b: 1, t: 3 },
    ],
    spec: { field: 't', partitionByFields: ['a', 'b'], range: { step: 1, bounds: 'full' } },
    groupBy: ['a', 'b'],
    expected: [
      { a: 1, b: 1, t: 1 },
      { a: 1, b: 1, t: 2 },
      { a: 1, b: 1, t: 3 },
      { a: 1, b: 2, t: 1 },
      { a: 1, b: 2, t: 2 },
      { a: 1, b: 2, t: 3 },
    ],
  },
  {
    name: 'a partition with null and missing documents: they pass through first',
    docs: [{ p: 'a', t: 1 }, { p: 'a' }, { p: 'b', t: null }, { p: 'b', t: 6 }],
    spec: { field: 't', partitionByFields: ['p'], range: { step: 2, bounds: 'full' } },
    groupBy: ['p'],
    expected: [
      { p: 'a' },
      { p: 'a', t: 1 },
      { p: 'a', t: 3 },
      { p: 'a', t: 5 },
      { p: 'b', t: null },
      { p: 'b', t: 1 },
      { p: 'b', t: 3 },
      { p: 'b', t: 5 },
      { p: 'b', t: 6 },
    ],
  },
  {
    name: 'a partition with only a null document generates nothing, even with explicit bounds',
    docs: [{ t: null, p: 1 }],
    spec: { field: 't', partitionByFields: ['p'], range: { step: 1, bounds: [1, 3] } },
    expected: [{ t: null, p: 1 }],
  },
];

const ERRORS: { name: string; docs: Doc[]; spec: Doc; code: number }[] = [
  {
    name: 'a string value',
    docs: [{ t: 3 }, { t: 'x' }],
    spec: full(1),
    code: 5733201,
  },
  {
    name: 'an array value',
    docs: [{ t: [1, 2] }, { t: 1 }, { t: 3 }],
    spec: full(1),
    code: 5733201,
  },
  {
    name: 'a string value is refused even with explicit bounds',
    docs: [{ t: 'x' }],
    spec: { field: 't', range: { step: 1, bounds: [1, 4] } },
    code: 5733201,
  },
  {
    name: 'bounds that do not ascend',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: [5, 3] } },
    code: 5733402,
  },
  {
    name: 'date bounds that do not ascend',
    docs: t(1),
    spec: {
      field: 't',
      range: { step: 1, unit: 'day', bounds: [D('2024-01-05'), D('2024-01-01')] },
    },
    code: 5733402,
  },
  {
    name: "'partition' without partitionByFields",
    docs: t(1, 3),
    spec: { field: 't', range: { step: 1, bounds: 'partition' } },
    code: 5733408,
  },
  {
    name: 'a date value without a unit',
    docs: [{ t: D('2024-01-01') }],
    spec: full(1),
    code: 6053600,
  },
  {
    name: 'a number with a unit',
    docs: t(1, 3),
    spec: { field: 't', range: { step: 1, unit: 'day', bounds: 'full' } },
    code: 6053600,
  },
  {
    name: 'a fractional step on dates',
    docs: [{ t: D('2024-01-01') }],
    spec: { field: 't', range: { step: 1.5, unit: 'second', bounds: 'full' } },
    code: 6586400,
  },
  {
    name: 'a bounds array of one element',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: [1] } },
    code: 5733403,
  },
  {
    name: 'bounds that are not numbers or dates',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: ['a', 'b'] } },
    code: 5946800,
  },
  {
    name: 'a bounds string that is not full or partition',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: 'foo' } },
    code: 5946802,
  },
  {
    name: 'bounds that are a number',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: 5 } },
    code: 5733404,
  },
  {
    name: 'date bounds without a unit',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: [D('2024-01-01'), D('2024-01-05')] } },
    code: 5733410,
  },
  {
    name: 'one number and one date in the bounds',
    docs: t(1),
    spec: { field: 't', range: { step: 1, bounds: [1, D('2024-01-03')] } },
    code: 5733406,
  },
  {
    name: 'a grid over the 500000-document limit',
    docs: t(0, 1000000),
    spec: full(1),
    code: 5897900,
  },
];

/**
 * Group by the partition fields (stable), so the server's partition order does not matter.
 * Partitions come out in the order of their JSON key: strings, then null, then missing.
 */
function grouped(rows: Doc[], by: string[]): Doc[] {
  const key = (d: Doc) =>
    JSON.stringify(by.map((f) => (d[f] === undefined ? { missing: true } : d[f])));
  return rows
    .map((row, i) => ({ row, i, k: key(row) }))
    .sort((a, b) => (a.k < b.k ? -1 : a.k > b.k ? 1 : a.i - b.i))
    .map((x) => x.row);
}

describe(`$densify returns the originals and the grid (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let n = 0;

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

  async function load(docs: Doc[]) {
    const coll = client.db(dbName).collection(`densify_${n++}`);
    if (docs.length > 0) await coll.insertMany(docs.map((d, i) => ({ _id: i, ...d })));
    return coll;
  }

  for (const row of ROWS) {
    it(row.name, async () => {
      const coll = await load(row.docs);
      const out = await coll.aggregate([{ $densify: row.spec }]).toArray();
      const rows = out.map((d) => {
        const { _id: _ignored, ...rest } = d as Doc;
        return rest;
      });
      assert.deepStrictEqual(row.groupBy ? grouped(rows, row.groupBy) : rows, row.expected);
    });
  }

  for (const row of ERRORS) {
    it(`refuses ${row.name} with ${row.code}`, async () => {
      const coll = await load(row.docs);
      await assert.rejects(
        () => coll.aggregate([{ $densify: row.spec }]).toArray(),
        (err: { code?: number }) => {
          assert.strictEqual(err.code, row.code);
          return true;
        }
      );
    });
  }
});
