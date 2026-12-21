/**
 * Expression field paths (MAN-76, finding-7430899f). Dual-target.
 *
 * `'$a.b'` in an aggregation expression is not the query helper's "first value". It walks the
 * path one segment at a time: on a document it takes the field; on an array it maps over the
 * elements and keeps one result per element that is a document having that field (`null` is
 * kept; a missing field, a scalar, a `null` element and a nested array element are dropped,
 * nested arrays are not entered). Once an array was traversed the answer is an array, possibly
 * `[]`; if none was, it is the plain value, or missing. A numeric segment is a field name,
 * never an index.
 *
 * Every expected value below was read from mongod 8.2.4 (the CI pin); run the file with
 * MONGODB_URI set to see the same rows pass against it.
 *
 * One document set, one table of expected results per path, and one test per place an
 * expression names a field. A new place that takes a field path belongs in this file.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

type Doc = Record<string, unknown>;

const MISSING = Symbol('missing');

// _id -> document. Every row says what the server does with `$a.b` for that shape.
const DOCS: Doc[] = [
  { _id: 1, a: [{ b: 1 }, { b: 2 }] },
  { _id: 2, a: [{ b: [{ c: 1 }, { c: 2 }] }, { b: [{ c: 3 }] }] },
  { _id: 3, a: [{ b: 1 }, { x: 9 }, 5, null, { b: null }] },
  { _id: 4, a: [[{ b: 1 }], [{ b: 2 }, { b: 3 }]] },
  { _id: 5, a: { b: [1, 2] } },
  { _id: 6, a: [] },
  { _id: 7 },
  { _id: 8, a: { b: { c: 7 } } },
  { _id: 9, a: [{ b: { c: 1 } }, { b: { c: 2 } }, { b: 5 }] },
  { _id: 10, a: { b: 2.5 } },
  { _id: 11, a: 5 },
  { _id: 12, a: null },
];

/** `$a.b` for each document. */
const A_B: Array<[number, unknown]> = [
  [1, [1, 2]],
  [2, [[{ c: 1 }, { c: 2 }], [{ c: 3 }]]], // an array-valued field stays one nested element
  [3, [1, null]], // null kept; missing field, scalar, null element dropped
  [4, []], // nested arrays are not entered
  [5, [1, 2]], // no array traversed: the field's own array value
  [6, []],
  [7, MISSING],
  [8, { c: 7 }],
  [9, [{ c: 1 }, { c: 2 }, 5]],
  [10, 2.5],
  [11, MISSING], // a is a scalar
  [12, MISSING], // a is null
];

/** `$a.b.c` for each document. */
const A_B_C: Array<[number, unknown]> = [
  [1, []], // b is a scalar in every element
  [2, [[1, 2], [3]]],
  [3, []],
  [4, []],
  [5, []], // a.b is an array of scalars: nothing to take c from
  [6, []],
  [7, MISSING],
  [8, 7],
  [9, [1, 2]],
  [10, MISSING],
  [11, MISSING],
  [12, MISSING],
];

/** `$a.0` and `$a.0.b`: a numeric segment is a field name, so an array of documents gives []. */
const A_0: Array<[number, unknown]> = [
  [1, []],
  [2, []],
  [3, []],
  [4, []],
  [5, MISSING],
  [6, []],
  [7, MISSING],
  [8, MISSING],
  [9, []],
  [10, MISSING],
  [11, MISSING],
  [12, MISSING],
];

/** The rows `$project: {x: <expr>}` returns for a table: a missing value omits the field. */
function rowsFor(table: Array<[number, unknown]>, field = 'x'): Doc[] {
  return table.map(([id, value]) =>
    value === MISSING ? { _id: id } : { _id: id, [field]: value }
  );
}

describe(`Expression field paths (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  const COLL = 'paths';
  const col = () => client.db(dbName).collection(COLL);

  /** Run a pipeline over the shared documents, in _id order. */
  async function run(...stages: Doc[]): Promise<Doc[]> {
    return (await col()
      .aggregate([{ $sort: { _id: 1 } }, ...stages])
      .toArray()) as Doc[];
  }

  /** Same, keeping only the given _ids. */
  async function runOn(ids: number[], ...stages: Doc[]): Promise<Doc[]> {
    return run({ $match: { _id: { $in: ids } } }, ...stages);
  }

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    await col().insertMany(DOCS);
  });

  after(async () => {
    await cleanup();
  });

  // ---------------------------------------------------------------------------------------
  // The rule, through $project
  // ---------------------------------------------------------------------------------------

  describe('$project and $addFields / $set', () => {
    it("'$a.b' returns one result per element that is a document with the field", async () => {
      assert.deepStrictEqual(await run({ $project: { x: '$a.b' } }), rowsFor(A_B));
    });

    it("'$a.b.c' keeps each nested array as one element", async () => {
      assert.deepStrictEqual(await run({ $project: { x: '$a.b.c' } }), rowsFor(A_B_C));
    });

    it("a numeric segment is a field name: '$a.0' and '$a.0.b' give [] over arrays", async () => {
      assert.deepStrictEqual(
        await run({ $project: { x: '$a.0', y: '$a.0.b' } }),
        A_0.map(([id, v]) => (v === MISSING ? { _id: id } : { _id: id, x: v, y: v }))
      );
    });

    it('the probed examples, one by one', async () => {
      const probe = async (doc: Doc, path: string) => {
        const id = 100 + Math.floor(Math.random() * 1e6);
        await col().insertOne({ ...doc, _id: id });
        const [row] = await runOn([id], { $project: { x: path } });
        await col().deleteOne({ _id: id });
        return row.x;
      };
      assert.deepStrictEqual(await probe({ a: [{ b: 1 }, { b: 2 }] }, '$a.b'), [1, 2]);
      assert.deepStrictEqual(
        await probe({ a: [{ b: [{ c: 1 }, { c: 2 }] }, { b: [{ c: 3 }] }] }, '$a.b.c'),
        [[1, 2], [3]]
      );
      assert.deepStrictEqual(
        await probe({ a: [{ b: 1 }, { x: 9 }, 5, null, { b: null }] }, '$a.b'),
        [1, null]
      );
      assert.deepStrictEqual(await probe({ a: [[{ b: 1 }], [{ b: 2 }, { b: 3 }]] }, '$a.b'), []);
      assert.deepStrictEqual(await probe({ a: { b: [1, 2] } }, '$a.b.c'), []);
      assert.deepStrictEqual(await probe({ a: [] }, '$a.b'), []);
    });

    for (const stage of ['$addFields', '$set']) {
      it(`${stage}: '$a.b' and '$a.b.c'`, async () => {
        assert.deepStrictEqual(
          await run({ [stage]: { x: '$a.b', y: '$a.b.c' } }, { $project: { x: 1, y: 1 } }),
          DOCS.map((d) => {
            const id = d._id as number;
            const x = A_B.find(([i]) => i === id)![1];
            const y = A_B_C.find(([i]) => i === id)![1];
            return {
              _id: id,
              ...(x === MISSING ? {} : { x }),
              ...(y === MISSING ? {} : { y }),
            };
          })
        );
      });
    }

    it('an expression holding the path: [ "$a.b" ] and { $literal } are not confused', async () => {
      assert.deepStrictEqual(
        await runOn([1, 7], { $project: { x: ['$a.b'], y: { $literal: '$a.b' } } }),
        [
          { _id: 1, x: [[1, 2]], y: '$a.b' },
          { _id: 7, x: [null], y: '$a.b' },
        ]
      );
    });
  });

  // ---------------------------------------------------------------------------------------
  // Characterization: '$field' in $project had its own branch before MAN-76 (it skipped
  // evaluateExpression). These rows pass on the old code, on mongod and on the new code: the
  // plain cases did not change.
  // ---------------------------------------------------------------------------------------

  describe("$project of a plain '$field' is unchanged", () => {
    const WHEN = new Date('2024-03-05T06:07:08.009Z');
    const PLAIN = {
      _id: 1,
      s: 'str',
      n: null,
      d: WHEN,
      z: 0,
      f: false,
      e: '',
      arr: [1, 2],
      obj: { k: 1 },
      nested: { x: { y: 1, w: null } },
    };

    it('scalars, null, a Date, an array, a subdocument and dotted non-array paths', async () => {
      const plain = client.db(dbName).collection('plain_fields');
      await plain.insertOne(PLAIN);
      const [row] = (await plain
        .aggregate([
          {
            $project: {
              s: '$s',
              n: '$n',
              d: '$d',
              z: '$z',
              f: '$f',
              e: '$e',
              arr: '$arr',
              obj: '$obj',
              deep: '$nested.x.y',
              deepNull: '$nested.x.w',
              sub: '$nested.x',
              root: '$$ROOT.nested.x.y',
              rootDoc: '$$ROOT.obj',
              current: '$$CURRENT.s',
            },
          },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, {
        _id: 1,
        s: 'str',
        n: null,
        d: WHEN,
        z: 0,
        f: false,
        e: '',
        arr: [1, 2],
        obj: { k: 1 },
        deep: 1,
        deepNull: null,
        sub: { y: 1, w: null },
        root: 1,
        rootDoc: { k: 1 },
        current: 'str',
      });
    });

    it('a missing field, a path below null, a scalar or a Date leaves the field out', async () => {
      const plain = client.db(dbName).collection('plain_fields');
      const [row] = (await plain
        .aggregate([
          {
            $project: {
              a: '$nope',
              b: '$n.b',
              c: '$s.length',
              d: '$d.year',
              e: '$nested.nope.y',
              f: '$$ROOT.nope',
            },
          },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, { _id: 1 });
    });
  });

  // ---------------------------------------------------------------------------------------
  // The answer is a real array downstream
  // ---------------------------------------------------------------------------------------

  describe('the result is an array for the operators that read it', () => {
    it('$size, $concatArrays, $in', async () => {
      assert.deepStrictEqual(
        await runOn([1, 2, 3, 4, 6], {
          $project: {
            s: { $size: '$a.b' },
            cc: { $concatArrays: ['$a.b', [9]] },
            i: { $in: [2, '$a.b'] },
          },
        }),
        [
          { _id: 1, s: 2, cc: [1, 2, 9], i: true },
          { _id: 2, s: 2, cc: [[{ c: 1 }, { c: 2 }], [{ c: 3 }], 9], i: false },
          { _id: 3, s: 2, cc: [1, null, 9], i: false },
          { _id: 4, s: 0, cc: [9], i: false },
          { _id: 6, s: 0, cc: [9], i: false },
        ]
      );
    });

    it('$map and $filter over a path', async () => {
      assert.deepStrictEqual(
        await runOn([1, 3, 4, 5], {
          $project: {
            m: { $map: { input: '$a.b', as: 'v', in: { $add: [{ $ifNull: ['$$v', 0] }, 1] } } },
            f: { $filter: { input: '$a.b', as: 'v', cond: { $ne: ['$$v', null] } } },
          },
        }),
        [
          { _id: 1, m: [2, 3], f: [1, 2] },
          { _id: 3, m: [2, 1], f: [1] },
          { _id: 4, m: [], f: [] },
          { _id: 5, m: [2, 3], f: [1, 2] },
        ]
      );
    });

    it('$ifNull and $cond see [] as a value and a missing field as missing', async () => {
      assert.deepStrictEqual(
        await run({
          $project: {
            n: { $ifNull: ['$a.b', 'NONE'] },
            c: { $cond: [{ $eq: [{ $type: '$a.b' }, 'missing'] }, 'M', 'V'] },
          },
        }),
        A_B.map(([id, v]) => ({
          _id: id,
          n: v === MISSING ? 'NONE' : v,
          c: v === MISSING ? 'M' : 'V',
        }))
      );
    });
  });

  describe('$type', () => {
    it("tells a missing field from [] and from the value it gets for '$a.b'", async () => {
      assert.deepStrictEqual(
        await run({
          $project: { t: { $type: '$a.b' }, q: { $type: '$nope' }, z: { $type: '$a.0' } },
        }),
        [
          { _id: 1, t: 'array', q: 'missing', z: 'array' },
          { _id: 2, t: 'array', q: 'missing', z: 'array' },
          { _id: 3, t: 'array', q: 'missing', z: 'array' },
          { _id: 4, t: 'array', q: 'missing', z: 'array' },
          { _id: 5, t: 'array', q: 'missing', z: 'missing' },
          { _id: 6, t: 'array', q: 'missing', z: 'array' },
          { _id: 7, t: 'missing', q: 'missing', z: 'missing' },
          { _id: 8, t: 'object', q: 'missing', z: 'missing' },
          { _id: 9, t: 'array', q: 'missing', z: 'array' },
          { _id: 10, t: 'double', q: 'missing', z: 'missing' },
          { _id: 11, t: 'missing', q: 'missing', z: 'missing' },
          { _id: 12, t: 'missing', q: 'missing', z: 'missing' },
        ]
      );
    });
  });

  // ---------------------------------------------------------------------------------------
  // Every other place an expression names a field
  // ---------------------------------------------------------------------------------------

  describe('$group', () => {
    it("_id: '$a.b' groups the [] documents together under the key []", async () => {
      const groups = (await run({ $group: { _id: '$a.b', ids: { $push: '$_id' } } })) as Array<{
        _id: unknown;
        ids: number[];
      }>;
      groups.sort((x, y) => Math.min(...x.ids) - Math.min(...y.ids));
      assert.deepStrictEqual(groups, [
        { _id: [1, 2], ids: [1, 5] },
        { _id: [[{ c: 1 }, { c: 2 }], [{ c: 3 }]], ids: [2] },
        { _id: [1, null], ids: [3] },
        { _id: [], ids: [4, 6] },
        { _id: null, ids: [7, 11, 12] }, // a missing key groups as null
        { _id: { c: 7 }, ids: [8] },
        { _id: [{ c: 1 }, { c: 2 }, 5], ids: [9] },
        { _id: 2.5, ids: [10] },
      ]);
    });

    it("accumulator arguments: $push, $first, $last, $addToSet of '$a.b'", async () => {
      const rows = await runOn([1, 5, 7, 8, 9, 10], {
        $group: {
          _id: null,
          p: { $push: '$a.b' },
          f: { $first: '$a.b' },
          l: { $last: '$a.b' },
          set: { $addToSet: '$a.b' },
        },
      });
      // $addToSet gives no order: sort its members by their JSON text
      (rows[0].set as unknown[]).sort((x, y) => JSON.stringify(x).localeCompare(JSON.stringify(y)));
      assert.deepStrictEqual(rows, [
        {
          _id: null,
          p: [[1, 2], [1, 2], { c: 7 }, [{ c: 1 }, { c: 2 }, 5], 2.5], // _id 7 (missing) adds nothing
          f: [1, 2],
          l: 2.5,
          set: [[1, 2], [{ c: 1 }, { c: 2 }, 5], { c: 7 }, 2.5].sort((x, y) =>
            JSON.stringify(x).localeCompare(JSON.stringify(y))
          ),
        },
      ]);
    });

    it('a compound _id and a nested path in the key', async () => {
      const groups = (await runOn([1, 2, 9], {
        $group: { _id: { b: '$a.b', c: '$a.b.c' } },
      })) as Array<{ _id: unknown }>;
      const keys = groups.map((g) => JSON.stringify(g._id)).sort();
      assert.deepStrictEqual(
        keys,
        [
          { b: [1, 2], c: [] },
          { b: [[{ c: 1 }, { c: 2 }], [{ c: 3 }]], c: [[1, 2], [3]] },
          { b: [{ c: 1 }, { c: 2 }, 5], c: [1, 2] },
        ]
          .map((k) => JSON.stringify(k))
          .sort()
      );
    });
  });

  describe('$match $expr', () => {
    // These read the array through $in and $size, not through $eq on two arrays: $eq, $lt and
    // the like give NaN for arrays in MangoDB (finding-b166fb53, its own task).
    it("'$a.b' holds 2: the array is a real array inside $expr", async () => {
      assert.deepStrictEqual(
        await run(
          { $match: { $expr: { $cond: [{ $isArray: '$a.b' }, { $in: [2, '$a.b'] }, false] } } },
          { $project: { _id: 1 } }
        ),
        [{ _id: 1 }, { _id: 5 }]
      );
    });

    it("'$a.b' equal to [] picks the [] documents, not the missing ones", async () => {
      assert.deepStrictEqual(
        await run(
          {
            $match: {
              $expr: { $cond: [{ $isArray: '$a.b' }, { $eq: [{ $size: '$a.b' }, 0] }, false] },
            },
          },
          { $project: { _id: 1 } }
        ),
        [{ _id: 4 }, { _id: 6 }]
      );
    });
  });

  describe('$bucket groupBy', () => {
    it("an array is not a number: only the scalar '$a.b' lands in a bucket", async () => {
      assert.deepStrictEqual(
        await run({
          $bucket: {
            groupBy: '$a.b',
            boundaries: [0, 1, 2, 3],
            default: 'other',
            output: { n: { $sum: 1 } },
          },
        }),
        [
          { _id: 2, n: 1 }, // 2.5
          { _id: 'other', n: 11 },
        ]
      );
    });
  });

  describe('$sortByCount and $setWindowFields partitionBy', () => {
    it("$sortByCount: '$a.b' counts each distinct result once", async () => {
      const rows = (await run({ $sortByCount: '$a.b' })) as Array<{ _id: unknown; count: number }>;
      const byKey = Object.fromEntries(rows.map((r) => [JSON.stringify(r._id), r.count]));
      assert.deepStrictEqual(byKey, {
        '[1,2]': 2,
        '[[{"c":1},{"c":2}],[{"c":3}]]': 1,
        '[1,null]': 1,
        '[]': 2,
        null: 3,
        '{"c":7}': 1,
        '[{"c":1},{"c":2},5]': 1,
        '2.5': 1,
      });
    });

    it("partitionBy: '$a.b' puts documents with an equal scalar or missing result in one partition", async () => {
      const rows = await runOn(
        [8, 10, 7, 11, 12],
        {
          $setWindowFields: {
            partitionBy: '$a.b',
            output: { n: { $sum: 1, window: { documents: ['unbounded', 'unbounded'] } } },
          },
        },
        { $project: { n: 1 } },
        { $sort: { _id: 1 } }
      );
      assert.deepStrictEqual(rows, [
        { _id: 7, n: 3 },
        { _id: 8, n: 1 },
        { _id: 10, n: 1 },
        { _id: 11, n: 3 },
        { _id: 12, n: 3 },
      ]);
    });

    it("partitionBy: '$a.b' that evaluates to an array is refused (code 14)", async () => {
      await assert.rejects(
        runOn([1], {
          $setWindowFields: {
            partitionBy: '$a.b',
            output: { n: { $sum: 1, window: { documents: ['unbounded', 'unbounded'] } } },
          },
        }),
        (err: { code?: number }) => err.code === 14
      );
    });
  });

  describe('variables', () => {
    it("$$ROOT.a.b and $$CURRENT.a.b read the document like '$a.b'", async () => {
      assert.deepStrictEqual(
        await run({ $project: { r: '$$ROOT.a.b', c: '$$CURRENT.a.b' } }),
        A_B.map(([id, v]) => (v === MISSING ? { _id: id } : { _id: id, r: v, c: v }))
      );
    });

    it("$let: '$$v.b' over an array variable, '$$v.a.b' over a document variable", async () => {
      assert.deepStrictEqual(
        await runOn([1, 3, 5], {
          $project: {
            l: { $let: { vars: { v: '$a' }, in: '$$v.b' } },
            n: { $let: { vars: { v: '$a' }, in: { $concatArrays: ['$$v.b', [9]] } } },
          },
        }),
        [
          { _id: 1, l: [1, 2], n: [1, 2, 9] },
          { _id: 3, l: [1, null], n: [1, null, 9] },
          { _id: 5, l: [1, 2], n: [1, 2, 9] },
        ]
      );
      assert.deepStrictEqual(
        await run({ $project: { x: { $let: { vars: { v: '$$ROOT' }, in: '$$v.a.b' } } } }),
        rowsFor(A_B)
      );
    });

    it("$map's '$$e.b.c' and $reduce's '$$this.b.c' walk arrays below the variable", async () => {
      assert.deepStrictEqual(
        await runOn([2], {
          $project: {
            m: { $map: { input: '$a', as: 'e', in: '$$e.b.c' } },
            r: {
              $reduce: {
                input: '$a',
                initialValue: [],
                in: { $concatArrays: ['$$value', ['$$this.b.c']] },
              },
            },
          },
        }),
        [{ _id: 2, m: [[1, 2], [3]], r: [[1, 2], [3]] }]
      );
    });

    it('$$this.b over the elements of an array of documents', async () => {
      assert.deepStrictEqual(
        await runOn([1, 3], {
          $project: {
            r: {
              $reduce: {
                input: '$a',
                initialValue: [],
                in: { $concatArrays: ['$$value', ['$$this.b']] },
              },
            },
          },
        }),
        [
          { _id: 1, r: [1, 2] },
          // elements 5 and null are scalars, so $$this.b is missing and the one-element array
          // holds a null for each of them; the two documents give 1 and null
          { _id: 3, r: [1, null, null, null, null] },
        ]
      );
    });

    it("$lookup let: '$$x.b' is resolved the same way", async () => {
      assert.deepStrictEqual(
        await runOn(
          [1, 3],
          {
            $lookup: {
              from: COLL,
              let: { x: '$a' },
              pipeline: [{ $match: { _id: 1 } }, { $project: { _id: 0, v: '$$x.b' } }],
              as: 'j',
            },
          },
          { $project: { j: 1 } }
        ),
        [
          { _id: 1, j: [{ v: [1, 2] }] },
          { _id: 3, j: [{ v: [1, null] }] },
        ]
      );
    });
  });
});
