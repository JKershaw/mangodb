/**
 * One accumulator engine (MAN-77, finding-259570fe and the accumulator half of finding-fb24f257).
 * Dual-target.
 *
 * `$sum`, `$avg`, `$min`, `$max`, `$push`, `$addToSet`, `$stdDevPop` and `$stdDevSamp` mean the
 * same thing in `$group`, in `$setWindowFields` (once per frame) and, for the six that have an
 * expression form, in `$project`. Before MAN-77 the window stage re-implemented eight of them by
 * hand (`$min`/`$max` compared only values of one `typeof`: over 1, 'x', true a whole-collection
 * window `$max` was 1, `$group` and mongod say true) and `$sum`/`$avg`/`$min`/`$max`/`$stdDevPop`/
 * `$stdDevSamp` were "Unknown expression" in `$project`.
 *
 * Every expected value was read from mongod 8.2.4 (the CI pin); run the file with MONGODB_URI
 * set to see the same rows pass against it. `$addToSet` order is unspecified on the server, so
 * those arrays are compared as sets; floats are compared to 9 decimals (the server's running
 * variance and ours may differ in the last bit).
 *
 * The test that a `$group` and a whole-collection window cannot drift apart again (MangoDB
 * only) is `accumulator-drift.test.ts`.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

type Doc = Record<string, unknown>;
/** window name -> operator -> one result per document, in sort order. */
type Expected = Record<string, Record<string, unknown[]>>;

const OPS = [
  '$min',
  '$max',
  '$push',
  '$addToSet',
  '$sum',
  '$avg',
  '$stdDevPop',
  '$stdDevSamp',
] as const;

const setKey = (v: unknown): string => (typeof v === 'number' ? `n${v}` : JSON.stringify(v));

/** Round floats and sort `$addToSet` arrays, so two correct answers compare equal. */
function canon(op: string, value: unknown): unknown {
  const round = (v: unknown): unknown => {
    if (typeof v === 'number') return Number(v.toFixed(9));
    if (Array.isArray(v)) return v.map(round);
    return v;
  };
  const rounded = round(value);
  if (op === '$addToSet' && Array.isArray(rounded)) {
    return [...rounded].sort((a, b) => (setKey(a) < setKey(b) ? -1 : 1));
  }
  return rounded;
}

// ---------------------------------------------------------------------------------------------
// Window data sets. `sortBy` and the window specs are what the tables below were read with.
// ---------------------------------------------------------------------------------------------

/** The ticket's set plus null, a missing field and an array. */
const MIXED_DOCS: Doc[] = [
  { _id: 1, m: 1 },
  { _id: 2, m: 'x' },
  { _id: 3, m: true },
  { _id: 4, m: null },
  { _id: 5 },
  { _id: 6, m: [1, 2] },
];

/** Numbers, a string, null and a missing field. */
const NUM_DOCS: Doc[] = [
  { _id: 1, n: 2 },
  { _id: 2, n: 4 },
  { _id: 3, n: 'x' },
  { _id: 4, n: 4 },
  { _id: 5, n: null },
  { _id: 6 },
  { _id: 7, n: 5 },
  { _id: 8, n: 9 },
];

/** Uneven positions for range windows; `v` has a string and a null. */
const RANGE_DOCS: Doc[] = [
  { _id: 1, t: 1, v: 10 },
  { _id: 2, t: 2, v: 20 },
  { _id: 3, t: 4, v: 'x' },
  { _id: 4, t: 7, v: 40 },
  { _id: 5, t: 8, v: null },
  { _id: 6, t: 15, v: 60 },
];

const WINDOWS: Record<string, Record<string, Doc | undefined>> = {
  mixed: { whole: undefined, slide1: { documents: [-1, 0] }, empty: { documents: [1, 1] } },
  triple: { whole: undefined },
  num: {
    slide1: { documents: [-1, 0] },
    slide2: { documents: [-2, 0] },
    ahead: { documents: [0, 1] },
    running: { documents: ['unbounded', 'current'] },
    tail: { documents: [1, 'unbounded'] },
    empty: { documents: [1, 1] },
  },
  range: {
    back2: { range: [-2, 0] },
    around3: { range: [-3, 3] },
    running: { range: ['unbounded', 'current'] },
    ahead: { range: [1, 4] },
  },
};

const MIXED_EXPECTED: Expected = {
  whole: {
    $min: [1, 1, 1, 1, 1, 1],
    $max: [true, true, true, true, true, true],
    $push: [
      [1, 'x', true, null, [1, 2]],
      [1, 'x', true, null, [1, 2]],
      [1, 'x', true, null, [1, 2]],
      [1, 'x', true, null, [1, 2]],
      [1, 'x', true, null, [1, 2]],
      [1, 'x', true, null, [1, 2]],
    ],
    $addToSet: [
      [null, true, 1, 'x', [1, 2]],
      [null, true, 1, 'x', [1, 2]],
      [null, true, 1, 'x', [1, 2]],
      [null, true, 1, 'x', [1, 2]],
      [null, true, 1, 'x', [1, 2]],
      [null, true, 1, 'x', [1, 2]],
    ],
    $sum: [1, 1, 1, 1, 1, 1],
    $avg: [1, 1, 1, 1, 1, 1],
    $stdDevPop: [0, 0, 0, 0, 0, 0],
    $stdDevSamp: [null, null, null, null, null, null],
  },
  slide1: {
    $min: [1, 1, 'x', true, null, [1, 2]],
    $max: [1, 'x', true, true, null, [1, 2]],
    $push: [[1], [1, 'x'], ['x', true], [true, null], [null], [[1, 2]]],
    $addToSet: [[1], [1, 'x'], ['x', true], [null, true], [null], [[1, 2]]],
    $sum: [1, 1, 0, 0, 0, 0],
    $avg: [1, 1, null, null, null, null],
    $stdDevPop: [0, 0, null, null, null, null],
    $stdDevSamp: [null, null, null, null, null, null],
  },
  empty: {
    $min: ['x', true, null, null, [1, 2], null],
    $max: ['x', true, null, null, [1, 2], null],
    $push: [['x'], [true], [null], [], [[1, 2]], []],
    $addToSet: [['x'], [true], [null], [], [[1, 2]], []],
    $sum: [0, 0, 0, 0, 0, 0],
    $avg: [null, null, null, null, null, null],
    $stdDevPop: [null, null, null, null, null, null],
    $stdDevSamp: [null, null, null, null, null, null],
  },
};

const TRIPLE_EXPECTED: Expected = {
  whole: {
    $min: [1, 1, 1],
    $max: [true, true, true],
    $push: [
      [1, 'x', true],
      [1, 'x', true],
      [1, 'x', true],
    ],
    $addToSet: [
      [true, 1, 'x'],
      [true, 1, 'x'],
      [true, 1, 'x'],
    ],
    $sum: [1, 1, 1],
    $avg: [1, 1, 1],
    $stdDevPop: [0, 0, 0],
    $stdDevSamp: [null, null, null],
  },
};

const NUM_EXPECTED: Expected = {
  slide1: {
    $min: [2, 2, 4, 4, 4, null, 5, 5],
    $max: [2, 4, 'x', 'x', 4, null, 5, 9],
    $push: [[2], [2, 4], [4, 'x'], ['x', 4], [4, null], [null], [5], [5, 9]],
    $addToSet: [[2], [2, 4], [4, 'x'], [4, 'x'], [null, 4], [null], [5], [5, 9]],
    $sum: [2, 6, 4, 4, 4, 0, 5, 14],
    $avg: [2, 3, 4, 4, 4, null, 5, 7],
    $stdDevPop: [0, 1, 0, 0, 0, null, 0, 2],
    $stdDevSamp: [null, 1.4142135623730951, null, null, null, null, null, 2.8284271247461903],
  },
  slide2: {
    $min: [2, 2, 2, 4, 4, 4, 5, 5],
    $max: [2, 4, 'x', 'x', 'x', 4, 5, 9],
    $push: [[2], [2, 4], [2, 4, 'x'], [4, 'x', 4], ['x', 4, null], [4, null], [null, 5], [5, 9]],
    $addToSet: [[2], [2, 4], [2, 4, 'x'], [4, 'x'], [null, 4, 'x'], [null, 4], [null, 5], [5, 9]],
    $sum: [2, 6, 6, 8, 4, 4, 5, 14],
    $avg: [2, 3, 3, 4, 4, 4, 5, 7],
    $stdDevPop: [0, 1, 1, 0, 0, 0, 0, 2],
    $stdDevSamp: [
      null,
      1.4142135623730951,
      1.4142135623730951,
      0,
      null,
      null,
      null,
      2.8284271247461903,
    ],
  },
  ahead: {
    $min: [2, 4, 4, 4, null, 5, 5, 9],
    $max: [4, 'x', 'x', 4, null, 5, 9, 9],
    $push: [[2, 4], [4, 'x'], ['x', 4], [4, null], [null], [5], [5, 9], [9]],
    $addToSet: [[2, 4], [4, 'x'], [4, 'x'], [null, 4], [null], [5], [5, 9], [9]],
    $sum: [6, 4, 4, 4, 0, 5, 14, 9],
    $avg: [3, 4, 4, 4, null, 5, 7, 9],
    $stdDevPop: [1, 0, 0, 0, null, 0, 2, 0],
    $stdDevSamp: [1.4142135623730951, null, null, null, null, null, 2.8284271247461903, null],
  },
  running: {
    $min: [2, 2, 2, 2, 2, 2, 2, 2],
    $max: [2, 4, 'x', 'x', 'x', 'x', 'x', 'x'],
    $push: [
      [2],
      [2, 4],
      [2, 4, 'x'],
      [2, 4, 'x', 4],
      [2, 4, 'x', 4, null],
      [2, 4, 'x', 4, null],
      [2, 4, 'x', 4, null, 5],
      [2, 4, 'x', 4, null, 5, 9],
    ],
    $addToSet: [
      [2],
      [4, 2],
      [4, 2, 'x'],
      [4, 2, 'x'],
      [4, 2, 'x', null],
      [4, 2, 'x', null],
      [4, 2, 'x', 5, null],
      [4, 2, 'x', 5, 9, null],
    ],
    $sum: [2, 6, 6, 10, 10, 10, 15, 24],
    $avg: [2, 3, 3, 3.3333333333333335, 3.3333333333333335, 3.3333333333333335, 3.75, 4.8],
    $stdDevPop: [
      0, 1, 1, 0.9428090415820634, 0.9428090415820634, 0.9428090415820634, 1.0897247358851685,
      2.3151673805580453,
    ],
    $stdDevSamp: [
      null,
      1.4142135623730951,
      1.4142135623730951,
      1.1547005383792515,
      1.1547005383792515,
      1.1547005383792515,
      1.2583057392117916,
      2.588435821108957,
    ],
  },
  tail: {
    $min: [4, 4, 4, 5, 5, 5, 9, null],
    $max: ['x', 'x', 9, 9, 9, 9, 9, null],
    $push: [
      [4, 'x', 4, null, 5, 9],
      ['x', 4, null, 5, 9],
      [4, null, 5, 9],
      [null, 5, 9],
      [5, 9],
      [5, 9],
      [9],
      [],
    ],
    $addToSet: [
      [null, 4, 5, 9, 'x'],
      [null, 4, 5, 9, 'x'],
      [null, 4, 5, 9],
      [null, 5, 9],
      [5, 9],
      [5, 9],
      [9],
      [],
    ],
    $sum: [22, 18, 18, 14, 14, 14, 9, 0],
    $avg: [5.5, 6, 6, 7, 7, 7, 9, null],
    $stdDevPop: [
      2.0615528128088303,
      2.1602468994692865,
      2.1602468994692865,
      1.9999999999999998,
      1.9999999999999998,
      1.9999999999999998,
      0,
      null,
    ],
    $stdDevSamp: [
      2.3804761428476167,
      2.6457513110645903,
      2.6457513110645903,
      2.82842712474619,
      2.82842712474619,
      2.82842712474619,
      null,
      null,
    ],
  },
  empty: {
    $min: [4, 'x', 4, null, null, 5, 9, null],
    $max: [4, 'x', 4, null, null, 5, 9, null],
    $push: [[4], ['x'], [4], [null], [], [5], [9], []],
    $addToSet: [[4], ['x'], [4], [null], [], [5], [9], []],
    $sum: [4, 0, 4, 0, 0, 5, 9, 0],
    $avg: [4, null, 4, null, null, 5, 9, null],
    $stdDevPop: [0, null, 0, null, null, 0, 0, null],
    $stdDevSamp: [null, null, null, null, null, null, null, null],
  },
};

const RANGE_EXPECTED: Expected = {
  back2: {
    $min: [10, 10, 20, 40, 40, 60],
    $max: [10, 20, 'x', 40, 40, 60],
    $push: [[10], [10, 20], [20, 'x'], [40], [40, null], [60]],
    $addToSet: [[10], [10, 20], [20, 'x'], [40], [null, 40], [60]],
    $sum: [10, 30, 20, 40, 40, 60],
    $avg: [10, 15, 20, 40, 40, 60],
    $stdDevPop: [0, 5, 0, 0, 0, 0],
    $stdDevSamp: [null, 7.0710678118654755, null, null, null, null],
  },
  around3: {
    $min: [10, 10, 10, 40, 40, 60],
    $max: ['x', 'x', 'x', 'x', 40, 60],
    $push: [[10, 20, 'x'], [10, 20, 'x'], [10, 20, 'x', 40], ['x', 40, null], [40, null], [60]],
    $addToSet: [[10, 20, 'x'], [10, 20, 'x'], [10, 20, 40, 'x'], [null, 40, 'x'], [null, 40], [60]],
    $sum: [30, 30, 70, 40, 40, 60],
    $avg: [15, 15, 23.333333333333332, 40, 40, 60],
    $stdDevPop: [5, 5, 12.472191289246473, 0, 0, 0],
    $stdDevSamp: [7.0710678118654755, 7.0710678118654755, 15.275252316519467, null, null, null],
  },
  running: {
    $min: [10, 10, 10, 10, 10, 10],
    $max: [10, 20, 'x', 'x', 'x', 'x'],
    $push: [
      [10],
      [10, 20],
      [10, 20, 'x'],
      [10, 20, 'x', 40],
      [10, 20, 'x', 40, null],
      [10, 20, 'x', 40, null, 60],
    ],
    $addToSet: [
      [10],
      [10, 20],
      ['x', 10, 20],
      ['x', 10, 20, 40],
      [null, 'x', 10, 20, 40],
      [null, 'x', 10, 20, 60, 40],
    ],
    $sum: [10, 30, 30, 70, 70, 130],
    $avg: [10, 15, 15, 23.333333333333332, 23.333333333333332, 32.5],
    $stdDevPop: [0, 5, 5, 12.47219128924647, 12.47219128924647, 19.20286436967152],
    $stdDevSamp: [
      null,
      7.0710678118654755,
      7.0710678118654755,
      15.275252316519467,
      15.275252316519467,
      22.173557826083453,
    ],
  },
  ahead: {
    $min: [20, 'x', 40, null, null, null],
    $max: ['x', 'x', 40, null, null, null],
    $push: [[20, 'x'], ['x'], [40, null], [null], [], []],
    $addToSet: [[20, 'x'], ['x'], [null, 40], [null], [], []],
    $sum: [20, 0, 40, 0, 0, 0],
    $avg: [20, null, 40, null, null, null],
    $stdDevPop: [0, null, 0, null, null, null],
    $stdDevSamp: [null, null, null, null, null, null],
  },
};

// ---------------------------------------------------------------------------------------------
// $project: the array forms. [$sum, $avg, $min, $max, $stdDevPop, $stdDevSamp] per operand.
// Rule: evaluate the operand(s); exactly one operand and it is an array -> aggregate its
// elements; otherwise aggregate the operands themselves (an array operand is one value there:
// ignored by $sum/$avg/$stdDev*, compared whole by $min/$max).
// ---------------------------------------------------------------------------------------------

const PROJECT_OPS = ['$sum', '$avg', '$min', '$max', '$stdDevPop', '$stdDevSamp'] as const;

const PROJECT_DOC: Doc = {
  _id: 1,
  a: [1, 2, 3, null, 'x'],
  b: [2, 4, 4, 4, 5, 5, 7, 9],
  s: 5,
  str: 'x',
  e: [],
  one: [1],
  arrs: [[1, 2], [3]],
  docs: [{ b: 1 }, { b: 2 }],
  n: null,
  two: [1, 2],
};

const PROJECT_ROWS: Array<[unknown, unknown[]]> = [
  ['$a', [6, 2, 1, 'x', 0.816496580927726, 1]],
  ['$b', [40, 5, 2, 9, 2, 2.138089935299395]],
  ['$s', [5, 5, 5, 5, 0, null]],
  ['$str', [0, null, 'x', 'x', null, null]],
  ['$e', [0, null, null, null, null, null]],
  ['$one', [1, 1, 1, 1, 0, null]],
  ['$arrs', [0, null, [1, 2], [3], null, null]],
  ['$docs.b', [3, 1.5, 1, 2, 0.5, 0.7071067811865476]],
  ['$nope', [0, null, null, null, null, null]],
  ['$n', [0, null, null, null, null, null]],
  ['$two', [3, 1.5, 1, 2, 0.5, 0.7071067811865476]],
  [['$a'], [6, 2, 1, 'x', 0.816496580927726, 1]], // one operand, an array: flattened
  [['$one'], [1, 1, 1, 1, 0, null]],
  [
    ['$two', '$s'],
    [5, 5, 5, [1, 2], 0, null],
  ], // two operands: the array is one value
  [
    [1, 2, '$str', null],
    [3, 1.5, 1, 'x', 0.5, 0.7071067811865476],
  ],
  [
    [[1, 2], [3]],
    [0, null, [1, 2], [3], null, null],
  ],
  [[1], [1, 1, 1, 1, 0, null]],
  [[], [0, null, null, null, null, null]],
  [5, [5, 5, 5, 5, 0, null]],
  [['$nope'], [0, null, null, null, null, null]],
  [['$docs.b'], [3, 1.5, 1, 2, 0.5, 0.7071067811865476]],
  [['$arrs'], [0, null, [1, 2], [3], null, null]],
  [
    ['$a', '$b'],
    [0, null, [1, 2, 3, null, 'x'], [2, 4, 4, 4, 5, 5, 7, 9], null, null],
  ],
  [[['$s']], [5, 5, 5, 5, 0, null]],
  [{ $literal: [1, 2] }, [3, 1.5, 1, 2, 0.5, 0.7071067811865476]],
];

// ---------------------------------------------------------------------------------------------
// $group over the ticket's set. `$addToSet` is compared as a set.
// ---------------------------------------------------------------------------------------------

const MIXED_GROUP: Record<string, unknown> = {
  $min: 1,
  $max: true,
  $push: [1, 'x', true, null, [1, 2]], // the document with no m adds nothing; null is a value
  $addToSet: [[1, 2], 'x', 1, true, null],
  $sum: 1,
  $avg: 1,
  $stdDevPop: 0,
  $stdDevSamp: null,
};

// ---------------------------------------------------------------------------------------------
// NaN and Infinity (probed on mongod 8.2.4). NaN is a number: it counts. $sum/$avg/$stdDev* give
// NaN, $min puts NaN below every number, $max ignores it unless it is alone. A window $stdDev*
// whose answer would be NaN is null (the server's window code; $group and $project give NaN).
// ---------------------------------------------------------------------------------------------

const NON_FINITE: Array<{
  name: string;
  values: number[];
  group: Record<string, unknown>;
  window: Record<string, unknown[]>;
  project: Record<string, unknown>;
}> = [
  {
    name: 'nan',
    values: [1, NaN, 3],
    group: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: 3,
      push: [1, NaN, 3],
      addToSet: [NaN, 1, 3],
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
    window: {
      sum: [1, NaN, NaN],
      avg: [1, NaN, NaN],
      min: [1, NaN, NaN],
      max: [1, 1, 3],
      push: [[1], [1, NaN], [NaN, 3]],
      addToSet: [[1], [NaN, 1], [NaN, 3]],
      stdDevPop: [0, null, null],
      stdDevSamp: [null, null, null],
    },
    project: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: 3,
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
  },
  {
    name: 'nanOnly',
    values: [NaN],
    group: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: NaN,
      push: [NaN],
      addToSet: [NaN],
      stdDevPop: NaN,
      stdDevSamp: null,
    },
    window: {
      sum: [NaN],
      avg: [NaN],
      min: [NaN],
      max: [NaN],
      push: [[NaN]],
      addToSet: [[NaN]],
      stdDevPop: [null],
      stdDevSamp: [null],
    },
    project: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: NaN,
      stdDevPop: NaN,
      stdDevSamp: null,
    },
  },
  {
    name: 'twoNaN',
    values: [NaN, NaN],
    group: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: NaN,
      push: [NaN, NaN],
      addToSet: [NaN],
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
    window: {
      sum: [NaN, NaN],
      avg: [NaN, NaN],
      min: [NaN, NaN],
      max: [NaN, NaN],
      push: [[NaN], [NaN, NaN]],
      addToSet: [[NaN], [NaN]],
      stdDevPop: [null, null],
      stdDevSamp: [null, null],
    },
    project: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: NaN,
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
  },
  {
    name: 'inf',
    values: [1, Infinity, 3],
    group: {
      sum: Infinity,
      avg: Infinity,
      min: 1,
      max: Infinity,
      push: [1, Infinity, 3],
      addToSet: [Infinity, 1, 3],
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
    window: {
      sum: [1, Infinity, Infinity],
      avg: [1, Infinity, Infinity],
      min: [1, 1, 3],
      max: [1, Infinity, Infinity],
      push: [[1], [1, Infinity], [Infinity, 3]],
      addToSet: [[1], [1, Infinity], [3, Infinity]],
      stdDevPop: [0, null, null],
      stdDevSamp: [null, null, null],
    },
    project: {
      sum: Infinity,
      avg: Infinity,
      min: 1,
      max: Infinity,
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
  },
  {
    name: 'negInf',
    values: [-Infinity, 2],
    group: {
      sum: -Infinity,
      avg: -Infinity,
      min: -Infinity,
      max: 2,
      push: [-Infinity, 2],
      addToSet: [2, -Infinity],
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
    window: {
      sum: [-Infinity, -Infinity],
      avg: [-Infinity, -Infinity],
      min: [-Infinity, -Infinity],
      max: [-Infinity, 2],
      push: [[-Infinity], [-Infinity, 2]],
      addToSet: [[-Infinity], [-Infinity, 2]],
      stdDevPop: [null, null],
      stdDevSamp: [null, null],
    },
    project: {
      sum: -Infinity,
      avg: -Infinity,
      min: -Infinity,
      max: 2,
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
  },
  {
    name: 'infAndNegInf',
    values: [Infinity, -Infinity],
    group: {
      sum: NaN,
      avg: NaN,
      min: -Infinity,
      max: Infinity,
      push: [Infinity, -Infinity],
      addToSet: [Infinity, -Infinity],
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
    window: {
      sum: [Infinity, NaN],
      avg: [Infinity, NaN],
      min: [Infinity, -Infinity],
      max: [Infinity, Infinity],
      push: [[Infinity], [Infinity, -Infinity]],
      addToSet: [[Infinity], [-Infinity, Infinity]],
      stdDevPop: [null, null],
      stdDevSamp: [null, null],
    },
    project: {
      sum: NaN,
      avg: NaN,
      min: -Infinity,
      max: Infinity,
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
  },
  {
    name: 'infOnly',
    values: [Infinity, Infinity],
    group: {
      sum: Infinity,
      avg: Infinity,
      min: Infinity,
      max: Infinity,
      push: [Infinity, Infinity],
      addToSet: [Infinity],
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
    window: {
      sum: [Infinity, Infinity],
      avg: [Infinity, Infinity],
      min: [Infinity, Infinity],
      max: [Infinity, Infinity],
      push: [[Infinity], [Infinity, Infinity]],
      addToSet: [[Infinity], [Infinity]],
      stdDevPop: [null, null],
      stdDevSamp: [null, null],
    },
    project: {
      sum: Infinity,
      avg: Infinity,
      min: Infinity,
      max: Infinity,
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
  },
  {
    name: 'nanAndInf',
    values: [NaN, Infinity, 2],
    group: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: Infinity,
      push: [NaN, Infinity, 2],
      addToSet: [2, NaN, Infinity],
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
    window: {
      sum: [NaN, NaN, Infinity],
      avg: [NaN, NaN, Infinity],
      min: [NaN, NaN, 2],
      max: [NaN, Infinity, Infinity],
      push: [[NaN], [NaN, Infinity], [Infinity, 2]],
      addToSet: [[NaN], [NaN, Infinity], [2, Infinity]],
      stdDevPop: [null, null, null],
      stdDevSamp: [null, null, null],
    },
    project: {
      sum: NaN,
      avg: NaN,
      min: NaN,
      max: Infinity,
      stdDevPop: NaN,
      stdDevSamp: NaN,
    },
  },
];

describe(`One accumulator engine (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  const col = (name: string) => client.db(dbName).collection(name);

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    await col('mixed').insertMany(MIXED_DOCS);
    await col('triple').insertMany(MIXED_DOCS.slice(0, 3));
    await col('num').insertMany(NUM_DOCS);
    await col('range').insertMany(RANGE_DOCS);
    await col('proj').insertOne(PROJECT_DOC);
    for (const set of NON_FINITE) {
      await col(`nf_${set.name}`).insertMany(set.values.map((m, i) => ({ _id: i + 1, m })));
    }
    await col('arrays').insertMany([
      { _id: 1, m: [3, 1] },
      { _id: 2, m: [2] },
      { _id: 3, m: [] },
    ]);
  });

  after(async () => {
    await cleanup();
  });

  /** One window operator over a data set; one result per document in `_id` order. */
  async function windowRows(
    set: string,
    field: string,
    sortBy: Doc,
    op: string,
    window: Doc | undefined
  ): Promise<unknown[]> {
    const rows = (await col(set)
      .aggregate([
        {
          $setWindowFields: {
            sortBy,
            output: { r: { [op]: field, ...(window ? { window } : {}) } },
          },
        },
        { $sort: { _id: 1 } },
        { $project: { _id: 0, r: 1 } },
      ])
      .toArray()) as Doc[];
    return rows.map((row) => row.r);
  }

  // -------------------------------------------------------------------------------------------
  // The ticket
  // -------------------------------------------------------------------------------------------

  describe('the ticket repro: m = 1, "x", true', () => {
    it('a whole-collection window $max is true (it was 1)', async () => {
      assert.deepStrictEqual(await windowRows('triple', '$m', { _id: 1 }, '$max', undefined), [
        true,
        true,
        true,
      ]);
    });

    it('a whole-collection window $min is 1, and $group agrees with both', async () => {
      assert.deepStrictEqual(
        await windowRows('triple', '$m', { _id: 1 }, '$min', undefined),
        [1, 1, 1]
      );
      const [row] = (await col('triple')
        .aggregate([{ $group: { _id: null, lo: { $min: '$m' }, hi: { $max: '$m' } } }])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, { _id: null, lo: 1, hi: true });
    });

    it('sliding [-1, 0] $max over 1, "x", true, null, <missing>, [1, 2]', async () => {
      assert.deepStrictEqual(
        await windowRows('mixed', '$m', { _id: 1 }, '$max', { documents: [-1, 0] }),
        [1, 'x', true, true, null, [1, 2]]
      );
    });

    it('sliding [-1, 0] $min over the same set', async () => {
      assert.deepStrictEqual(
        await windowRows('mixed', '$m', { _id: 1 }, '$min', { documents: [-1, 0] }),
        [1, 1, 'x', true, null, [1, 2]]
      );
    });
  });

  // -------------------------------------------------------------------------------------------
  // Window frames: every operator, every frame shape
  // -------------------------------------------------------------------------------------------

  const TABLES: Array<{
    set: string;
    field: string;
    sortBy: Doc;
    expected: Expected;
    title: string;
  }> = [
    {
      set: 'mixed',
      field: '$m',
      sortBy: { _id: 1 },
      expected: MIXED_EXPECTED,
      title: 'mixed types',
    },
    {
      set: 'triple',
      field: '$m',
      sortBy: { _id: 1 },
      expected: TRIPLE_EXPECTED,
      title: '1, x, true',
    },
    { set: 'num', field: '$n', sortBy: { _id: 1 }, expected: NUM_EXPECTED, title: 'numbers' },
    {
      set: 'range',
      field: '$v',
      sortBy: { t: 1 },
      expected: RANGE_EXPECTED,
      title: 'range (numbers)',
    },
  ];

  for (const table of TABLES) {
    describe(`window frames over ${table.title}`, () => {
      for (const [windowName, expectedOps] of Object.entries(table.expected)) {
        const window = WINDOWS[table.set][windowName];
        for (const op of OPS) {
          it(`${windowName} ${op}: ${JSON.stringify(window ?? 'whole collection')}`, async () => {
            const actual = await windowRows(table.set, table.field, table.sortBy, op, window);
            assert.deepStrictEqual(
              actual.map((v) => canon(op, v)),
              expectedOps[op].map((v) => canon(op, v))
            );
          });
        }
      }
    });
  }

  describe('arrays are compared whole by $min and $max, not by a sort key', () => {
    // $sort uses an array's smallest (or largest) element; the accumulators compare [3, 1] with
    // [2] element by element, so [3, 1] is the larger and [] the smallest (probed on mongod).
    it('$group', async () => {
      const [row] = (await col('arrays')
        .aggregate([
          { $sort: { _id: 1 } },
          { $group: { _id: null, lo: { $min: '$m' }, hi: { $max: '$m' } } },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, { _id: null, lo: [], hi: [3, 1] });
    });

    it('a sliding window', async () => {
      assert.deepStrictEqual(
        await windowRows('arrays', '$m', { _id: 1 }, '$min', { documents: [-1, 0] }),
        [[3, 1], [2], []]
      );
      assert.deepStrictEqual(
        await windowRows('arrays', '$m', { _id: 1 }, '$max', { documents: [-1, 0] }),
        [[3, 1], [3, 1], [2]]
      );
    });

    it('$project', async () => {
      const [row] = (await col('proj')
        .aggregate([
          {
            $project: {
              _id: 0,
              lo: { $min: [[3, 1], [2]] },
              hi: { $max: [[3, 1], [2]] },
              hiWithEmpty: { $max: [[3, 1], [2], []] },
            },
          },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, { lo: [2], hi: [3, 1], hiWithEmpty: [3, 1] });
    });
  });

  describe('NaN and Infinity', () => {
    for (const set of NON_FINITE) {
      describe(`${set.name}: ${set.values.map(String).join(', ')}`, () => {
        for (const op of OPS) {
          const key = op.slice(1);
          it(`$group ${op}`, async () => {
            const [row] = (await col(`nf_${set.name}`)
              .aggregate([{ $sort: { _id: 1 } }, { $group: { _id: null, r: { [op]: '$m' } } }])
              .toArray()) as Doc[];
            assert.deepStrictEqual(canon(op, row.r), canon(op, set.group[key]));
          });

          it(`sliding window ${op}`, async () => {
            const actual = await windowRows(`nf_${set.name}`, '$m', { _id: 1 }, op, {
              documents: [-1, 0],
            });
            assert.deepStrictEqual(
              actual.map((v) => canon(op, v)),
              set.window[key].map((v) => canon(op, v))
            );
          });
        }

        for (const op of PROJECT_OPS) {
          it(`$project ${op}`, async () => {
            const [row] = (await col('proj')
              .aggregate([{ $project: { _id: 0, r: { [op]: set.values } } }])
              .toArray()) as Doc[];
            assert.deepStrictEqual(canon(op, row.r), canon(op, set.project[op.slice(1)]));
          });
        }
      });
    }
  });

  describe('empty frames', () => {
    it('documents: [1, 1] at the last document is an empty frame', async () => {
      const last = async (op: string) =>
        (await windowRows('num', '$n', { _id: 1 }, op, { documents: [1, 1] })).at(-1);
      assert.deepStrictEqual(await last('$sum'), 0);
      assert.deepStrictEqual(await last('$push'), []);
      assert.deepStrictEqual(await last('$addToSet'), []);
      for (const op of ['$avg', '$min', '$max', '$stdDevPop', '$stdDevSamp']) {
        assert.deepStrictEqual(await last(op), null, op);
      }
    });
  });

  describe('a window accumulator is the $group accumulator', () => {
    it('$$ROOT and $$CURRENT reach a window accumulator', async () => {
      assert.deepStrictEqual(
        await windowRows('mixed', '$$ROOT.m', { _id: 1 }, '$push', { documents: [-1, 0] }),
        [[1], [1, 'x'], ['x', true], [true, null], [null], [[1, 2]]]
      );
      assert.deepStrictEqual(
        await windowRows('mixed', '$$CURRENT.m', { _id: 1 }, '$max', { documents: [-1, 0] }),
        [1, 'x', true, true, null, [1, 2]]
      );
    });

    it('an expression operand: $sum of $multiply', async () => {
      assert.deepStrictEqual(
        await windowRows(
          'num',
          { $cond: [{ $isNumber: '$n' }, { $multiply: ['$n', 2] }, null] } as unknown as string,
          { _id: 1 },
          '$sum',
          {
            documents: [-1, 0],
          }
        ),
        [4, 12, 8, 8, 8, 0, 10, 28]
      );
    });
  });

  // -------------------------------------------------------------------------------------------
  // $project
  // -------------------------------------------------------------------------------------------

  describe('$project and $addFields: the array forms', () => {
    for (const [operand, expected] of PROJECT_ROWS) {
      it(`${PROJECT_OPS.join(' ')} of ${JSON.stringify(operand)}`, async () => {
        const [row] = (await col('proj')
          .aggregate([
            {
              $project: Object.fromEntries(
                PROJECT_OPS.map((op) => [op.slice(1), { [op]: operand }])
              ),
            },
          ])
          .toArray()) as Doc[];
        const want: Doc = { _id: 1 };
        PROJECT_OPS.forEach((op, i) => {
          want[op.slice(1)] = expected[i];
        });
        assert.deepStrictEqual(
          Object.fromEntries(Object.entries(row).map(([k, v]) => [k, canon('', v)])),
          Object.fromEntries(Object.entries(want).map(([k, v]) => [k, canon('', v)]))
        );
      });
    }

    it("$sum: '$a.b' over an array of documents adds the field of each (A's path)", async () => {
      const [row] = (await col('proj')
        .aggregate([
          {
            $project: {
              _id: 0,
              sum: { $sum: '$docs.b' },
              max: { $max: '$docs.b' },
              viaAddFields: { $sum: ['$docs.b'] },
            },
          },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, { sum: 3, max: 2, viaAddFields: 3 });
    });

    it('$addFields and $set take them too, and an operator inside an operand', async () => {
      for (const stage of ['$addFields', '$set']) {
        const [row] = (await col('proj')
          .aggregate([
            { [stage]: { x: { $max: [{ $sum: '$two' }, { $avg: '$b' }, 4] } } },
            { $project: { _id: 0, x: 1 } },
          ])
          .toArray()) as Doc[];
        assert.deepStrictEqual(row, { x: 5 }, stage);
      }
    });

    it('they work wherever an expression does: $group _id, $match $expr, inside other operators', async () => {
      assert.deepStrictEqual(
        await col('proj')
          .aggregate([{ $group: { _id: { $sum: '$two' }, top: { $max: { $max: '$two' } } } }])
          .toArray(),
        [{ _id: 3, top: 2 }]
      );
      assert.deepStrictEqual(
        (await col('proj')
          .aggregate([
            { $match: { $expr: { $gt: [{ $max: '$two' }, 1] } } },
            { $project: { _id: 1 } },
          ])
          .toArray()) as Doc[],
        [{ _id: 1 }]
      );
      const [row] = (await col('proj')
        .aggregate([
          {
            $project: {
              _id: 0,
              x: { $add: [{ $sum: '$two' }, { $avg: '$b' }] },
              y: { $cond: [{ $isNumber: { $min: '$e' } }, 'num', 'null'] },
            },
          },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, { x: 8, y: 'null' });
    });

    it('a one-element array of an array expression is flattened, a two-element one is not', async () => {
      const [row] = (await col('proj')
        .aggregate([
          {
            $project: {
              _id: 0,
              one: { $sum: [{ $map: { input: '$two', as: 'v', in: { $add: ['$$v', 1] } } }] },
              two: { $sum: [{ $map: { input: '$two', as: 'v', in: { $add: ['$$v', 1] } } }, 1] },
            },
          },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, { one: 5, two: 1 });
    });
  });

  // -------------------------------------------------------------------------------------------
  // $group
  // -------------------------------------------------------------------------------------------

  describe('$group over 1, "x", true, null, <missing>, [1, 2]', () => {
    for (const op of OPS) {
      it(`${op}`, async () => {
        const [row] = (await col('mixed')
          .aggregate([{ $sort: { _id: 1 } }, { $group: { _id: null, r: { [op]: '$m' } } }])
          .toArray()) as Doc[];
        assert.deepStrictEqual(canon(op, row.r), canon(op, MIXED_GROUP[op]));
      });
    }

    it('$push and $addToSet leave out the document with no field, and keep null', async () => {
      const [row] = (await col('mixed')
        .aggregate([
          { $sort: { _id: 1 } },
          { $group: { _id: null, p: { $push: '$m' }, s: { $addToSet: '$m' } } },
        ])
        .toArray()) as Doc[];
      assert.strictEqual((row.p as unknown[]).length, 5);
      assert.strictEqual((row.s as unknown[]).length, 5);
      assert.ok((row.p as unknown[]).includes(null));
      assert.ok((row.s as unknown[]).includes(null));
      assert.ok(!(row.p as unknown[]).includes(undefined));
    });

    it('a group whose every document lacks the field has an empty $push and $addToSet', async () => {
      const rows = (await col('mixed')
        .aggregate([
          { $match: { _id: 5 } },
          { $group: { _id: null, p: { $push: '$m' }, s: { $addToSet: '$m' } } },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(rows, [{ _id: null, p: [], s: [] }]);
    });

    it('$$ROOT, $$CURRENT and an expression reach the accumulators', async () => {
      const [row] = (await col('mixed')
        .aggregate([
          { $sort: { _id: 1 } },
          {
            $group: {
              _id: null,
              viaRoot: { $push: '$$ROOT.m' },
              viaCurrent: { $max: '$$CURRENT.m' },
              ids: { $sum: '$$ROOT._id' },
              doubled: { $max: { $multiply: ['$$ROOT._id', 2] } },
            },
          },
        ])
        .toArray()) as Doc[];
      assert.deepStrictEqual(row, {
        _id: null,
        viaRoot: [1, 'x', true, null, [1, 2]],
        viaCurrent: true,
        ids: 21,
        doubled: 12,
      });
    });

    it('$$NOW is one Date for the whole stage', async () => {
      const [row] = (await col('mixed')
        .aggregate([
          {
            $group: {
              _id: null,
              first: { $min: '$$NOW' },
              last: { $max: '$$NOW' },
            },
          },
        ])
        .toArray()) as Doc[];
      assert.ok(row.first instanceof Date);
      assert.strictEqual((row.first as Date).getTime(), (row.last as Date).getTime());
    });
  });
});
