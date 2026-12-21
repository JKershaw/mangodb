/**
 * Value shapes and filters for the matcher-vs-server table (MAN-64): one document per shape of
 * field value, and every comparison filter over operands of every shape. Used by
 * `matcher-vs-server.test.ts` and by the script that takes the expected answers from a real
 * server (`generate-matcher-table.ts`).
 *
 * Values are made by the second copy of `bson` (the one the `mongodb` driver loads), which both
 * the driver and MangoDB accept, so one fixture serves both targets.
 */
import { foreignBson as F } from '../bson/bson-helpers.ts';

const D = new Date('2020-01-01T00:00:00.000Z');
const oid = () => new F.ObjectId('000000000000000000000001');

export interface Shape {
  /** Stable name, shown when a row fails */
  name: string;
  /** The field value; `undefined` is a document with no `v` at all */
  make: () => unknown;
}

/** One document per shape; `_id` is the 1-based position here. */
export const SHAPES: Shape[] = [
  { name: 'n5', make: () => 5 },
  { name: 'n0', make: () => 0 },
  { name: 'nNeg1', make: () => -1 },
  { name: 'nInfinity', make: () => Infinity },
  { name: 'nNaN', make: () => NaN },
  { name: 'str a', make: () => 'a' },
  { name: 'str b', make: () => 'b' },
  { name: 'str empty', make: () => '' },
  { name: 'true', make: () => true },
  { name: 'false', make: () => false },
  { name: 'null', make: () => null },
  { name: 'missing', make: () => undefined },
  { name: 'array [1,5]', make: () => [1, 5] },
  { name: 'array [-3,2]', make: () => [-3, 2] },
  { name: 'array []', make: () => [] },
  { name: 'array [null]', make: () => [null] },
  { name: 'array [a,z]', make: () => ['a', 'z'] },
  { name: 'array mixed [1,a,true]', make: () => [1, 'a', true] },
  { name: 'nested [[1,2]]', make: () => [[1, 2]] },
  { name: 'nested [[3],4]', make: () => [[3], 4] },
  { name: 'array of docs', make: () => [{ x: 1 }, { x: 9 }] },
  { name: 'nested [[5]]', make: () => [[5]] },
  { name: 'doc {x:1}', make: () => ({ x: 1 }) },
  { name: 'doc {x:1,y:2}', make: () => ({ x: 1, y: 2 }) },
  { name: 'doc {y:2,x:1} (reordered twin)', make: () => ({ y: 2, x: 1 }) },
  { name: 'doc {x:{y:1}}', make: () => ({ x: { y: 1 } }) },
  { name: 'date', make: () => D },
  { name: 'objectId', make: oid },
  { name: 'array [date]', make: () => [D] },
];

export function shapeDocs(options: { withoutArrays?: boolean } = {}) {
  const docs: Array<{ _id: number; v?: unknown }> = [];
  SHAPES.forEach((shape, i) => {
    const v = shape.make();
    if (options.withoutArrays && Array.isArray(v)) return;
    docs.push(v === undefined ? { _id: i + 1 } : { _id: i + 1, v });
  });
  return docs;
}

export interface OperandKind {
  name: string;
  make: () => unknown;
  /** A plain scalar the planner takes as an index bound (never null in a range) */
  indexable: boolean;
}

export const OPERANDS: OperandKind[] = [
  { name: '0', make: () => 0, indexable: true },
  { name: '2', make: () => 2, indexable: true },
  { name: '5', make: () => 5, indexable: true },
  { name: "'a'", make: () => 'a', indexable: true },
  { name: "''", make: () => '', indexable: true },
  { name: 'null', make: () => null, indexable: false },
  { name: 'true', make: () => true, indexable: true },
  { name: 'Infinity', make: () => Infinity, indexable: true },
  { name: '-Infinity', make: () => -Infinity, indexable: true },
  { name: 'NaN', make: () => NaN, indexable: false },
  { name: '[1,5]', make: () => [1, 5], indexable: false },
  { name: '[]', make: () => [], indexable: false },
  { name: '[[1,2]]', make: () => [[1, 2]], indexable: false },
  { name: '[5]', make: () => [5], indexable: false },
  { name: '{x:1}', make: () => ({ x: 1 }), indexable: false },
  { name: '{x:1,y:2}', make: () => ({ x: 1, y: 2 }), indexable: false },
  { name: '{y:2,x:1}', make: () => ({ y: 2, x: 1 }), indexable: false },
  { name: 'date', make: () => D, indexable: true },
  { name: 'objectId', make: oid, indexable: true },
];

export interface TableFilter {
  /** Unique key of the row in the expected table */
  key: string;
  filter: () => Record<string, unknown>;
  /** The planner is expected to take an index for this filter (checked on the array-free copy) */
  indexable: boolean;
}

const RANGE_OPS = ['$gt', '$gte', '$lt', '$lte'] as const;

const IN_LISTS: Array<[string, () => unknown[]]> = [
  ['[0,5]', () => [0, 5]],
  ['[null]', () => [null]],
  ['[a,5]', () => ['a', 5]],
  ['[[1,2]]', () => [[1, 2]]],
  ['[[1,5]]', () => [[1, 5]]],
  ['[{x:1}]', () => [{ x: 1 }]],
  ['[[5]]', () => [[5]]],
  ['[]', () => []],
];

const BOUNDS: Array<[string, () => unknown, string, () => unknown]> = [
  ['0', () => 0, '3', () => 3],
  ['2', () => 2, '4', () => 4],
  ['1', () => 1, '1', () => 1],
  ["'a'", () => 'a', "'b'", () => 'b'],
  ['null', () => null, '5', () => 5],
  ['-5', () => -5, '0', () => 0],
  ['0', () => 0, "'a'", () => 'a'],
];

/** Every filter of the table, over the field `v`. */
export function tableFilters(): TableFilter[] {
  const rows: TableFilter[] = [];
  for (const operand of OPERANDS) {
    const scalar = operand.indexable;
    rows.push({
      key: `{v: ${operand.name}}`,
      filter: () => ({ v: operand.make() }),
      indexable: scalar || operand.name === 'null',
    });
    rows.push({
      key: `{v: {$eq: ${operand.name}}}`,
      filter: () => ({ v: { $eq: operand.make() } }),
      indexable: scalar || operand.name === 'null',
    });
    rows.push({
      key: `{v: {$ne: ${operand.name}}}`,
      filter: () => ({ v: { $ne: operand.make() } }),
      indexable: false,
    });
    for (const op of RANGE_OPS) {
      rows.push({
        key: `{v: {${op}: ${operand.name}}}`,
        filter: () => ({ v: { [op]: operand.make() } }),
        indexable: scalar,
      });
    }
  }
  for (const [name, list] of IN_LISTS) {
    rows.push({
      key: `{v: {$in: ${name}}}`,
      filter: () => ({ v: { $in: list() } }),
      indexable: false,
    });
    rows.push({
      key: `{v: {$nin: ${name}}}`,
      filter: () => ({ v: { $nin: list() } }),
      indexable: false,
    });
  }
  for (const [loName, lo, hiName, hi] of BOUNDS) {
    const scalar = loName !== 'null';
    rows.push({
      key: `{v: {$gt: ${loName}, $lt: ${hiName}}}`,
      filter: () => ({ v: { $gt: lo(), $lt: hi() } }),
      indexable: scalar,
    });
    rows.push({
      key: `{v: {$gte: ${loName}, $lte: ${hiName}}}`,
      filter: () => ({ v: { $gte: lo(), $lte: hi() } }),
      indexable: scalar,
    });
  }
  rows.push(
    { key: '{v: {$exists: false}}', filter: () => ({ v: { $exists: false } }), indexable: false },
    {
      key: '{v: {$not: {$gt: 0}}}',
      filter: () => ({ v: { $not: { $gt: 0 } } }),
      indexable: false,
    },
    {
      key: '{v: {$not: {$lt: 2}}}',
      filter: () => ({ v: { $not: { $lt: 2 } } }),
      indexable: false,
    },
    {
      key: '{v: {$not: {$gte: null}}}',
      filter: () => ({ v: { $not: { $gte: null } } }),
      indexable: false,
    },
    {
      key: '{v: {$elemMatch: {$gt: 2}}}',
      filter: () => ({ v: { $elemMatch: { $gt: 2 } } }),
      indexable: false,
    },
    {
      key: '{v: {$elemMatch: {$gt: 0, $lt: 3}}}',
      filter: () => ({ v: { $elemMatch: { $gt: 0, $lt: 3 } } }),
      indexable: false,
    },
    {
      key: '{v: {$elemMatch: {$gt: [2]}}}',
      filter: () => ({ v: { $elemMatch: { $gt: [2] } } }),
      indexable: false,
    }
  );
  return rows;
}

/** Documents for the BSONRegExp rows: string `_id`s and a string-or-array field `s`. */
export function regexDocs() {
  return [
    { _id: 'team-1', s: 'team-1' },
    { _id: 'other', s: 'xteam' },
    { _id: 'team-2', s: ['x', 'team-9'] },
    { _id: 'plain', s: 5 },
    { _id: 'upper', s: 'TEAM' },
    { _id: 'nofield' },
  ];
}

/** BSONRegExp operands are matched by pattern; each row is one place a regex operand appears. */
export function regexFilters(): Array<{ key: string; filter: () => Record<string, unknown> }> {
  const re = (pattern: string, options = '') => new F.BSONRegExp(pattern, options);
  return [
    { key: '{_id: /^team-/}', filter: () => ({ _id: re('^team-') }) },
    { key: '{s: /^team-/}', filter: () => ({ s: re('^team-') }) },
    { key: '{s: /team/i}', filter: () => ({ s: re('team', 'i') }) },
    { key: '{s: {$in: [/^team-/]}}', filter: () => ({ s: { $in: [re('^team-')] } }) },
    { key: '{s: {$in: [/^x/, 5]}}', filter: () => ({ s: { $in: [re('^x'), 5] } }) },
    { key: '{s: {$nin: [/^team-/]}}', filter: () => ({ s: { $nin: [re('^team-')] } }) },
    { key: '{s: {$not: /^team-/}}', filter: () => ({ s: { $not: re('^team-') } }) },
    { key: '{s: {$regex: /^team-/}}', filter: () => ({ s: { $regex: re('^team-') } }) },
    { key: '{s: {$regex: /team/i}}', filter: () => ({ s: { $regex: re('team', 'i') } }) },
    { key: '{s: {$eq: /^team-/}}', filter: () => ({ s: { $eq: re('^team-') } }) },
    { key: '{_id: {$in: [/^team-/]}}', filter: () => ({ _id: { $in: [re('^team-')] } }) },
  ];
}
