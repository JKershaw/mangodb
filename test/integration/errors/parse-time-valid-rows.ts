/**
 * MAN-47 parse-time oracle: rows that must NOT raise.
 *
 * `valid` rows are input the server accepts and MangoDB accepts today: strings that look
 * like operators or variables but are data (`$literal` payloads, `$let` and `as` names,
 * `$getField` names), the built-in variables, and every binder (`$let`, `$map`, `$filter`,
 * `$reduce`, `$lookup` `let`) nested inside every nested-pipeline stage (`$lookup`,
 * `$facet`, `$unionWith`, `$merge`). The walk MAN-47 adds visits branches nobody evaluated
 * before, so it is the likeliest thing to refuse these. They pass today and must keep passing.
 *
 * A valid row runs on all five collection states and must not throw on any; on `populated`
 * its result must also equal the server's, kept in `parse-time-valid-snapshot.json`
 * (rewrite it against a server with `UPDATE_ORACLE_SNAPSHOT=1 MONGODB_URI=... node
 * --experimental-strip-types --test test/integration/errors/parse-time-oracle.test.ts`;
 * the test fails when the file and the server disagree, so it cannot drift).
 *
 * `lazy` rows are the other half: input that LOOKS wrong but the server only checks when a
 * document reaches it, or never (anything inside `$literal`). They must not throw on a
 * collection that has no document to evaluate (absent, empty). The plan's third case, a
 * constant `{$divide: [1, 0]}`, is optimizer-time on the server (MAN-48), not here.
 */
import type { CollectionState, EntryPoint } from './parse-time-oracle-run.ts';
import { OTHER } from './parse-time-oracle-run.ts';
import { DATE_PART_OPERATORS } from '../../../src/aggregation/operators/date.ts';

export interface ValidRow {
  id: string;
  entry: EntryPoint;
  operand: unknown;
  kind: 'valid' | 'lazy';
  /** Also return the sibling collection's documents (for `$merge`, which returns nothing). */
  readback?: boolean;
  /** States the row runs on; a lazy row runs only where no document reaches the operator. */
  states?: readonly CollectionState[];
}

/** The binders, over constants so the same expression works in any stage's input. */
const BINDERS: Record<string, unknown> = {
  // `$$w` holds the string '$$no': a value, not a variable reference.
  let: {
    $let: {
      vars: { v: 3, w: { $literal: '$$no' } },
      in: { word: '$$w', n: { $add: ['$$v', 1] } },
    },
  },
  map: { $map: { input: [1, 2, 3], as: 'elem', in: { $multiply: ['$$elem', 2] } } },
  filter: { $filter: { input: [1, 2, 3], as: 'item', cond: { $gte: ['$$item', 2] } } },
  reduce: {
    $reduce: { input: [1, 2, 3], initialValue: 10, in: { $add: ['$$value', '$$this'] } },
  },
  // Three binders deep, each reading the one above.
  deep: {
    $reduce: {
      input: {
        $map: {
          input: [1, 2],
          as: 'e',
          in: { $let: { vars: { d: '$$e' }, in: { $add: ['$$d', '$$e'] } } },
        },
      },
      initialValue: 0,
      in: {
        $let: { vars: { acc: '$$value' }, in: { $add: ['$$acc', '$$this'] } },
      },
    },
  },
};

const SORT_ID = { $sort: { _id: 1 } };

/** `$lookup`'s `let` binds `$$kv` for the sub-pipeline. */
const LOOKUP_LET = {
  $lookup: {
    from: OTHER,
    let: { kv: '$k' },
    pipeline: [{ $match: { $expr: { $eq: ['$k', '$$kv'] } } }, { $project: { _id: 0, v: 1 } }],
    as: 'joined',
  },
};

/** A pipeline that evaluates `binder` once per document, nested in each stage kind. */
const WRAPPERS: Record<string, (project: unknown[]) => unknown[]> = {
  top: (inner) => [SORT_ID, ...inner],
  lookup: (inner) => [
    SORT_ID,
    { $project: { _id: 1 } },
    { $lookup: { from: OTHER, pipeline: [SORT_ID, ...inner], as: 'j' } },
  ],
  facet: (inner) => [{ $facet: { f: [SORT_ID, ...inner] } }],
  unionWith: (inner) => [
    SORT_ID,
    { $project: { _id: 1 } },
    { $unionWith: { coll: OTHER, pipeline: [SORT_ID, ...inner] } },
    { $sort: { _id: 1, r: 1 } },
  ],
};

const rows: ValidRow[] = [];

function valid(id: string, operand: unknown, extra: Partial<ValidRow> = {}): void {
  rows.push({ id, entry: 'aggregate', operand, kind: 'valid', ...extra });
}

// Literals, $literal payloads and names that look like syntax but are data.
valid('literals', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      n: { $literal: 5 },
      t: true,
      nl: { $literal: null },
      arr: { $literal: [1, 2] },
    },
  },
]);
valid('literal-payloads', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      var: { $literal: '$$no' },
      op: { $literal: { $nope: 1 } },
      bad: { $literal: { $arrayElemAt: [[1]] } },
      field: { $literal: '$a' },
      path: { $literal: '$a..b' },
    },
  },
]);
valid('let-names', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      r: {
        $let: {
          vars: { alpha: '$a', beta_2: { $add: ['$b', 1] }, x1: { $literal: '$$ROOT' } },
          in: { alpha: '$$alpha', beta: '$$beta_2', x1: '$$x1' },
        },
      },
    },
  },
]);
valid('getfield-names', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      plain: { $getField: 's' },
      withInput: { $getField: { field: 's', input: '$$ROOT' } },
      dollarName: { $getField: { field: { $literal: '$price' }, input: '$$ROOT' } },
      dottedName: { $getField: { field: { $literal: 'a.b' }, input: '$$ROOT' } },
    },
  },
]);
valid('as-names', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      mapped: { $map: { input: '$arr', as: 'n', in: { $add: ['$$n', 1] } } },
      kept: { $filter: { input: '$arr', as: 'keep', cond: { $gt: ['$$keep', 1] } } },
      defaultThis: { $filter: { input: '$arr', cond: { $gt: ['$$this', 1] } } },
    },
  },
]);
valid('builtin-variables', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      removed: '$$REMOVE',
      conditionallyRemoved: { $cond: [{ $gt: ['$a', 1] }, '$$REMOVE', 'kept'] },
      root: '$$ROOT.a',
      current: '$$CURRENT.b',
      currentPath: '$$CURRENT.o.p',
    },
  },
]);
valid('addfields-and-set-use-variables', [
  SORT_ID,
  { $addFields: { fromRoot: '$$ROOT.a' } },
  { $set: { viaLet: { $let: { vars: { x: '$b' }, in: { $multiply: ['$$x', 3] } } } } },
  { $project: { _id: 0, fromRoot: 1, viaLet: 1 } },
]);
valid('expr-binders', [
  { $match: { $expr: { $gt: [{ $let: { vars: { x: '$a' }, in: '$$x' } }, 0] } } },
  SORT_ID,
  { $project: { _id: 1 } },
]);
valid('group-expression-keys', [
  { $group: { _id: { $let: { vars: { m: '$b' }, in: '$$m' } }, n: { $sum: 1 } } },
]);

/** Documents whose `a`, `b` and `arr` are numbers: the other states hold strings there. */
const NUMERIC_STATES: readonly CollectionState[] = ['absent', 'empty', 'populated'];

// Family 4a (MAN-89): the argument forms the server accepts for arithmetic, comparison and
// boolean operators. A bare argument is a one-element list; `$and`, `$or`, `$add` and
// `$multiply` take any number; `$round` and `$trunc` take one or two; `$rand` takes an
// empty object or array. Variables bound by an enclosing `$map` reach every one of them.
valid(
  'arithmetic-argument-forms',
  [
    SORT_ID,
    {
      $project: {
        _id: 0,
        absBare: { $abs: '$a' },
        absList: { $abs: ['$a'] },
        ceilList: { $ceil: ['$a'] },
        sqrtList: { $sqrt: ['$a'] },
        addNone: { $add: [] },
        addBare: { $add: '$a' },
        addList: { $add: ['$a', '$b', 1] },
        mulNone: { $multiply: [] },
        mulBare: { $multiply: '$b' },
        subList: { $subtract: ['$a', '$b'] },
        divList: { $divide: ['$a', '$b'] },
        modList: { $mod: ['$a', '$b'] },
        powList: { $pow: ['$a', '$b'] },
        logList: { $log: ['$a', '$b'] },
        roundBare: { $round: '$a' },
        roundList: { $round: ['$a'] },
        roundPlace: { $round: ['$a', 1] },
        truncBare: { $trunc: '$a' },
        truncPlace: { $trunc: ['$a', 1] },
        lnBare: { $ln: '$a' },
        expBare: { $exp: '$a' },
        log10Bare: { $log10: '$b' },
        floorBare: { $floor: '$a' },
        randObject: { $lt: [{ $rand: {} }, 1] },
        randArray: { $lt: [{ $rand: [] }, 1] },
      },
    },
  ],
  { states: NUMERIC_STATES }
);
valid('comparison-and-boolean-argument-forms', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      eq: { $eq: ['$a', 1] },
      ne: { $ne: ['$a', 1] },
      gt: { $gt: ['$a', '$b'] },
      gte: { $gte: ['$a', '$b'] },
      lt: { $lt: ['$a', '$b'] },
      lte: { $lte: ['$a', '$b'] },
      cmp: { $cmp: ['$a', '$b'] },
      andNone: { $and: [] },
      andBare: { $and: '$a' },
      andList: { $and: ['$a', { $gt: ['$b', 1] }] },
      orNone: { $or: [] },
      orBare: { $or: '$a' },
      orList: { $or: [0, { $gt: ['$b', 1] }] },
      notBare: { $not: '$a' },
      notList: { $not: ['$a'] },
      notCompare: { $not: { $eq: ['$a', 1] } },
    },
  },
]);
valid(
  'family-4a-variables-reach-the-operands',
  [
    SORT_ID,
    {
      $project: {
        _id: 0,
        mapped: {
          $map: {
            input: '$arr',
            as: 'e',
            in: {
              $add: [
                { $abs: '$$e' },
                { $ceil: ['$$e'] },
                { $mod: ['$$e', 2] },
                { $pow: ['$$e', 2] },
                { $round: ['$$e', 0] },
              ],
            },
          },
        },
        compared: {
          $filter: {
            input: '$arr',
            as: 'e',
            cond: { $and: [{ $gt: ['$$e', 1] }, { $not: '$$e' }] },
          },
        },
        letBound: {
          $let: { vars: { v: '$a' }, in: { $multiply: [{ $abs: '$$v' }, { $sqrt: '$$v' }] } },
        },
      },
    },
  ],
  { states: NUMERIC_STATES }
);
// Compared with a value that is neither field nor variable: object, array and `$literal`.
valid('family-4a-literal-operands', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      eqObject: { $eq: ['$o', { p: 1 }] },
      eqLiteral: { $eq: ['$s', { $literal: '$abc' }] },
      cmpLiteral: { $cmp: [{ $literal: '$$no' }, '$s'] },
    },
  },
]);

// Family 4b (MAN-90): the argument forms the server accepts for string and regex operators. A
// bare argument is a one-element list (`$toUpper: '$s'` and `$toUpper: ['$s']`); `$concat` takes
// any number; `$indexOfCP`/`$indexOfBytes` take two to four; `$trim` and the regex and replace
// operators take named parameters, some optional. Variables bound by an enclosing `$map` reach
// every one of them, and `s` is a string in every state that has documents.
valid('family-4b-argument-forms', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      concatNone: { $concat: [] },
      concatBare: { $concat: '$s' },
      concatList: { $concat: ['$s', '-', '$s'] },
      upperBare: { $toUpper: '$s' },
      upperList: { $toUpper: ['$s'] },
      lowerBare: { $toLower: '$s' },
      lowerList: { $toLower: ['$s'] },
      lenCPBare: { $strLenCP: '$s' },
      lenCPList: { $strLenCP: ['$s'] },
      lenBytesBare: { $strLenBytes: '$s' },
      lenBytesList: { $strLenBytes: ['$s'] },
      toStringBare: { $toString: '$s' },
      toStringList: { $toString: ['$s'] },
      substrCP: { $substrCP: ['$s', 1, 1] },
      substrBytes: { $substrBytes: ['$s', 1, 1] },
      casecmp: { $strcasecmp: ['$s', 'ABC'] },
      split: { $split: ['$s', 'b'] },
      indexCP2: { $indexOfCP: ['$s', 'b'] },
      indexCP3: { $indexOfCP: ['$s', 'b', 0] },
      indexCP4: { $indexOfCP: ['$s', 'b', 0, 3] },
      indexBytes2: { $indexOfBytes: ['$s', 'b'] },
      indexBytes4: { $indexOfBytes: ['$s', 'b', 0, 3] },
      trim: { $trim: { input: '$s' } },
      trimChars: { $trim: { input: '$s', chars: 'a' } },
      ltrimChars: { $ltrim: { input: '$s', chars: 'a' } },
      rtrimChars: { $rtrim: { input: '$s', chars: 'c' } },
      trimNullChars: { $trim: { input: '$s', chars: null } },
      regexMatch: { $regexMatch: { input: '$s', regex: 'b' } },
      regexMatchOptions: { $regexMatch: { input: '$s', regex: 'B', options: 'i' } },
      regexFind: { $regexFind: { input: '$s', regex: 'b' } },
      regexFindAll: { $regexFindAll: { input: '$s', regex: '[a-c]', options: 'i' } },
      replaceOne: { $replaceOne: { input: '$s', find: 'b', replacement: 'X' } },
      replaceAll: { $replaceAll: { input: '$s', find: 'b', replacement: 'X' } },
    },
  },
]);
// Named parameters in any order, and variables bound by `$map` and `$let` reaching them.
valid('family-4b-parameter-order-and-variables', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      trimReversed: { $trim: { chars: 'a', input: '$s' } },
      regexReversed: { $regexMatch: { regex: 'b', input: '$s' } },
      replaceReversed: { $replaceOne: { replacement: 'X', find: 'b', input: '$s' } },
      mapped: {
        $map: {
          input: '$tags',
          as: 't',
          in: {
            $concat: [
              { $toUpper: '$$t' },
              { $trim: { input: '$$t', chars: '$$t' } },
              { $replaceAll: { input: '$$t', find: '$$t', replacement: '$s' } },
              { $toString: { $indexOfCP: ['$$t', '$$t'] } },
            ],
          },
        },
      },
      lets: {
        $let: {
          vars: { w: '$s' },
          in: {
            $regexFind: { input: '$$w', regex: { $concat: ['^', { $substrCP: ['$$w', 0, 1] }] } },
          },
        },
      },
    },
  },
]);
// A literal that looks like an operator or a variable is a string, not an expression.
valid('family-4b-literal-operands', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      concatLiteral: { $concat: ['$s', { $literal: '$$no' }, { $literal: '$abc' }] },
      splitLiteral: { $split: [{ $literal: '$a$b' }, { $literal: '$' }] },
      replaceLiteral: {
        $replaceAll: { input: '$s', find: 'b', replacement: { $literal: '$$no' } },
      },
    },
  },
]);

// Family 4c (MAN-91): the argument forms the server accepts for array, set and object-array
// operators. A bare argument is a one-element list for the fixed-arity ones (`$size: '$arr'` and
// `$size: ['$arr']` both read `arr`); `$concatArrays` and the set operators take any number;
// `$slice`, `$range` and `$indexOfArray` take two to four; `$zip`, `$sortArray` and the N
// operators take named parameters in any order. `arr` is an array in every state with
// documents, and `o` an object. The server returns a set in an order of its own, so the set
// operators' results are sorted before they are compared.
valid('family-4c-argument-forms', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      sizeBare: { $size: '$arr' },
      sizeList: { $size: ['$arr'] },
      elemAt: { $arrayElemAt: ['$arr', 0] },
      elemAtNegative: { $arrayElemAt: ['$arr', -1] },
      slice2: { $slice: ['$arr', 2] },
      slice3: { $slice: ['$arr', 1, 1] },
      concatNone: { $concatArrays: [] },
      concatBare: { $concatArrays: ['$arr'] },
      concatList: { $concatArrays: ['$arr', '$tags', [9]] },
      inList: { $in: ['$a', '$arr'] },
      firstBare: { $first: '$arr' },
      firstList: { $first: ['$arr'] },
      lastBare: { $last: '$arr' },
      lastList: { $last: ['$arr'] },
      indexOf2: { $indexOfArray: ['$arr', 2] },
      indexOf3: { $indexOfArray: ['$arr', 2, 0] },
      indexOf4: { $indexOfArray: ['$arr', 2, 0, 3] },
      isArrayBare: { $isArray: '$arr' },
      isArrayList: { $isArray: ['$arr'] },
      isArrayLiteral: { $isArray: [[1, 2]] },
      range2: { $range: [0, 3] },
      range3: { $range: [0, 10, 5] },
      reverseBare: { $reverseArray: '$arr' },
      reverseList: { $reverseArray: ['$arr'] },
      arrayToObjectBare: { $arrayToObject: { $literal: [['k', 1]] } },
      arrayToObjectList: { $arrayToObject: [{ $literal: [{ k: 'a', v: 1 }] }] },
      objectToArrayBare: { $objectToArray: '$o' },
      objectToArrayList: { $objectToArray: ['$o'] },
      unionNone: { $setUnion: [] },
      unionBare: { $sortArray: { input: { $setUnion: ['$arr'] }, sortBy: 1 } },
      unionList: { $sortArray: { input: { $setUnion: ['$arr', '$tags', [1]] }, sortBy: 1 } },
      intersectionNone: { $setIntersection: [] },
      intersectionList: {
        $sortArray: { input: { $setIntersection: ['$arr', [2, 3]] }, sortBy: 1 },
      },
      difference: { $sortArray: { input: { $setDifference: ['$arr', [2]] }, sortBy: 1 } },
      equalsTwo: { $setEquals: ['$arr', '$arr'] },
      equalsThree: { $setEquals: ['$arr', '$arr', '$arr'] },
      subset: { $setIsSubset: ['$arr', '$arr'] },
      allBare: { $allElementsTrue: '$arr' },
      allList: { $allElementsTrue: ['$arr'] },
      anyBare: { $anyElementTrue: '$arr' },
      anyList: { $anyElementTrue: ['$arr'] },
    },
  },
]);
valid('family-4c-named-parameters', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      zip: { $zip: { inputs: ['$arr', '$tags'] } },
      zipLongest: {
        $zip: { inputs: ['$arr', '$tags'], useLongestLength: true, defaults: [0, 'z'] },
      },
      zipLongestNoDefaults: { $zip: { inputs: ['$arr'], useLongestLength: true } },
      zipReversed: {
        $zip: { defaults: [0, 'z'], useLongestLength: true, inputs: ['$arr', '$tags'] },
      },
      zipLongestFalse: { $zip: { inputs: ['$arr'], useLongestLength: false } },
      sortWhole: { $sortArray: { input: '$arr', sortBy: 1 } },
      sortWholeDescending: { $sortArray: { input: '$arr', sortBy: -1 } },
      sortReversed: { $sortArray: { sortBy: -1, input: '$arr' } },
      sortByField: {
        $sortArray: {
          input: [
            { x: 2, y: 1 },
            { x: 1, y: 2 },
          ],
          sortBy: { x: 1 },
        },
      },
      sortByTwoFields: {
        $sortArray: {
          input: [
            { x: 1, y: 1 },
            { x: 1, y: 2 },
          ],
          sortBy: { x: 1, y: -1 },
        },
      },
      sortByDottedField: {
        $sortArray: { input: [{ x: { y: 2 } }, { x: { y: 1 } }], sortBy: { 'x.y': 1 } },
      },
      sortByDollarField: { $sortArray: { input: '$arr', sortBy: { $x: 1 } } },
      firstN: { $firstN: { n: 2, input: '$arr' } },
      firstNReversed: { $firstN: { input: '$arr', n: 1 } },
      lastN: { $lastN: { n: 2, input: '$arr' } },
      minN: { $minN: { n: 2, input: '$arr' } },
      maxN: { $maxN: { n: 2, input: '$arr' } },
    },
  },
]);
// Variables bound by `$map`, `$filter` and `$let` reach every operand of the family.
valid('family-4c-variables', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      mapped: {
        $map: {
          input: '$arr',
          as: 'e',
          in: {
            $size: [
              {
                $setUnion: [
                  { $slice: [['$$e', '$$e', 3], '$$e'] },
                  { $range: [0, '$$e'] },
                  { $firstN: { n: '$$e', input: [1, 2, 3, 4, 5] } },
                  { $zip: { inputs: [['$$e'], ['$$e']] } },
                ],
              },
            ],
          },
        },
      },
      sorted: {
        $let: {
          vars: { d: '$arr' },
          in: { $sortArray: { input: '$$d', sortBy: -1 } },
        },
      },
      filtered: {
        $filter: {
          input: '$arr',
          as: 'v',
          cond: { $in: ['$$v', { $concatArrays: [[1, 4], ['$$v']] }] },
        },
      },
    },
  },
]);

// Family 4d (MAN-92): the argument forms the server accepts for the date operators. The
// extractors take a bare expression, a list of one and `{date}` (a first key that starts with `$`
// is an expression, not the named form); the others take named parameters in any order, and
// `timezone: 'UTC'` is read as UTC on the server and ignored here, which is the same answer. The
// dates are built with `$dateFromParts`, since the documents hold none.
const DATE_AT = {
  $dateFromParts: {
    year: 2020,
    month: 6,
    day: 15,
    hour: 12,
    minute: 30,
    second: 45,
    millisecond: 123,
  },
};
// `s` is a string in every state with documents, so its length is an integer on all of them.
const LEN = { $strLenCP: '$s' };
valid('family-4d-extractor-forms', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      ...Object.fromEntries(
        DATE_PART_OPERATORS.flatMap((op) => [
          [`${op.slice(1)}Bare`, { [op]: DATE_AT }],
          [`${op.slice(1)}List`, { [op]: [DATE_AT] }],
          [`${op.slice(1)}Named`, { [op]: { date: DATE_AT } }],
          [`${op.slice(1)}Null`, { [op]: null }],
          [`${op.slice(1)}Missing`, { [op]: { date: '$missing' } }],
        ])
      ),
    },
  },
]);
valid('family-4d-named-parameters', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      add: { $dateAdd: { startDate: DATE_AT, unit: 'day', amount: LEN } },
      addReordered: { $dateAdd: { amount: 2, unit: 'month', startDate: DATE_AT, timezone: 'UTC' } },
      addMissing: { $dateAdd: { startDate: '$missing', unit: 'day', amount: 1 } },
      subtract: { $dateSubtract: { startDate: DATE_AT, unit: 'hour', amount: LEN } },
      subtractQuarter: { $dateSubtract: { unit: 'quarter', amount: 1, startDate: DATE_AT } },
      diff: {
        $dateDiff: {
          startDate: DATE_AT,
          endDate: { $dateAdd: { startDate: DATE_AT, unit: 'day', amount: LEN } },
          unit: 'hour',
        },
      },
      diffWeek: {
        $dateDiff: {
          unit: 'week',
          startOfWeek: 'monday',
          endDate: { $dateAdd: { startDate: DATE_AT, unit: 'day', amount: 10 } },
          startDate: DATE_AT,
          timezone: 'UTC',
        },
      },
      fromParts: { $dateFromParts: { year: 2020, month: LEN, day: 2, hour: 3 } },
      fromPartsReordered: { $dateFromParts: { day: 2, month: 3, year: 2021, timezone: 'UTC' } },
      fromPartsIso: { $dateFromParts: { isoWeekYear: 2020, isoWeek: LEN, isoDayOfWeek: 2 } },
      fromPartsIsoOnly: { $dateFromParts: { isoWeekYear: 2020 } },
      toParts: { $dateToParts: { date: DATE_AT } },
      toPartsIso: { $dateToParts: { date: DATE_AT, iso8601: true } },
      toPartsIsoField: { $dateToParts: { iso8601: { $eq: ['$a', 1] }, date: DATE_AT } },
      toPartsIsoFalse: { $dateToParts: { date: DATE_AT, iso8601: false, timezone: 'UTC' } },
      toPartsMissing: { $dateToParts: { date: '$missing' } },
      fromString: { $dateFromString: { dateString: '2020-06-15T12:30:45.123Z' } },
      fromStringReordered: {
        $dateFromString: {
          onError: DATE_AT,
          dateString: { $concat: ['2020-06-15', 'T12:30:45Z'] },
        },
      },
      fromStringOnNull: { $dateFromString: { dateString: '$missing', onNull: DATE_AT } },
      fromStringOnError: { $dateFromString: { dateString: '$s', onError: 'bad' } },
      toString: { $dateToString: { date: DATE_AT } },
      toStringFormat: { $dateToString: { format: '%Y-%m-%d', date: DATE_AT } },
      toStringOnNull: { $dateToString: { date: '$missing', onNull: '$s' } },
      toStringMissing: { $dateToString: { date: '$missing' } },
    },
  },
]);
// Variables bound by `$map`, `$filter` and `$let` reach every operand of the family.
valid('family-4d-variables', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      mapped: {
        $map: {
          input: '$arr',
          as: 'e',
          in: {
            $dateToString: {
              format: '%d',
              date: {
                $dateAdd: {
                  startDate: { $dateFromParts: { year: 2020, month: '$$e', day: '$$e' } },
                  unit: 'day',
                  amount: '$$e',
                },
              },
            },
          },
        },
      },
      year: {
        $let: { vars: { y: 2021 }, in: { $year: { date: { $dateFromParts: { year: '$$y' } } } } },
      },
    },
  },
]);

// Family 4e (MAN-93): the argument forms the parse accepts, and the ones the handlers used to
// get wrong (a list of one is the argument, `$getField`'s long form needs its `input`).
// A number in every state: `a` holds strings in the non-matching collections.
const NUM = { $convert: { input: '$a', to: 'double', onError: 1 } };
valid('family-4e-argument-forms', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      atan2: { $atan2: [NUM, '$b'] },
      atanBare: { $atan: NUM },
      atanList: { $atan: [NUM] },
      degrees: { $radiansToDegrees: [{ $degreesToRadians: [NUM] }] },
      radiansBare: { $degreesToRadians: 180 },
      nullIn: { $sin: '$missing' },
      nullAtan2: { $atan2: ['$missing', NUM] },
      toIntList: { $toInt: [NUM] },
      toDouble: { $toDouble: '$missing' },
      toBool: { $toBool: ['$a'] },
      toBoolMissing: { $toBool: '$missing' },
      toStringList: { $toString: ['$a'] },
      typeString: { $type: '$s' },
      typeList: { $type: ['$arr'] },
      typeObject: { $type: '$o' },
      typeMissing: { $type: '$missing' },
      isNumberList: { $isNumber: ['$s'] },
      isNumberString: { $isNumber: '$s' },
      toDate: { $toDate: { $dateFromParts: { year: 2020 } } },
      shortGetField: { $getField: 's' },
      shortGetFieldList: { $getField: { $literal: 's' } },
      longGetField: { $getField: { field: 'p', input: '$o' } },
      getFieldInputNull: { $getField: { field: 'p', input: null } },
      getFieldComputed: { $getField: { field: { $concat: ['', 's'] }, input: '$$CURRENT' } },
      setField: { $setField: { field: 'q', input: '$o', value: '$a' } },
      setFieldLiteral: { $setField: { field: { $literal: '$q' }, input: '$o', value: 1 } },
      setFieldRemove: { $setField: { field: 'p', input: '$o', value: '$$REMOVE' } },
      setFieldNullInput: { $setField: { field: 'q', input: null, value: 1 } },
      mergeBare: { $mergeObjects: '$o' },
      mergeList: { $mergeObjects: ['$o', { q: '$a' }] },
      mergeNulls: { $mergeObjects: ['$o', null, '$missing'] },
      mergeEmpty: { $mergeObjects: [] },
      convert: { $convert: { input: '$a', to: 'string' } },
      convertOnError: { $convert: { input: '$s', to: 'int', onError: -1 } },
      convertOnNull: { $convert: { input: '$missing', to: 'int', onNull: '$a' } },
      convertOrder: { $convert: { to: 'string', onNull: 'none', input: '$missing' } },
    },
  },
]);
// Variables bound by `$map` reach the operands of every operator in the family.
valid('family-4e-variables', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      mapped: {
        $map: {
          input: '$arr',
          as: 'e',
          in: {
            atan2: { $atan2: ['$$e', '$$e'] },
            toInt: { $toInt: ['$$e'] },
            type: { $type: [{ $toString: '$$e' }] },
            converted: { $convert: { input: '$$e', to: 'string', onError: '$$e' } },
            got: {
              $getField: {
                field: { $toString: '$$e' },
                input: { $literal: { 1: 'one', 2: 'two' } },
              },
            },
            set: { $setField: { field: 'k', input: { $literal: {} }, value: '$$e' } },
            merged: { $mergeObjects: [{ k: '$$e' }, { $literal: { j: 1 } }] },
          },
        },
      },
      sorted: {
        $let: { vars: { n: 0 }, in: { $isNumber: ['$$n'] } },
      },
    },
  },
]);

// Every binder, nested in every nested-pipeline stage and at the top.
for (const [binderName, binder] of Object.entries(BINDERS)) {
  const inner = [{ $project: { _id: 1, r: binder } }];
  for (const [wrapperName, wrap] of Object.entries(WRAPPERS)) {
    valid(`binder/${binderName}/in-${wrapperName}`, wrap(inner));
  }
  // $merge: the whenMatched pipeline runs against the matching document of the target.
  valid(
    `binder/${binderName}/in-merge`,
    [
      SORT_ID,
      { $project: { _id: 1 } },
      {
        $merge: {
          into: OTHER,
          on: '_id',
          whenMatched: [{ $addFields: { r: binder } }],
          whenNotMatched: 'insert',
        },
      },
    ],
    { readback: true }
  );
}

// $lookup's let binds a name for its pipeline, at the top and nested in the other stages.
valid('binder/lookup-let/in-top', [SORT_ID, LOOKUP_LET, { $project: { _id: 1, joined: 1 } }]);
valid('binder/lookup-let/in-lookup', [
  SORT_ID,
  { $project: { _id: 1, k: 1 } },
  {
    $lookup: {
      from: OTHER,
      pipeline: [SORT_ID, LOOKUP_LET, { $project: { _id: 1, joined: 1 } }],
      as: 'j',
    },
  },
]);
valid('binder/lookup-let/in-facet', [
  { $facet: { f: [SORT_ID, LOOKUP_LET, { $project: { _id: 1, joined: 1 } }] } },
]);
valid('binder/lookup-let/in-unionWith', [
  SORT_ID,
  { $project: { _id: 1 } },
  {
    $unionWith: {
      coll: OTHER,
      pipeline: [SORT_ID, LOOKUP_LET, { $project: { _id: 1, joined: 1 } }],
    },
  },
  { $sort: { _id: 1, joined: 1 } },
]);

// Filters (MAN-87): valid input that the filter walk visits and must accept, run through the
// entry points that prepare a filter. Each is a form the server accepts.
function filterRow(id: string, operand: unknown, entry: EntryPoint = 'find'): void {
  rows.push({ id: `filter/${id}`, entry, operand, kind: 'valid' });
}
const REGEX = (pattern: string, options = ''): unknown => ({
  $regularExpression: { pattern, options },
});
filterRow('operators-and-comment', {
  $or: [{ a: { $gte: 1, $lt: 5 } }, { s: { $regex: 'D', $options: 'i' } }],
  $comment: { anything: [1, 2] },
});
filterRow('eq-and-ne-with-regex', { $and: [{ s: { $eq: REGEX('abc') } }, { b: { $ne: 5 } }] });
filterRow('in-with-regex-null-and-documents', {
  a: { $in: [1, null, REGEX('^x'), { p: 1 }] },
});
filterRow('nin', { a: { $nin: [1, 99] } });
filterRow('not-operators-and-regex', {
  $and: [{ a: { $not: { $gt: 3 } } }, { s: { $not: REGEX('^z') } }],
});
filterRow('nor-with-nested-and', { $nor: [{ $and: [{ a: 1 }, { b: 2 }] }, { a: 99 }] });
filterRow('elemMatch-range-on-scalars', { arr: { $elemMatch: { $gt: 1, $lt: 3 } } });
filterRow('elemMatch-regex-with-options', {
  tags: { $elemMatch: { $regex: 'X', $options: 'i' } },
});
filterRow('all-values-and-elemMatch', {
  $and: [{ arr: { $all: [1, 2] } }, { arr: { $all: [{ $elemMatch: { $gte: 3 } }] } }],
});
filterRow('type-mod-size-bits', {
  $and: [
    { a: { $type: ['int', 'double'] } },
    { a: { $mod: [2, 0] } },
    { arr: { $size: 2 } },
    { a: { $bitsAnySet: [2] } },
  ],
});
filterRow('exists-and-dotted-path', {
  $and: [{ a: { $exists: true } }, { 'o.p': { $gt: 1 } }, { missing: { $exists: false } }],
});
filterRow('jsonSchema', {
  $jsonSchema: {
    bsonType: 'object',
    required: ['a'],
    properties: { a: { bsonType: ['int', 'double'] }, s: { type: 'string' } },
    additionalProperties: true,
    anyOf: [{ required: ['b'] }, { required: ['tags'] }],
  },
});
filterRow(
  'countDocuments-same-forms',
  { a: { $in: [1, 4] }, s: { $regex: 'a', $options: 'i' } },
  'countDocuments'
);
filterRow('distinct-same-forms', { $or: [{ a: 1 }, { b: { $in: [2] } }] }, 'distinct');
filterRow('deleteMany-no-match', { a: { $in: [99] }, $comment: 'none' }, 'deleteMany');
filterRow('updateMany-no-match', { $nor: [{ a: { $exists: true } }] }, 'updateMany');
filterRow('pull-operators', { $gt: 3 }, 'pull');
filterRow('arrayFilters-operators', [{ e: { $gte: 2 } }], 'arrayFilters');
filterRow('listCollections-name', { name: { $in: ['x'] }, type: 'collection' }, 'listCollections');

// Lazy: not an error until (and unless) a document reaches it. Run where none can.
const NO_DOCUMENTS: readonly CollectionState[] = ['absent', 'empty'];
function lazy(id: string, operand: unknown): void {
  rows.push({ id, entry: 'aggregate', operand, kind: 'lazy', states: NO_DOCUMENTS });
}
// A field-dependent divisor: `$a` may be zero, so the server only knows per document.
lazy('lazy/divide-by-field', [{ $project: { x: { $divide: [1, '$a'] } } }]);
lazy('lazy/divide-numerator-field-by-zero', [{ $project: { x: { $divide: ['$a', 0] } } }]);
// A zero or non-positive operand is only known per document, so it is not a parse error.
lazy('lazy/mod-by-field-zero', [{ $project: { x: { $mod: ['$a', 0] } } }]);
lazy('lazy/ln-of-field', [{ $project: { x: { $ln: '$a' } } }]);
lazy('lazy/sqrt-of-field', [{ $project: { x: { $sqrt: '$a' } } }]);
lazy('lazy/log-base-field', [{ $project: { x: { $log: ['$a', '$b'] } } }]);
lazy('lazy/pow-of-fields', [{ $project: { x: { $pow: ['$a', '$b'] } } }]);
lazy('lazy/round-precision-field', [{ $project: { x: { $round: ['$a', '$b'] } } }]);
lazy('lazy/trunc-precision-field', [{ $project: { x: { $trunc: ['$a', '$b'] } } }]);
lazy('lazy/add-of-field-and-string', [{ $project: { x: { $add: ['$a', '$s'] } } }]);
// Family 4b: the type of a value is only known per document, so a field of the wrong type is
// not a parse error.
lazy('lazy/toUpper-of-array-field', [{ $project: { x: { $toUpper: '$arr' } } }]);
lazy('lazy/strLenCP-of-number-field', [{ $project: { x: { $strLenCP: '$a' } } }]);
lazy('lazy/strLenBytes-of-number-field', [{ $project: { x: { $strLenBytes: '$a' } } }]);
lazy('lazy/concat-number-field', [{ $project: { x: { $concat: ['$s', '$a'] } } }]);
lazy('lazy/split-number-field', [{ $project: { x: { $split: ['$a', '$s'] } } }]);
lazy('lazy/indexOfCP-number-field', [{ $project: { x: { $indexOfCP: ['$a', '$s'] } } }]);
lazy('lazy/trim-input-number-field', [{ $project: { x: { $trim: { input: '$a' } } } }]);
lazy('lazy/trim-chars-number-field', [
  { $project: { x: { $trim: { input: '$s', chars: '$a' } } } },
]);
lazy('lazy/regexMatch-regex-number-field', [
  { $project: { x: { $regexMatch: { input: '$s', regex: '$a' } } } },
]);
lazy('lazy/regexMatch-regex-field', [
  { $project: { x: { $regexMatch: { input: '$s', regex: '$k' } } } },
]);
lazy('lazy/regexFind-options-number-field', [
  { $project: { x: { $regexFind: { input: '$s', regex: 'a', options: '$a' } } } },
]);
lazy('lazy/replaceOne-find-number-field', [
  { $project: { x: { $replaceOne: { input: '$s', find: '$a', replacement: 'x' } } } },
]);
lazy('lazy/replaceAll-replacement-number-field', [
  { $project: { x: { $replaceAll: { input: '$s', find: 'a', replacement: '$a' } } } },
]);
// Family 4c: the type of a value is only known per document, so a field of the wrong type is
// not a parse error; nor is a value-dependent range (`n`, a step, an index).
lazy('lazy/size-of-number-field', [{ $project: { x: { $size: '$a' } } }]);
lazy('lazy/arrayElemAt-of-number-field', [{ $project: { x: { $arrayElemAt: ['$a', 0] } } }]);
lazy('lazy/arrayElemAt-index-string-field', [
  { $project: { x: { $arrayElemAt: ['$arr', '$s'] } } },
]);
lazy('lazy/slice-of-number-field', [{ $project: { x: { $slice: ['$a', 1] } } }]);
lazy('lazy/slice-count-zero-field', [{ $project: { x: { $slice: ['$arr', 0, '$a'] } } }]);
lazy('lazy/concatArrays-number-field', [{ $project: { x: { $concatArrays: ['$arr', '$a'] } } }]);
lazy('lazy/in-second-number-field', [{ $project: { x: { $in: ['$a', '$b'] } } }]);
lazy('lazy/first-of-number-field', [{ $project: { x: { $first: '$a' } } }]);
lazy('lazy/indexOfArray-start-negative-field', [
  { $project: { x: { $indexOfArray: ['$arr', 1, '$a'] } } },
]);
lazy('lazy/range-step-zero-field', [
  { $project: { x: { $range: [0, 5, { $subtract: ['$a', '$a'] }] } } },
]);
lazy('lazy/range-start-string-field', [{ $project: { x: { $range: ['$s', 5] } } }]);
lazy('lazy/reverseArray-of-number-field', [{ $project: { x: { $reverseArray: '$a' } } }]);
lazy('lazy/arrayToObject-of-number-field', [{ $project: { x: { $arrayToObject: '$a' } } }]);
lazy('lazy/arrayToObject-pair-of-numbers-field', [
  { $project: { x: { $arrayToObject: [[['$a', '$b']]] } } },
]);
lazy('lazy/objectToArray-of-number-field', [{ $project: { x: { $objectToArray: '$a' } } }]);
lazy('lazy/setUnion-number-field', [{ $project: { x: { $setUnion: ['$arr', '$a'] } } }]);
lazy('lazy/setIntersection-number-field', [
  { $project: { x: { $setIntersection: ['$arr', '$a'] } } },
]);
lazy('lazy/setDifference-number-field', [{ $project: { x: { $setDifference: ['$arr', '$a'] } } }]);
lazy('lazy/setEquals-number-field', [{ $project: { x: { $setEquals: ['$arr', '$a'] } } }]);
lazy('lazy/setIsSubset-number-field', [{ $project: { x: { $setIsSubset: ['$arr', '$a'] } } }]);
lazy('lazy/allElementsTrue-number-field', [{ $project: { x: { $allElementsTrue: '$a' } } }]);
lazy('lazy/anyElementTrue-number-field', [{ $project: { x: { $anyElementTrue: '$a' } } }]);
lazy('lazy/zip-input-number-field', [{ $project: { x: { $zip: { inputs: ['$arr', '$a'] } } } }]);
lazy('lazy/sortArray-input-number-field', [
  { $project: { x: { $sortArray: { input: '$a', sortBy: 1 } } } },
]);
lazy('lazy/firstN-n-zero-field', [
  { $project: { x: { $firstN: { n: { $subtract: ['$a', '$a'] }, input: '$arr' } } } },
]);
lazy('lazy/firstN-input-number-field', [{ $project: { x: { $firstN: { n: 1, input: '$a' } } } }]);
lazy('lazy/lastN-n-string-field', [{ $project: { x: { $lastN: { n: '$s', input: '$arr' } } } }]);
lazy('lazy/minN-n-fraction-field', [
  { $project: { x: { $minN: { n: { $divide: ['$a', 2] }, input: '$arr' } } } },
]);
lazy('lazy/maxN-input-number-field', [{ $project: { x: { $maxN: { n: 1, input: '$a' } } } }]);
// Family 4d: the type of a value (a date, `amount`, a part, a unit, a format) is only known per
// document, so a field of the wrong type is not a parse error.
lazy('lazy/year-of-string-field', [{ $project: { x: { $year: '$s' } } }]);
lazy('lazy/year-named-of-string-field', [{ $project: { x: { $year: { date: '$s' } } } }]);
lazy('lazy/isoWeek-of-number-field', [{ $project: { x: { $isoWeek: ['$a'] } } }]);
lazy('lazy/dateAdd-start-date-string-field', [
  { $project: { x: { $dateAdd: { startDate: '$s', unit: 'day', amount: 1 } } } },
]);
lazy('lazy/dateAdd-unit-field', [
  { $project: { x: { $dateAdd: { startDate: '$d', unit: '$s', amount: 1 } } } },
]);
lazy('lazy/dateSubtract-amount-string-field', [
  { $project: { x: { $dateSubtract: { startDate: '$d', unit: 'day', amount: '$s' } } } },
]);
lazy('lazy/dateDiff-end-date-number-field', [
  { $project: { x: { $dateDiff: { startDate: '$d', endDate: '$a', unit: 'day' } } } },
]);
lazy('lazy/dateDiff-start-of-week-field', [
  {
    $project: {
      x: { $dateDiff: { startDate: '$d', endDate: '$d', unit: 'week', startOfWeek: '$s' } },
    },
  },
]);
lazy('lazy/dateFromParts-year-string-field', [
  { $project: { x: { $dateFromParts: { year: '$s' } } } },
]);
lazy('lazy/dateFromParts-month-out-of-range-field', [
  { $project: { x: { $dateFromParts: { year: 2020, month: { $multiply: ['$a', 100000] } } } } },
]);
lazy('lazy/dateToParts-date-number-field', [{ $project: { x: { $dateToParts: { date: '$a' } } } }]);
lazy('lazy/dateToParts-iso8601-number-field', [
  { $project: { x: { $dateToParts: { date: '$d', iso8601: '$a' } } } },
]);
lazy('lazy/dateFromString-date-string-number-field', [
  { $project: { x: { $dateFromString: { dateString: '$a' } } } },
]);
lazy('lazy/dateToString-format-number-field', [
  { $project: { x: { $dateToString: { date: '$d', format: '$a' } } } },
]);
lazy('lazy/dateToString-format-bad-specifier-field', [
  { $project: { x: { $dateToString: { date: '$d', format: { $concat: ['%', '$s'] } } } } },
]);
// Family 4e: the type or range of a value is only known per document, and `$convert`'s `to` and
// `$getField`'s `field` are read per document too.
lazy('lazy/sin-of-string-field', [{ $project: { x: { $sin: '$s' } } }]);
lazy('lazy/asin-out-of-range-field', [{ $project: { x: { $asin: { $add: ['$a', 5] } } } }]);
lazy('lazy/acosh-below-one-field', [{ $project: { x: { $acosh: { $subtract: ['$a', 5] } } } }]);
lazy('lazy/atan2-string-field', [{ $project: { x: { $atan2: ['$a', '$s'] } } }]);
lazy('lazy/toInt-of-string-field', [{ $project: { x: { $toInt: '$s' } } }]);
lazy('lazy/toDouble-of-string-field', [{ $project: { x: { $toDouble: '$s' } } }]);
lazy('lazy/toObjectId-of-string-field', [{ $project: { x: { $toObjectId: '$s' } } }]);
lazy('lazy/toDate-of-string-field', [{ $project: { x: { $toDate: '$s' } } }]);
lazy('lazy/toLong-of-object-field', [{ $project: { x: { $toLong: '$o' } } }]);
lazy('lazy/convert-to-field', [{ $project: { x: { $convert: { input: '$a', to: '$s' } } } }]);
lazy('lazy/convert-to-unknown-name-field-input', [
  { $project: { x: { $convert: { input: '$a', to: 'bogus' } } } },
]);
lazy('lazy/convert-to-number-out-of-range', [
  { $project: { x: { $convert: { input: '$a', to: 99 } } } },
]);
lazy('lazy/convert-to-object-field-input', [
  { $project: { x: { $convert: { input: '$a', to: { type: 'int' } } } } },
]);
lazy('lazy/getField-field-number-field', [
  { $project: { x: { $getField: { field: '$a', input: '$$ROOT' } } } },
]);
lazy('lazy/getField-field-number-constant', [
  { $project: { x: { $getField: { field: 1, input: '$$ROOT' } } } },
]);
lazy('lazy/setField-input-number-field', [
  { $project: { x: { $setField: { field: 'a', input: '$a', value: 1 } } } },
]);
lazy('lazy/mergeObjects-number-field', [{ $project: { x: { $mergeObjects: '$a' } } }]);
lazy('lazy/mergeObjects-string-field-in-list', [
  { $project: { x: { $mergeObjects: ['$o', '$s'] } } },
]);
lazy('lazy/literal-hides-operator', [{ $project: { x: { $literal: { $arrayElemAt: [[1]] } } } }]);
lazy('lazy/literal-hides-variable', [{ $project: { x: { $literal: '$$no' } } }]);
lazy('lazy/literal-hides-filter', [{ $project: { x: { $literal: { a: { $in: 1 } } } } }]);

// Family 4f: accumulators (MAN-94). Valid in `$group`, in window functions, in `$bucket` and
// `$bucketAuto` `output`, and as expressions; the arguments the new parse must still accept.
valid('accumulators/group-every-accumulator', [
  {
    $group: {
      _id: '$b',
      sum: { $sum: '$a' },
      sumOne: { $sum: 1 },
      sumExpr: { $sum: { $ifNull: ['$a', 1] } },
      avg: { $avg: '$a' },
      min: { $min: '$a' },
      max: { $max: '$a' },
      first: { $first: '$a' },
      last: { $last: '$a' },
      push: { $push: '$a' },
      pushObject: { $push: { a: '$a', n: { $ifNull: ['$a', 1] }, b: '$$CURRENT.b' } },
      pushLiteral: { $push: { $literal: { $x: 1 } } },
      pushRoot: { $push: '$$ROOT' },
      set: { $addToSet: '$b' },
      count: { $count: {} },
      sdPop: { $stdDevPop: '$a' },
      sdSamp: { $stdDevSamp: '$a' },
      merged: { $mergeObjects: '$o' },
      sumArray: { $sum: '$arr' },
    },
  },
  SORT_ID,
]);
valid('accumulators/group-id-forms', [
  {
    $group: {
      _id: { k: '$k', n: { $ifNull: ['$a', 1] }, now: { $literal: '$$no' } },
      c: { $sum: 1 },
    },
  },
  { $sort: { c: 1, '_id.k': 1 } },
]);
valid('accumulators/group-count-only', [{ $group: { _id: null, n: { $count: {} } } }]);
valid('accumulators/group-no-accumulators', [{ $group: { _id: '$k' } }, SORT_ID]);
valid('accumulators/group-in-untaken-branch', [
  {
    $group: {
      _id: { $cond: [true, 1, { $sum: ['$a'] }] },
      n: { $sum: { $cond: [true, 1, { $sum: '$a' }] } },
    },
  },
]);
valid('accumulators/expression-forms', [
  SORT_ID,
  {
    $project: {
      _id: 0,
      list: { $sum: ['$a', '$b'] },
      one: { $sum: '$a' },
      array: { $avg: '$arr' },
      listOfArray: { $sum: [['$a', '$b']] },
      emptyList: { $sum: [] },
      min: { $min: ['$a', '$b'] },
      max: { $max: '$arr' },
      sdPop: { $stdDevPop: '$arr' },
      sdSamp: { $stdDevSamp: ['$arr'] },
      object: { $sum: { a: 1 } },
      untaken: { $cond: [true, 1, { $avg: ['$a', '$b'] }] },
    },
  },
]);
valid('accumulators/window-functions', [
  {
    $setWindowFields: {
      partitionBy: '$k',
      sortBy: { a: 1 },
      output: {
        sum: { $sum: '$a', window: { documents: ['unbounded', 'current'] } },
        sumList: { $sum: ['$a', '$b'], window: { documents: ['unbounded', 'current'] } },
        avg: { $avg: '$a', window: { documents: ['unbounded', 'current'] } },
        min: { $min: '$a' },
        max: { $max: '$arr' },
        first: { $first: '$a', window: { documents: ['unbounded', 'current'] } },
        last: { $last: '$a', window: { documents: ['unbounded', 'current'] } },
        push: { $push: { a: '$a' }, window: { documents: ['unbounded', 'current'] } },
        set: { $addToSet: '$b', window: { documents: ['unbounded', 'current'] } },
        count: { $count: {}, window: { documents: ['unbounded', 'current'] } },
        sdPop: { $stdDevPop: '$a', window: { documents: ['unbounded', 'current'] } },
        sdSamp: { $stdDevSamp: '$a', window: { documents: ['unbounded', 'current'] } },
      },
    },
  },
  SORT_ID,
]);
valid('accumulators/bucket-output', [
  {
    $bucket: {
      groupBy: '$a',
      boundaries: [0, 3, 10],
      default: 'other',
      output: { n: { $sum: 1 }, total: { $sum: '$a' }, c: { $count: {} }, all: { $push: '$a' } },
    },
  },
]);
valid('accumulators/bucketAuto-output', [
  {
    $bucketAuto: {
      groupBy: '$a',
      buckets: 1,
      output: { n: { $sum: 1 }, total: { $sum: '$a' }, all: { $push: '$a' } },
    },
  },
]);
valid('accumulators/group-in-facet', [
  { $facet: { f: [{ $group: { _id: null, n: { $sum: 1 }, all: { $push: '$a' } } }] } },
]);
valid('accumulators/group-in-unionWith', [
  { $unionWith: { coll: OTHER, pipeline: [{ $group: { _id: null, t: { $sum: '$v' } } }] } },
  SORT_ID,
]);
// A `$lookup` `let` value is substituted into the sub-pipeline as data before it runs; the
// sub-pipeline's `$group` is parsed, never walked, so the value is not read as an expression.
valid('accumulators/group-in-lookup-with-let', [
  {
    $lookup: {
      from: OTHER,
      let: { kv: '$k' },
      pipeline: [
        { $match: { $expr: { $eq: ['$k', '$$kv'] } } },
        { $group: { _id: '$$kv', total: { $sum: '$v' }, keys: { $push: '$$kv' } } },
      ],
      as: 'joined',
    },
  },
  SORT_ID,
]);

// Stage preparation (MAN-95): every stage the command now parses before it runs, in a valid
// form, at the top and nested in each nested-pipeline stage. The walk reads branches nobody
// evaluated before, so these are the likeliest input for it to refuse wrongly.
const STAGE_FORMS: Record<string, unknown[]> = {
  'match-expr': [{ $match: { $expr: { $gte: [{ $ifNull: ['$a', '$v'] }, 0] } } }],
  'match-filter': [{ $match: { $or: [{ a: { $in: [1, 4] } }, { v: { $in: [10] } }] } }],
  sort: [{ $sort: { a: -1, v: 1, _id: 1 } }],
  'limit-skip': [SORT_ID, { $skip: 0 }, { $limit: 5 }],
  count: [{ $count: 'n' }],
  unwind: [
    SORT_ID,
    { $unwind: { path: '$arr', preserveNullAndEmptyArrays: true, includeArrayIndex: 'i' } },
  ],
  replaceRoot: [
    SORT_ID,
    { $replaceRoot: { newRoot: { id: '$_id', word: { $literal: '$$nope' } } } },
  ],
  replaceWith: [
    SORT_ID,
    { $replaceWith: { $mergeObjects: [{ _id: '$_id' }, { z: { $literal: 1 } }] } },
  ],
  unset: [{ $unset: ['a', 'arr'] }],
  sortByCount: [{ $sortByCount: { $ifNull: ['$k', 'none'] } }, { $sort: { _id: 1 } }],
  'redact-descend': [
    SORT_ID,
    { $redact: { $cond: [{ $gte: [{ $ifNull: ['$a', 0] }, 0] }, '$$DESCEND', '$$PRUNE'] } },
  ],
  'redact-keep': [SORT_ID, { $redact: { $cond: [{ $eq: ['$k', 'k1'] }, '$$KEEP', '$$PRUNE'] } }],
  bucket: [
    {
      $bucket: {
        groupBy: { $ifNull: ['$a', '$v'] },
        boundaries: [0, 5, 100],
        default: 'other',
        output: { n: { $sum: 1 } },
      },
    },
  ],
  bucketAuto: [
    {
      $bucketAuto: { groupBy: { $ifNull: ['$a', '$v'] }, buckets: 1, output: { n: { $sum: 1 } } },
    },
  ],
  densify: [{ $densify: { field: 'b', range: { step: 1, bounds: 'full' } } }, SORT_ID],
  fill: [
    SORT_ID,
    {
      $fill: {
        sortBy: { _id: 1 },
        output: { k: { method: 'locf' }, w: { value: { $add: [1, 2] } } },
      },
    },
  ],
  setWindowFields: [
    {
      $setWindowFields: {
        partitionBy: { $ifNull: ['$k', 'x'] },
        sortBy: { _id: 1 },
        output: {
          total: {
            $sum: { $ifNull: ['$a', '$v'] },
            window: { documents: ['unbounded', 'current'] },
          },
          prev: { $shift: { output: '$_id', by: -1, default: 0 } },
        },
      },
    },
    SORT_ID,
  ],
  graphLookup: [
    SORT_ID,
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$k',
        connectFromField: 'k',
        connectToField: 'k',
        as: 'g',
        maxDepth: 0,
        restrictSearchWithMatch: { v: { $gte: 0 } },
      },
    },
  ],
};
for (const [form, stages] of Object.entries(STAGE_FORMS)) {
  for (const [where, wrap] of Object.entries(WRAPPERS)) {
    valid(`stage/${form}/${where}`, wrap(stages));
  }
}

// A `$lookup` `let` name stays in scope in every pipeline nested in the lookup's own, and
// `$$DESCEND` exists in a nested `$redact` (the server accepts all of these).
const LET_USE = { $set: { seen: '$$kv' } };
const LET_LOOKUP = (inner: unknown[]): unknown[] => [
  SORT_ID,
  { $lookup: { from: OTHER, let: { kv: '$k' }, pipeline: [SORT_ID, ...inner], as: 'j' } },
];
valid(
  'scope/lookup-let-in-nested-lookup',
  LET_LOOKUP([{ $lookup: { from: OTHER, pipeline: [SORT_ID, LET_USE], as: 'k' } }])
);
valid('scope/lookup-let-in-nested-facet', LET_LOOKUP([{ $facet: { f: [SORT_ID, LET_USE] } }]));
valid(
  'scope/lookup-let-in-nested-unionWith',
  LET_LOOKUP([
    { $unionWith: { coll: OTHER, pipeline: [SORT_ID, LET_USE] } },
    { $sort: { _id: 1, seen: 1 } },
  ])
);
valid(
  'scope/lookup-let-in-nested-lookup-let',
  LET_LOOKUP([
    {
      $lookup: {
        from: OTHER,
        let: { inner: '$$kv' },
        pipeline: [SORT_ID, { $set: { seen: '$$inner' } }],
        as: 'k',
      },
    },
  ])
);
valid(
  'scope/lookup-let-in-match-expr-of-facet',
  LET_LOOKUP([{ $facet: { f: [{ $match: { $expr: { $eq: ['$k', '$$kv'] } } }] } }])
);
valid('scope/lookup-redact-descend', LET_LOOKUP([{ $redact: '$$DESCEND' }]));
valid('scope/lookup-documents', [
  SORT_ID,
  { $project: { _id: 1 } },
  { $lookup: { pipeline: [{ $documents: [{ x: 1 }, { x: 2 }] }, { $set: { y: '$x' } }], as: 'j' } },
]);

export const VALID_ROWS: readonly ValidRow[] = rows;
