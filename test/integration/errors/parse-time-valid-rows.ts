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
lazy('lazy/literal-hides-operator', [{ $project: { x: { $literal: { $arrayElemAt: [[1]] } } } }]);
lazy('lazy/literal-hides-variable', [{ $project: { x: { $literal: '$$no' } } }]);
lazy('lazy/literal-hides-filter', [{ $project: { x: { $literal: { a: { $in: 1 } } } } }]);

export const VALID_ROWS: readonly ValidRow[] = rows;
