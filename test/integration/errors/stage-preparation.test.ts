/**
 * MAN-95: every stage of an aggregate command, and every pipeline nested in one, is parsed
 * once, before any stage runs.
 *
 * The oracle table (`parse-time-oracle-rows.ts`) holds the error shapes, row by row, on four
 * collection states. This file holds what a row cannot say:
 *
 *   - which error comes first when a command has several (the envelope errors, then each
 *     stage in order; a nested pipeline's own shape before any of its stages' arguments);
 *   - that a nested pipeline is refused when its outer input is empty, and when it is not;
 *   - that a valid pipeline is not refused when the walk visits a branch that never runs;
 *   - MangoDB only: a `$lookup` over 1,000 outer documents prepares its inner pipeline, and
 *     its inner filter, once (the cost witness), and so do `$facet` and `$unionWith`.
 *
 * Set MONGODB_URI to run the first three against MongoDB.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
  type TestCollection,
  type Document,
} from '../../test-harness.ts';
import { filterWalkCount } from '../../../src/query-matcher.ts';
import { pipelineWalkCount } from '../../../src/aggregation/cursor.ts';

const IN_BAD = { a: { $in: 1 } };
const NOT_ARRAY = '$in needs an array';

describe(`Stage preparation (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let counter = 0;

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

  const names = new WeakMap<object, string>();

  async function fresh(docs: Document[] = []): Promise<TestCollection<Document>> {
    const name = `stage_prep_${counter++}`;
    const coll = client.db(dbName).collection(name);
    names.set(coll, name);
    if (docs.length > 0) await coll.insertMany(docs);
    return coll;
  }

  /** The name a collection from `fresh` was created under, for `from` and `coll`. */
  const nameOf = (coll: TestCollection<Document>): string => names.get(coll)!;

  const thousand = (): Document[] => Array.from({ length: 1000 }, (_, i) => ({ _id: i, a: i }));

  async function codeOf(coll: TestCollection<Document>, pipeline: Document[]): Promise<unknown> {
    try {
      await coll.aggregate(pipeline).toArray();
      return 'ok';
    } catch (error) {
      return (error as { code?: unknown }).code;
    }
  }

  describe('which error comes first', () => {
    it('the envelope errors precede any stage argument, in stage order', async () => {
      const coll = await fresh();
      // 40323 (a stage with two fields) is read before the bad `$sort` that precedes it.
      assert.strictEqual(
        await codeOf(coll, [{ $sort: { a: 'x' } }, { $match: {}, $limit: 1 }]),
        40323
      );
      // 40324 (an unknown stage) is read before the bad `$match` that precedes it.
      assert.strictEqual(await codeOf(coll, [{ $match: IN_BAD }, { $nope: 1 }]), 40324);
    });

    // The server parses each stage's arguments first and applies the placement rules after:
    // `[{$out}, {$match: <bad>}]` is the filter's error there. MangoDB has always read the
    // placement rules first, with the other envelope checks, and this piece leaves that order
    // alone (MAN-95 asks for envelope precedence unchanged); the difference is reported to
    // close-out, so this pins today's order on MangoDB only.
    it(
      'MangoDB: placement errors (40601, 40602) still come before any stage argument',
      { skip: isMongoDBMode() },
      async () => {
        const coll = await fresh();
        assert.strictEqual(await codeOf(coll, [{ $out: 'x_out' }, { $match: IN_BAD }]), 40601);
        assert.strictEqual(await codeOf(coll, [{ $match: IN_BAD }, { $documents: [] }]), 40602);
        assert.strictEqual(
          await codeOf(coll, [{ $sort: { a: 'x' } }, { $out: 'x_out' }, { $match: {} }]),
          40601
        );
      }
    );

    it('the stages are parsed in order: the first bad one is the error', async () => {
      const coll = await fresh();
      assert.strictEqual(
        await codeOf(coll, [{ $match: IN_BAD }, { $project: { x: { $nope: 1 } } }]),
        2
      );
      assert.strictEqual(
        await codeOf(coll, [{ $project: { x: { $nope: 1 } } }, { $match: IN_BAD }]),
        31325
      );
      assert.strictEqual(await codeOf(coll, [{ $sort: { a: 'x' } }, { $limit: 'x' }]), 15974);
      assert.strictEqual(await codeOf(coll, [{ $limit: 'x' }, { $sort: { a: 'x' } }]), 5107201);
    });

    it('a nested pipeline is read whole before its first stage: a stage name comes first', async () => {
      const coll = await fresh();
      const other = await fresh([{ _id: 1, a: 1 }]);
      assert.strictEqual(
        await codeOf(coll, [
          {
            $lookup: { from: nameOf(other), pipeline: [{ $match: IN_BAD }, { $nope: 1 }], as: 'j' },
          },
        ]),
        40324
      );
    });

    it('a nested bad stage comes before a later top-level stage', async () => {
      const coll = await fresh();
      const other = await fresh([{ _id: 1, a: 1 }]);
      assert.strictEqual(
        await codeOf(coll, [
          { $lookup: { from: nameOf(other), pipeline: [{ $match: IN_BAD }], as: 'j' } },
          { $sort: { a: 'x' } },
        ]),
        2
      );
    });
  });

  describe('a nested pipeline is parsed whether or not a document reaches it', () => {
    it('refuses a bad filter with an empty outer input, and with a populated one', async () => {
      const other = await fresh([{ _id: 1, a: 1 }]);
      const pipeline = [
        { $lookup: { from: nameOf(other), pipeline: [{ $match: IN_BAD }], as: 'j' } },
      ];
      for (const docs of [[], [{ _id: 1, a: 1 }]]) {
        const coll = await fresh(docs);
        await assert.rejects(() => coll.aggregate(pipeline).toArray(), {
          message: NOT_ARRAY,
          code: 2,
        });
      }
    });

    it('refuses a bad filter in a $facet whose input is empty', async () => {
      const coll = await fresh();
      await assert.rejects(
        () => coll.aggregate([{ $facet: { f: [{ $match: IN_BAD }] } }]).toArray(),
        { message: NOT_ARRAY, code: 2 }
      );
    });

    it('gives an error in a nested stage that stage’s prefix, not the outer stage’s', async () => {
      const coll = await fresh();
      const other = await fresh([{ _id: 1, a: 1 }]);
      await assert.rejects(
        () =>
          coll
            .aggregate([
              {
                $lookup: {
                  from: nameOf(other),
                  pipeline: [{ $set: { a: '$$nope' } }],
                  as: 'j',
                },
              },
            ])
            .toArray(),
        { message: 'Invalid $set :: caused by :: Use of undefined variable: nope', code: 17276 }
      );
      await assert.rejects(
        () =>
          coll
            .aggregate([
              {
                $lookup: {
                  from: nameOf(other),
                  pipeline: [{ $match: { $expr: '$$nope' } }],
                  as: 'j',
                },
              },
            ])
            .toArray(),
        { message: 'Use of undefined variable: nope', code: 17276 }
      );
    });
  });

  describe('scope', () => {
    it('a $lookup let name is visible in every pipeline nested in its own', async () => {
      const coll = await fresh([{ _id: 1, k: 'k1' }]);
      const other = nameOf(coll);
      const use = { $set: { seen: '$$kv' } };
      const nested = [
        { $lookup: { from: other, pipeline: [use], as: 'n' } },
        { $facet: { f: [use] } },
        { $unionWith: { coll: other, pipeline: [use] } },
      ];
      for (const stage of nested) {
        const result = await coll
          .aggregate([{ $lookup: { from: other, let: { kv: '$k' }, pipeline: [stage], as: 'j' } }])
          .toArray();
        assert.strictEqual(result.length, 1);
      }
    });

    it('a name that is not bound is undefined, and so is one bound by a sibling stage', async () => {
      const coll = await fresh();
      const other = nameOf(coll);
      await assert.rejects(
        () =>
          coll
            .aggregate([
              {
                $lookup: {
                  from: other,
                  let: { x: '$a' },
                  pipeline: [{ $set: { s: '$$y' } }],
                  as: 'j',
                },
              },
            ])
            .toArray(),
        { code: 17276 }
      );
      // `let` of the first lookup does not reach the second.
      await assert.rejects(
        () =>
          coll
            .aggregate([
              { $lookup: { from: other, let: { x: '$a' }, pipeline: [], as: 'j' } },
              { $lookup: { from: other, pipeline: [{ $set: { s: '$$x' } }], as: 'k' } },
            ])
            .toArray(),
        { code: 17276 }
      );
    });

    it('$$DESCEND exists in $redact and nowhere else', async () => {
      const coll = await fresh([{ _id: 1, a: 1 }]);
      assert.deepStrictEqual(await coll.aggregate([{ $redact: '$$DESCEND' }]).toArray(), [
        { _id: 1, a: 1 },
      ]);
      await assert.rejects(() => coll.aggregate([{ $set: { a: '$$DESCEND' } }]).toArray(), {
        code: 17276,
      });
    });
  });

  // The cost witness reads the walk counters, which only MangoDB has.
  describe('walk count (MangoDB)', { skip: isMongoDBMode() }, () => {
    async function walks(
      fn: () => Promise<unknown>
    ): Promise<{ pipelines: number; filters: number }> {
      const pipelines = pipelineWalkCount();
      const filters = filterWalkCount();
      await fn();
      return { pipelines: pipelineWalkCount() - pipelines, filters: filterWalkCount() - filters };
    }

    it('a $lookup over 1,000 outer documents prepares its inner pipeline once', async () => {
      const outer = await fresh(thousand());
      const inner = await fresh([{ _id: 1, a: 1 }]);
      const counts = await walks(() =>
        outer
          .aggregate([
            {
              $lookup: {
                from: nameOf(inner),
                let: { v: '$a' },
                pipeline: [{ $match: { $expr: { $gte: ['$a', 0] } } }, { $set: { x: '$$v' } }],
                as: 'j',
              },
            },
          ])
          .toArray()
      );
      // The command's pipeline and the one nested in it. The filters: the inner `$match`'s,
      // once, and the `find({})` that reads the foreign collection, once for the stage.
      assert.deepStrictEqual(counts, { pipelines: 2, filters: 2 });
      // None of it depends on how many outer documents run the inner pipeline.
      const small = await fresh(thousand().slice(0, 10));
      const smallCounts = await walks(() =>
        small
          .aggregate([
            {
              $lookup: {
                from: nameOf(inner),
                let: { v: '$a' },
                pipeline: [{ $match: { $expr: { $gte: ['$a', 0] } } }, { $set: { x: '$$v' } }],
                as: 'j',
              },
            },
          ])
          .toArray()
      );
      assert.deepStrictEqual(smallCounts, counts);
    });

    it('a $lookup nested two deep, in a $facet and a $unionWith, prepares each pipeline once', async () => {
      const outer = await fresh(thousand());
      const inner = await fresh([{ _id: 1, a: 1 }]);
      const from = nameOf(inner);
      const counts = await walks(() =>
        outer
          .aggregate([
            {
              $facet: {
                f: [
                  { $match: { a: { $gte: 0 } } },
                  { $lookup: { from, pipeline: [{ $match: { a: { $gte: 0 } } }], as: 'j' } },
                ],
                g: [{ $unionWith: { coll: from, pipeline: [{ $match: { a: { $gte: 0 } } }] } }],
              },
            },
          ])
          .toArray()
      );
      // The command, the two facets, the lookup's pipeline and the union's: five.
      // Filters: the three `$match` stages in them, and the two `find({})` that read the
      // foreign collections of the `$lookup` and the `$unionWith`.
      assert.deepStrictEqual(counts, { pipelines: 5, filters: 5 });
    });

    it('an aggregate without nesting prepares one pipeline however many documents it reads', async () => {
      const coll = await fresh(thousand());
      const counts = await walks(() =>
        coll.aggregate([{ $match: { a: { $gte: 0 } } }, { $sort: { a: 1 } }]).toArray()
      );
      assert.deepStrictEqual(counts, { pipelines: 1, filters: 1 });
    });
  });
});
