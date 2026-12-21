/**
 * The fuzz harness's own rules (MAN-62, finding-42432295). They run in plain `npm test`, with no
 * MongoDB: a comparison that cannot tell different results apart, or an error check that accepts
 * a filesystem error, would make every dual-target fuzz test pass having checked nothing.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { ObjectId } from 'bson';
import {
  compareResults,
  deepBsonEqual,
  hasNumericErrorCode,
  insertIntoBoth,
  testQuery,
  testUpdate,
  testAggregation,
  type FuzzContext,
} from '../fuzz/fuzz-harness.ts';
import { resolveFuzzSeed, dualTargetPolicy, dualTargetTestOptions } from '../fuzz/config.ts';

describe('compareResults', () => {
  it('is not equal when a $group output _id differs', () => {
    const r = compareResults([{ _id: 'WRONG', total: 3 }], [{ _id: 'cat-a', total: 3 }], 'x');
    assert.strictEqual(r.equal, false);
    assert.ok(r.differences.length > 0);
  });

  it('is not equal when a nested _id differs', () => {
    const r = compareResults(
      [{ name: 'a', child: { _id: 1, v: 2 } }],
      [{ name: 'a', child: { _id: 2, v: 2 } }],
      'x'
    );
    assert.strictEqual(r.equal, false);
  });

  it('is not equal when the same keys come in a different order in an embedded document', () => {
    const r = compareResults([{ doc: { a: 1, b: 2 } }], [{ doc: { b: 2, a: 1 } }], 'x');
    assert.strictEqual(r.equal, false);
  });

  it('is not equal when a top-level _id differs', () => {
    assert.strictEqual(compareResults([{ _id: 1, v: 1 }], [{ _id: 2, v: 1 }], 'x').equal, false);
  });

  it('is equal for identical results, ObjectIds and dates included', () => {
    const id = new ObjectId();
    const when = new Date(0);
    const a = [{ _id: id, when, nested: { x: [1, 2, { y: 'z' }] } }];
    const b = [
      { _id: new ObjectId(id.toHexString()), when: new Date(0), nested: { x: [1, 2, { y: 'z' }] } },
    ];
    assert.strictEqual(compareResults(a, b, 'x').equal, true);
    assert.strictEqual(deepBsonEqual({ a: 1, b: 2 }, { a: 1, b: 2 }), true);
  });
});

describe('insertIntoBoth', () => {
  it('inserts the same _id on both sides and leaves the caller documents alone', async () => {
    const seen: Record<string, unknown>[][] = [];
    const sink = {
      insertMany: async (docs: Record<string, unknown>[]) => {
        seen.push(docs);
      },
    };
    const input = [{ name: 'a' }, { _id: 'kept', name: 'b' }];
    await insertIntoBoth(sink, sink, input);
    assert.strictEqual(seen.length, 2);
    assert.deepStrictEqual(
      seen[0].map((d) => String(d._id)),
      seen[1].map((d) => String(d._id))
    );
    assert.strictEqual(seen[0][1]._id, 'kept');
    assert.ok(seen[0][0]._id instanceof ObjectId);
    assert.deepStrictEqual(input, [{ name: 'a' }, { _id: 'kept', name: 'b' }]);
  });
});

describe('numeric error codes', () => {
  const fsError = Object.assign(new Error('no such file'), { code: 'ENOENT' });
  const serverError = Object.assign(new Error('bad'), { code: 2 });

  it('hasNumericErrorCode accepts a number and refuses a string, missing code and non-errors', () => {
    assert.strictEqual(hasNumericErrorCode(serverError), true);
    assert.strictEqual(hasNumericErrorCode(fsError), false);
    assert.strictEqual(hasNumericErrorCode(new Error('x')), false);
    assert.strictEqual(hasNumericErrorCode(null), false);
    assert.strictEqual(hasNumericErrorCode(undefined), false);
  });

  /** A context whose every operation throws `err`. */
  function failingContext(err: Error): FuzzContext {
    const fail = async () => {
      throw err;
    };
    const collection = {
      insertMany: async () => ({}),
      find: () => ({ toArray: fail }),
      updateMany: fail,
      aggregate: () => ({ toArray: fail }),
    };
    return {
      client: { db: () => ({ collection: () => collection }) },
      dbName: 'd',
      cleanup: async () => {},
    } as unknown as FuzzContext;
  }

  for (const [name, run] of [
    ['testQuery', (c: FuzzContext) => testQuery(c, 'c', [{ a: 1 }], {})],
    ['testUpdate', (c: FuzzContext) => testUpdate(c, 'c', [{ a: 1 }], {}, { $set: { a: 2 } })],
    ['testAggregation', (c: FuzzContext) => testAggregation(c, 'c', [{ a: 1 }], [{ $match: {} }])],
  ] as const) {
    it(`${name} refuses a string code (ENOENT) and accepts a numeric one`, async (t) => {
      t.mock.method(console, 'error', () => {});
      assert.strictEqual(await run(failingContext(fsError)), false);
      assert.strictEqual(await run(failingContext(new Error('no code'))), false);
      assert.strictEqual(await run(failingContext(serverError)), true);
    });
  }
});

describe('fuzz seed', () => {
  it('uses FUZZ_SEED when set, so a failure can be replayed', () => {
    assert.strictEqual(resolveFuzzSeed({ FUZZ_SEED: '12345' }), 12345);
    assert.strictEqual(resolveFuzzSeed({ FUZZ_SEED: '-7' }), -7);
  });

  it('generates a 32-bit integer when FUZZ_SEED is unset or empty', () => {
    assert.strictEqual(
      resolveFuzzSeed({}, () => 0.5),
      0x80000000 | 0
    );
    assert.strictEqual(
      resolveFuzzSeed({ FUZZ_SEED: '' }, () => 0),
      0
    );
    const s = resolveFuzzSeed({});
    assert.ok(Number.isInteger(s) && s >= -0x80000000 && s <= 0x7fffffff);
  });

  it('refuses a seed that is not an integer instead of silently using another', () => {
    assert.throws(() => resolveFuzzSeed({ FUZZ_SEED: 'abc' }), /FUZZ_SEED must be an integer/);
    assert.throws(() => resolveFuzzSeed({ FUZZ_SEED: '1.5' }), /FUZZ_SEED must be an integer/);
  });
});

describe('dual-target policy', () => {
  it('runs with a MONGODB_URI, in CI or not', () => {
    assert.deepStrictEqual(dualTargetPolicy({ MONGODB_URI: 'mongodb://x' }), { mode: 'run' });
    assert.deepStrictEqual(dualTargetPolicy({ MONGODB_URI: 'mongodb://x', CI: 'true' }), {
      mode: 'run',
    });
  });

  it('skips, with a reason, with no URI outside CI', () => {
    const p = dualTargetPolicy({});
    assert.strictEqual(p.mode, 'skip');
    assert.match((p as { reason: string }).reason, /MONGODB_URI/);
    assert.strictEqual(typeof dualTargetTestOptions({}).skip, 'string');
  });

  it('fails under CI=true with no URI, unless FUZZ_ALLOW_SKIP=true', () => {
    assert.strictEqual(dualTargetPolicy({ CI: 'true' }).mode, 'fail');
    assert.strictEqual(dualTargetPolicy({ CI: 'true', FUZZ_ALLOW_SKIP: 'false' }).mode, 'fail');
    assert.strictEqual(dualTargetPolicy({ CI: 'true', FUZZ_ALLOW_SKIP: 'true' }).mode, 'skip');
    // A failing policy is not a skip: the tests run and runDualTargetFuzz throws.
    assert.deepStrictEqual(dualTargetTestOptions({ CI: 'true' }), {});
  });
});
