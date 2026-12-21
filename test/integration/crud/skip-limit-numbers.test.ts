/**
 * Skip and limit values that are not small non-negative integers (MAN-74).
 *
 * `countDocuments` runs a `$skip` / `$limit` pipeline stage on the server, which refuses
 * NaN, a fraction, anything that is not an int64 and a negative; `find` instead reads the
 * value as an int64 (a fraction is truncated, NaN is 0, a huge value clamps). Every value
 * below was probed on mongod 8.2.4 through the driver 6.21 (3 documents in the collection).
 *
 * Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { assertServerError } from '../errors/assert-server-error.ts';

type Loose = Record<string, (...args: unknown[]) => unknown>;

describe(`skip and limit that are not small integers (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let coll: Loose;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    await client.connect();
    const c = client.db(result.dbName).collection('skip_limit_numbers');
    await c.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }]);
    coll = c as unknown as Loose;
  });

  after(async () => {
    await cleanup();
  });

  const count = (options: Record<string, unknown>) =>
    coll.countDocuments({}, options) as Promise<number>;
  const found = async (options: Record<string, unknown>) =>
    ((await (coll.find({}, options) as { toArray(): Promise<unknown[]> }).toArray()) as unknown[])
      .length;

  describe('countDocuments', () => {
    it('accepts integers of any size an int64 holds', async () => {
      assert.strictEqual(await count({ skip: 2 ** 40 }), 0);
      assert.strictEqual(await count({ limit: 2 ** 40 }), 3);
      assert.strictEqual(await count({ skip: 2 ** 53 }), 0);
      assert.strictEqual(await count({ limit: 2 ** 53 }), 3);
      assert.strictEqual(await count({ skip: 9223372036854775000 }), 0);
      assert.strictEqual(await count({ limit: 9223372036854775000 }), 3);
    });

    const SKIP = { code: 5107200, codeName: 'Location5107200', stage: '$skip', key: 'skip' };
    const LIMIT = { code: 5107201, codeName: 'Location5107201', stage: '$limit', key: 'limit' };
    for (const { code, codeName, stage, key } of [SKIP, LIMIT]) {
      const refused: Array<[number, string]> = [
        [NaN, `Expected an integer, but found NaN in: ${stage}: nan`],
        [Infinity, `Cannot represent as a 64-bit integer: ${stage}: inf`],
        [-Infinity, `Cannot represent as a 64-bit integer: ${stage}: -inf`],
        [1e19, `Cannot represent as a 64-bit integer: ${stage}: 1e+19`],
        [-1e19, `Cannot represent as a 64-bit integer: ${stage}: -1e+19`],
        [2 ** 63, `Cannot represent as a 64-bit integer: ${stage}: 9.223372036854776e+18`],
        [1e300, `Cannot represent as a 64-bit integer: ${stage}: 1e+300`],
        [0.5, `Expected an integer: ${stage}: 0.5`],
        [-0.5, `Expected an integer: ${stage}: -0.5`],
        [1.5, `Expected an integer: ${stage}: 1.5`],
        [-1, `Expected a non-negative number in: ${stage}: -1`],
        [-(2 ** 62), `Expected a non-negative number in: ${stage}: -4.611686018427388e+18`],
      ];
      for (const [value, detail] of refused) {
        it(`${key}: ${String(value)} is refused`, async () => {
          await assertServerError(() => count({ [key]: value }), {
            code,
            codeName,
            message: `invalid argument to ${stage} stage: ${detail}`,
          });
        });
      }
    }
  });

  describe('find', () => {
    it('truncates a fractional skip or limit toward zero', async () => {
      assert.strictEqual(await found({ skip: 1.5 }), 2);
      assert.strictEqual(await found({ limit: 1.5 }), 1);
      assert.strictEqual(await found({ limit: -1.5 }), 1);
      assert.strictEqual(await found({ skip: -0.5 }), 3);
      assert.strictEqual(await found({ limit: -0.5 }), 3);
    });

    it('reads NaN as 0 and infinity as the largest value', async () => {
      assert.strictEqual(await found({ skip: NaN }), 3);
      assert.strictEqual(await found({ limit: NaN }), 3);
      assert.strictEqual(await found({ skip: Infinity }), 0);
      assert.strictEqual(await found({ limit: Infinity }), 3);
      assert.strictEqual(await found({ limit: -Infinity }), 3);
      assert.strictEqual(await found({ skip: 1e19 }), 0);
      assert.strictEqual(await found({ limit: 1e19 }), 3);
      assert.strictEqual(await found({ limit: -1e19 }), 3);
    });

    it('a negative skip is an error that names the value as the server read it', async () => {
      const refused: Array<[number, string]> = [
        [-1, '-1'],
        [-1.5, '-1'],
        [-Infinity, '-9223372036854775808'],
        [-1e19, '-9223372036854775808'],
      ];
      for (const [value, shown] of refused) {
        await assertServerError(() => found({ skip: value }), {
          code: 2,
          codeName: 'BadValue',
          message: `BSON field 'skip' value must be >= 0, actual value '${shown}'`,
        });
      }
    });
  });
});
