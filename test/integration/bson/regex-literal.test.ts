/**
 * A regex literal reaches `$regexMatch`, `$regexFind` and `$regexFindAll` intact
 * (MAN-68, finding-f9e126be, the regex-literal part). Dual-target.
 *
 * `{ $regexMatch: { input: '$s', regex: /pattern/ } }` threw 51105 on MangoDB: the expression
 * evaluator walked the RegExp as an object literal and handed `checkRegexArgs` an empty `{}`.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { describeValue, foreignBson } from './bson-helpers.ts';

describe(`regex literal in expressions (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    await client
      .db(dbName)
      .collection('rx')
      .insertMany([
        { _id: 1, s: 'abcabc ABC' },
        { _id: 2, s: 'zzz' },
      ]);
  });

  after(async () => {
    await cleanup();
  });

  const run = async (expr: Record<string, unknown>) => {
    const rows = await client
      .db(dbName)
      .collection('rx')
      .aggregate([{ $sort: { _id: 1 } }, { $project: { _id: 0, r: expr } }])
      .toArray();
    return describeValue(rows.map((r) => r.r));
  };

  it('$regexMatch with a regex literal', async () => {
    assert.strictEqual(
      await run({ $regexMatch: { input: '$s', regex: /b+c/ } }),
      '[bool:true, bool:false]'
    );
  });

  it('$regexMatch with a regex literal and a flag in the literal', async () => {
    assert.strictEqual(
      await run({ $regexMatch: { input: '$s', regex: /ABC$/i } }),
      '[bool:true, bool:false]'
    );
    assert.strictEqual(
      await run({ $regexMatch: { input: '$s', regex: /^ABC/i } }),
      '[bool:true, bool:false]'
    );
  });

  it('$regexMatch with a regex literal and the options field', async () => {
    assert.strictEqual(
      await run({ $regexMatch: { input: '$s', regex: /^ABC/, options: 'i' } }),
      '[bool:true, bool:false]'
    );
  });

  it('$regexFind with a regex literal', async () => {
    assert.strictEqual(
      await run({ $regexFind: { input: '$s', regex: /b(c)/ } }),
      '[{match: string:bc, idx: number:1, captures: [string:c]}, null]'
    );
  });

  it('$regexFindAll with a regex literal, with and without flags', async () => {
    assert.strictEqual(
      await run({ $regexFindAll: { input: '$s', regex: /abc/ } }),
      '[[{match: string:abc, idx: number:0, captures: []}, {match: string:abc, idx: number:3, captures: []}], []]'
    );
    assert.strictEqual(
      await run({ $regexFindAll: { input: '$s', regex: /abc/i } }),
      '[[{match: string:abc, idx: number:0, captures: []}, {match: string:abc, idx: number:3, captures: []}, {match: string:ABC, idx: number:7, captures: []}], []]'
    );
  });

  it('a BSONRegExp from the other bson copy works the same', async () => {
    assert.strictEqual(
      await run({ $regexMatch: { input: '$s', regex: new foreignBson.BSONRegExp('b+c', '') } }),
      '[bool:true, bool:false]'
    );
  });

  it('a regex literal is kept as a value by $literal-free object and array expressions', async () => {
    const rows = await client
      .db(dbName)
      .collection('rx')
      .aggregate([
        { $match: { _id: 1 } },
        { $project: { _id: 0, r: { $literal: /x/i }, a: [/y/] } },
      ])
      .toArray();
    assert.strictEqual(describeValue(rows[0]), '{r: RegExp(/x/i), a: [RegExp(/y/)]}');
  });
});
