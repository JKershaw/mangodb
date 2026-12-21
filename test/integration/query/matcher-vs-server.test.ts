/**
 * The matcher picks the documents the server picks (MAN-64; findings 10581eda, 4213f1f3,
 * 4e57bcd4, dccad6b0, 96277419, 34502c3a): a table of filters (`$eq/$ne/$gt/$gte/$lt/$lte/
 * $in/$nin`, two-sided ranges, `$not`, `$elemMatch`, embedded-document operands, BSONRegExp
 * operands) over documents of every value shape (scalar, array, nested array, null, missing,
 * embedded document and its key-reordered twin, mixed types, date, ObjectId, Infinity, NaN).
 *
 * Dual-target. The expected answers are `matcher-table.json`, taken from mongod 8.2.4 by
 * `generate-matcher-table.ts`, and asserted on whichever target runs (so the mangodb-only CI job
 * needs no server, and a run against mongod re-checks the file).
 *
 * Three paths per row: the scan (every shape), and on a copy without arrays (an array makes an
 * index multikey and unused) the index path and an unindexed twin, which must agree
 * (index = scan). On MangoDB a row the planner can take must really use the index.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { indexLookups, ScanBaseline } from '../indexes/scan-baseline.ts';
import { regexDocs, regexFilters, shapeDocs, tableFilters } from './matcher-fixtures.ts';
import { outcomeOf } from './matcher-outcome.ts';

interface MatcherTable {
  server: string;
  scan: Record<string, unknown>;
  noArrays: Record<string, unknown>;
  regex: Record<string, unknown>;
}
const TABLE = JSON.parse(
  readFileSync(new URL('./matcher-table.json', import.meta.url), 'utf8')
) as MatcherTable;

type Doc = { _id: never; v?: unknown; s?: unknown };
type Outcomer = Parameters<typeof outcomeOf>[0];
const outcome = (c: TestCollection<Doc>, filter: Record<string, unknown>) =>
  outcomeOf(c as unknown as Outcomer, filter);

describe(`matcher against the server's table (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let full: TestCollection<Doc>;
  let indexed: TestCollection<Doc>;
  let twin: TestCollection<Doc>;
  let regex: TestCollection<Doc>;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    await client.connect();
    const db = client.db(result.dbName);
    full = db.collection<Doc>('full');
    indexed = db.collection<Doc>('indexed');
    regex = db.collection<Doc>('regex');
    await full.insertMany(shapeDocs() as Doc[]);
    await indexed.insertMany(shapeDocs({ withoutArrays: true }) as Doc[]);
    await indexed.createIndex({ v: 1 });
    const baseline = new ScanBaseline(db);
    await baseline.pin(indexed);
    twin = await baseline.scanOf(indexed);
    await regex.insertMany(regexDocs() as Doc[]);
  });

  after(async () => {
    await cleanup();
  });

  const rows = tableFilters();

  it('the table has the rows the ticket names', () => {
    for (const key of [
      '{v: {$gt: 0}}',
      '{v: {$lt: 5}}',
      '{v: {$gt: 0, $lt: 3}}',
      '{v: {$lte: Infinity}}',
      '{v: {$lt: 5}}',
      '{v: {$gt: 5}}',
    ]) {
      assert.ok(
        rows.some((r) => r.key === key),
        `row ${key}`
      );
      assert.ok(key in TABLE.scan, `table has ${key}`);
    }
  });

  for (const row of rows) {
    it(`scan: ${row.key}`, async () => {
      assert.deepStrictEqual(await outcome(full, row.filter()), TABLE.scan[row.key]);
    });

    it(`index = scan: ${row.key}`, async () => {
      const filter = row.filter();
      const expected = TABLE.noArrays[row.key];
      const before = indexLookups(indexed);
      const viaIndex = await outcome(indexed, filter);
      const after = indexLookups(indexed);
      const viaScan = await outcome(twin, filter);
      assert.deepStrictEqual(viaScan, expected, 'unindexed twin');
      assert.deepStrictEqual(viaIndex, expected, 'indexed');
      assert.deepStrictEqual(viaIndex, viaScan, 'index = scan');
      if (before !== null && row.indexable) {
        assert.ok(after! > before, 'the planner took the index, so this row is not vacuous');
      }
    });
  }

  for (const row of regexFilters()) {
    it(`BSONRegExp: ${row.key}`, async () => {
      assert.deepStrictEqual(await outcome(regex, row.filter()), TABLE.regex[row.key]);
    });
  }

  it('the ticket repro: find({_id: BSONRegExp}) on a collection of string ids', async () => {
    const ids = (await outcome(regex, regexFilters()[0].filter())) as string[];
    assert.deepStrictEqual(ids, ['team-1', 'team-2']);
  });
});
