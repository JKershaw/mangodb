/**
 * MAN-47 parse-time oracle: runs the table (`parse-time-oracle-rows.ts`) and the valid-input
 * rows (`parse-time-valid-rows.ts`).
 *
 * Dual-target. With MONGODB_URI (CI's mongo:8.3) every error row must raise exactly its
 * `expected` on all four collection states: that is how the table is proved. Against
 * MangoDB, a row with an `owner` is known-red and must still be red; the day it turns green
 * this test fails and says whose `owner` line to delete. See the headers of the two row files.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { readFileSync, writeFileSync } from 'node:fs';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
  type TestDb,
} from '../../test-harness.ts';
import {
  ERROR_STATES,
  VALID_STATES,
  prepareCollection,
  runEntry,
  outcomeOf,
  type CollectionState,
  type ErrorShape,
  type Outcome,
} from './parse-time-oracle-run.ts';
import {
  ORACLE_ROWS,
  OWNERS,
  type ExpectedError,
  type OracleRow,
} from './parse-time-oracle-rows.ts';
import { VALID_ROWS } from './parse-time-valid-rows.ts';

const SNAPSHOT = new URL('./parse-time-valid-snapshot.json', import.meta.url);
const UPDATE_SNAPSHOT = process.env.UPDATE_ORACLE_SNAPSHOT === '1';

function expectedShape(expected: ExpectedError): ErrorShape {
  const shape: ErrorShape = {
    name: expected.name ?? 'MongoServerError',
    code: expected.code,
    codeName: expected.codeName,
    message: expected.message,
  };
  if (expected.writeErrors) shape.writeErrors = expected.writeErrors;
  return shape;
}

/** Same comparison on both targets: the full identity, character for character. */
function describeMismatch(outcome: Outcome, expected: ExpectedError): string | undefined {
  if (!('threw' in outcome)) {
    return `nothing was thrown (returned ${JSON.stringify(outcome.ok)})`;
  }
  try {
    assert.deepStrictEqual(outcome.threw, expectedShape(expected));
    return undefined;
  } catch (error) {
    return (error as Error).message;
  }
}

describe(`Parse-time oracle (${getTestModeName()})`, () => {
  let client: TestClient;
  let db: TestDb;
  let cleanup: () => Promise<void>;
  let counter = 0;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    await client.connect();
    db = client.db(result.dbName);
  });

  after(async () => {
    await cleanup();
  });

  async function outcomeFor(
    state: CollectionState,
    entry: OracleRow['entry'],
    operand: unknown
  ): Promise<Outcome> {
    const name = `${state}_${counter++}`;
    const coll = await prepareCollection(db, name, state);
    return outcomeOf(() => runEntry(db, coll, name, entry, operand));
  }

  describe('error rows', () => {
    for (const row of ORACLE_ROWS) {
      const owner = row.owner;
      if (owner && !isMongoDBMode()) {
        // Known-red on MangoDB: the owner's change turns it green and removes the owner.
        it(`${row.id} [known-red: ${owner}]`, async () => {
          const mismatches: string[] = [];
          for (const state of ERROR_STATES) {
            const outcome = await outcomeFor(state, row.entry, row.operand);
            if (describeMismatch(outcome, row.expected) !== undefined) mismatches.push(state);
          }
          assert.ok(
            mismatches.length > 0,
            `${row.id} now raises the server's error on all of ${ERROR_STATES.join(', ')}. ` +
              `Delete its owner (${owner}: ${OWNERS[owner]}) and its allow-list entries.`
          );
        });
        continue;
      }
      for (const state of ERROR_STATES) {
        it(`${row.id} [${state}]`, async () => {
          const outcome = await outcomeFor(state, row.entry, row.operand);
          const mismatch = describeMismatch(outcome, row.expected);
          assert.strictEqual(mismatch, undefined, mismatch);
        });
      }
    }
  });

  describe('valid and lazy rows', () => {
    const snapshot: Record<string, unknown> = UPDATE_SNAPSHOT
      ? {}
      : JSON.parse(readFileSync(SNAPSHOT, 'utf8'));

    for (const row of VALID_ROWS) {
      for (const state of row.states ?? VALID_STATES) {
        it(`${row.id} [${state}]`, async () => {
          const name = `${state}_${counter++}`;
          const coll = await prepareCollection(db, name, state);
          const outcome = await outcomeOf(async () => {
            const result = await runEntry(db, coll, name, row.entry, row.operand);
            if (!row.readback) return result;
            const other = await db.collection(`other_${name}`).find({}).sort({ _id: 1 }).toArray();
            return { result, other };
          });
          assert.ok(
            'ok' in outcome,
            `valid input was refused: ${JSON.stringify((outcome as { threw: unknown }).threw)}`
          );
          if (state !== 'populated') return;
          const actual = JSON.parse(JSON.stringify(outcome.ok));
          if (UPDATE_SNAPSHOT) {
            assert.ok(
              isMongoDBMode(),
              'UPDATE_ORACLE_SNAPSHOT needs MONGODB_URI: a server is the oracle'
            );
            snapshot[row.id] = actual;
            return;
          }
          assert.deepStrictEqual(actual, snapshot[row.id]);
        });
      }
    }

    if (UPDATE_SNAPSHOT) {
      after(() => {
        writeFileSync(SNAPSHOT, JSON.stringify(snapshot, null, 1) + '\n');
      });
    }
  });
});
