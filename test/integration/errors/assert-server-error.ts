/**
 * Shared assertion for the MAN-13 error audit: a failure must carry the
 * server's full error identity, character for character, in both test modes.
 *
 * Expected values are taken from a real mongod (8.2). Running the suite with
 * MONGODB_URI set re-checks them against the server; without it, the same
 * expectations check MangoDB.
 */
import assert from 'node:assert';

export interface ExpectedServerError {
  code: number;
  codeName: string;
  /** Exact server message, or a RegExp where part of it is run-specific. */
  message: string | RegExp;
  /** Defaults to 'MongoServerError'. */
  name?: string;
}

export async function assertServerError(
  fn: () => Promise<unknown>,
  expected: ExpectedServerError
): Promise<void> {
  let caught: unknown;
  try {
    await fn();
  } catch (err) {
    caught = err;
  }
  assert.ok(caught, `expected ${expected.codeName} (${expected.code}) but nothing was thrown`);
  const err = caught as { name?: string; code?: unknown; codeName?: unknown; message?: string };
  const actual = { name: err.name, code: err.code, codeName: err.codeName, message: err.message };
  const want = {
    name: expected.name ?? 'MongoServerError',
    code: expected.code,
    codeName: expected.codeName,
    message: expected.message,
  };
  if (expected.message instanceof RegExp) {
    assert.match(String(err.message), expected.message);
    actual.message = want.message as unknown as string;
  }
  assert.deepStrictEqual(actual, want);
}
