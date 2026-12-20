/**
 * The shared server-error shape (MAN-13): every server-side failure MangoDB
 * raises looks like the mongodb driver's MongoServerError.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import {
  MongoServerError,
  DuplicateKeyError,
  IndexNotFoundError,
  NamespaceNotFoundError,
  codeNameFor,
} from '../../src/errors.ts';
import { GeoNearIndexRequiredError } from '../../src/geo/errors.ts';

describe('MongoServerError', () => {
  it('carries name, code, codeName, errmsg and errorResponse', () => {
    const err = new MongoServerError('bad thing', 2);
    assert.ok(err instanceof Error);
    assert.strictEqual(err.name, 'MongoServerError');
    assert.strictEqual(err.message, 'bad thing');
    assert.strictEqual(err.errmsg, 'bad thing');
    assert.strictEqual(err.code, 2);
    assert.strictEqual(err.codeName, 'BadValue');
    assert.deepStrictEqual(err.errorResponse, {
      ok: 0,
      errmsg: 'bad thing',
      code: 2,
      codeName: 'BadValue',
    });
    assert.match(String(err.stack), /^MongoServerError: bad thing/);
  });

  it('names a bare assertion id Location<code>', () => {
    assert.strictEqual(codeNameFor(28765), 'Location28765');
    assert.strictEqual(new MongoServerError('x', 28765).codeName, 'Location28765');
  });

  it('accepts an explicit codeName', () => {
    assert.strictEqual(new MongoServerError('x', 9999, 'Custom').codeName, 'Custom');
  });

  it('typed subclasses report as MongoServerError and keep instanceof', () => {
    const cases: MongoServerError[] = [
      new DuplicateKeyError('db', 'c', '_id_', { _id: 1 }, { _id: 1 }),
      new IndexNotFoundError('nope'),
      new NamespaceNotFoundError(),
      new GeoNearIndexRequiredError(),
    ];
    for (const err of cases) {
      assert.ok(err instanceof MongoServerError, err.constructor.name);
      assert.strictEqual(err.name, 'MongoServerError');
      assert.strictEqual(typeof err.code, 'number');
      assert.ok(err.codeName.length > 0);
      assert.strictEqual(err.errorResponse.code, err.code);
    }
    assert.ok(cases[0] instanceof DuplicateKeyError);
    assert.strictEqual(cases[0].codeName, 'DuplicateKey');
    assert.strictEqual(cases[1].codeName, 'IndexNotFound');
    assert.strictEqual(cases[2].codeName, 'NamespaceNotFound');
  });
});
