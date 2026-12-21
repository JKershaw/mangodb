/**
 * The one name-to-file rule (MAN-59). Every database and collection name goes
 * to a path through `src/storage-paths.ts`, and files come back to names
 * through it. These tests pin the rule itself: round trip, no collisions,
 * existing file names unchanged, and no path that leaves the data folder.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { join, sep } from 'node:path';
import {
  assertDirectChild,
  databaseDir,
  fileFor,
  nameFor,
  validateCollectionName,
  validateDatabaseName,
} from '../../src/storage-paths.ts';

const DATA = join('/tmp', 'mango-unit-data');
const DB_DIR = join(DATA, 'db');

const NAMES = [
  'users',
  'Users',
  'a.b',
  'a.json.b',
  'x.indexes',
  'x.indexes.json',
  'x.json',
  'a/b',
  'a\\b',
  'x/../../../victim',
  '50%',
  '%2F',
  '%41',
  '%25',
  '%2E',
  '%5C',
  'a%25b',
  'a%2',
  'ünï-çødé',
  'a..b',
  'a b',
  'con',
  '.indexes.x',
  'a.indexes.indexes',
];

describe('storage-paths: fileFor / nameFor', () => {
  it('nameFor inverts fileFor for every name and kind', () => {
    for (const name of NAMES) {
      for (const kind of ['data', 'indexes'] as const) {
        const file = fileFor(DB_DIR, name, kind);
        assert.strictEqual(join(file, '..'), DB_DIR, `${name}/${kind} must sit in the db folder`);
        const base = file.slice(DB_DIR.length + 1);
        assert.deepStrictEqual(nameFor(base), { name, kind }, `${name}/${kind} -> ${base}`);
      }
    }
  });

  it('no two (name, kind) pairs share a file', () => {
    const seen = new Map<string, string>();
    for (const name of NAMES) {
      for (const kind of ['data', 'indexes'] as const) {
        const file = fileFor(DB_DIR, name, kind);
        const who = `${kind}:${name}`;
        assert.ok(!seen.has(file), `${who} collides with ${seen.get(file)} at ${file}`);
        seen.set(file, who);
      }
    }
  });

  it('keeps the existing file name for every name that works today', () => {
    assert.strictEqual(fileFor(DB_DIR, 'users', 'data'), join(DB_DIR, 'users.json'));
    assert.strictEqual(fileFor(DB_DIR, 'users', 'indexes'), join(DB_DIR, 'users.indexes.json'));
    assert.strictEqual(fileFor(DB_DIR, 'Users', 'data'), join(DB_DIR, 'Users.json'));
    assert.strictEqual(fileFor(DB_DIR, 'a.b', 'data'), join(DB_DIR, 'a.b.json'));
    assert.strictEqual(fileFor(DB_DIR, 'a.json.b', 'data'), join(DB_DIR, 'a.json.b.json'));
    assert.strictEqual(fileFor(DB_DIR, 'x.json', 'data'), join(DB_DIR, 'x.json.json'));
    assert.strictEqual(fileFor(DB_DIR, '50%', 'data'), join(DB_DIR, '50%.json'));
    assert.strictEqual(fileFor(DB_DIR, '%41', 'data'), join(DB_DIR, '%41.json'));
    assert.strictEqual(fileFor(DB_DIR, 'a b', 'data'), join(DB_DIR, 'a b.json'));
    assert.strictEqual(fileFor(DB_DIR, 'ünï', 'indexes'), join(DB_DIR, 'ünï.indexes.json'));
  });

  it('escapes only what cannot be a plain file name', () => {
    assert.strictEqual(fileFor(DB_DIR, 'a/b', 'data'), join(DB_DIR, 'a%2Fb.json'));
    assert.strictEqual(fileFor(DB_DIR, 'a\\b', 'data'), join(DB_DIR, 'a%5Cb.json'));
    assert.strictEqual(fileFor(DB_DIR, 'x.indexes', 'data'), join(DB_DIR, 'x%2Eindexes.json'));
    assert.strictEqual(fileFor(DB_DIR, '%2F', 'data'), join(DB_DIR, '%252F.json'));
  });

  it('a name that climbs out of the db folder stays inside it', () => {
    const file = fileFor(DB_DIR, 'x/../../../victim', 'data');
    assert.ok(file.startsWith(DB_DIR + sep));
    assert.ok(!file.slice(DB_DIR.length + 1).includes(sep));
    assert.ok(!file.includes('..' + sep));
  });

  it('nameFor returns null for files no collection could have written', () => {
    for (const file of [
      '.DS_Store',
      'readme.txt',
      'x.json.tmp-0f1e',
      'x.tmp-1',
      '.json',
      '.indexes.json',
      'a%2Eb.json', // decodes to a.b, which the encoder writes as a.b.json
      'a%25b.json', // decodes to a%b, which the encoder writes as a%b.json
      'a/b.json',
      'a\\b.json',
      'x.indexes.indexes.indexes', // no .json
    ]) {
      assert.strictEqual(nameFor(file), null, file);
    }
  });

  it('seeded fuzz: round trip and no collisions over random names', () => {
    // mulberry32, so a failure reproduces.
    let s = 0x59;
    const rand = () => {
      s = (s + 0x6d2b79f5) | 0;
      let t = Math.imul(s ^ (s >>> 15), 1 | s);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
    const parts = [
      'a',
      'B',
      '.',
      '.json',
      '.indexes',
      '/',
      '\\',
      '%',
      '2F',
      '5C',
      '2E',
      '25',
      '..',
      ' ',
      'é',
      '-',
    ];
    const seen = new Map<string, string>();
    for (let i = 0; i < 3000; i++) {
      let name = '';
      const n = 1 + Math.floor(rand() * 6);
      for (let j = 0; j < n; j++) name += parts[Math.floor(rand() * parts.length)];
      for (const kind of ['data', 'indexes'] as const) {
        const file = fileFor(DB_DIR, name, kind);
        const base = file.slice(DB_DIR.length + 1);
        assert.ok(!base.includes(sep) && !base.includes('/'), `${JSON.stringify(name)} -> ${base}`);
        assert.deepStrictEqual(nameFor(base), { name, kind }, JSON.stringify(name));
        const who = `${kind}:${name}`;
        const prior = seen.get(file);
        assert.ok(prior === undefined || prior === who, `${who} collides with ${prior}`);
        seen.set(file, who);
      }
    }
  });
});

describe('storage-paths: databaseDir', () => {
  it('returns <dataDir>/<name> for a good name', () => {
    assert.strictEqual(databaseDir(DATA, 'app'), join(DATA, 'app'));
    assert.strictEqual(databaseDir(DATA, 'My-DB_1:x*'), join(DATA, 'My-DB_1:x*'));
  });

  it('rejects names that would leave or be the data folder', () => {
    for (const bad of ['..', '.', '', 'a/../..', '../x', 'a/b', 'a\\b', 'a\0b']) {
      assert.throws(() => databaseDir(DATA, bad), `${JSON.stringify(bad)} must be refused`);
    }
  });

  it('the containment assertion trips if the validator is bypassed', () => {
    // Called without validateDatabaseName in front of it, as a future caller
    // that forgot validation would.
    for (const bad of ['..', '.', '', 'a/../..', 'a/b', '../x']) {
      assert.throws(
        () => assertDirectChild(DATA, join(DATA, bad)),
        /outside/,
        `${JSON.stringify(bad)} must trip the assertion`
      );
    }
    assertDirectChild(DATA, join(DATA, 'fine'));
  });

  it('fileFor trips the assertion on a db folder it cannot contain the file in', () => {
    assert.throws(() => assertDirectChild(DB_DIR, join(DB_DIR, '..', 'victim.json')), /outside/);
    assert.throws(() => assertDirectChild(DB_DIR, join(DB_DIR, 'a', 'b.json')), /outside/);
  });
});

describe('storage-paths: validateDatabaseName', () => {
  const invalid = (n: string) => `Invalid database name: '${n}'`;

  it('uses the server code and message', () => {
    for (const bad of ['a/b', 'a\\b', 'a b', 'a"b', 'a$b']) {
      assert.throws(
        () => validateDatabaseName(bad),
        (e: { code?: number; codeName?: string; message: string; name: string }) => {
          assert.strictEqual(e.name, 'MongoServerError');
          assert.strictEqual(e.code, 73);
          assert.strictEqual(e.codeName, 'InvalidNamespace');
          assert.strictEqual(e.message, invalid(bad));
          return true;
        }
      );
    }
  });

  it('NUL, empty and over-long names', () => {
    assert.throws(() => validateDatabaseName('a\0b'), {
      code: 73,
      message: 'namespace cannot have embedded null characters',
    });
    assert.throws(() => validateDatabaseName(''), { code: 73, message: invalid('') });
    assert.throws(() => validateDatabaseName('a'.repeat(64)), {
      code: 73,
      message: 'db name must be at most 63 characters, found: 64',
    });
    validateDatabaseName('a'.repeat(63));
  });

  it("a '.' is the driver's own error, not a server one", () => {
    for (const bad of ['..', '.', 'a.b']) {
      assert.throws(
        () => validateDatabaseName(bad),
        (e: { name: string; code?: number; message: string }) => {
          assert.strictEqual(e.name, 'MongoInvalidArgumentError');
          assert.strictEqual(e.code, undefined);
          assert.strictEqual(e.message, "Database names cannot contain the character '.'");
          return true;
        }
      );
    }
  });

  it('refuses a non-string', () => {
    assert.throws(() => validateDatabaseName(5 as unknown as string));
    assert.throws(() => validateDatabaseName(undefined as unknown as string));
  });
});

describe('storage-paths: validateCollectionName', () => {
  it('accepts every name the server accepts', () => {
    for (const ok of NAMES.filter((n) => !n.startsWith('.'))) validateCollectionName(ok, 'p1');
  });

  it('refuses empty, NUL and a leading dot with the server text', () => {
    assert.throws(() => validateCollectionName('', 'p1'), {
      code: 73,
      message: 'Invalid namespace specified: p1',
    });
    assert.throws(() => validateCollectionName('a\0b', 'p1'), {
      code: 73,
      message: 'namespaces cannot have embedded null characters',
    });
    for (const bad of ['.', '..', '../../victim', '.hidden']) {
      assert.throws(() => validateCollectionName(bad, 'p1'), {
        code: 73,
        message: `Collection names cannot start with '.': ${bad}`,
      });
    }
  });

  it('refuses a non-string before it can reach a path', () => {
    for (const bad of [5, null, undefined, {}, ['a'], { toString: () => '../x' }]) {
      assert.throws(() => validateCollectionName(bad as unknown as string, 'p1'), `${String(bad)}`);
    }
  });
});
