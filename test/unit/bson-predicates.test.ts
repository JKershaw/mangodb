/**
 * Static guard (MAN-68): "is this an ObjectId / a Binary?" is answered in one place.
 *
 * `src/bson-types.ts` classifies a value by its `_bsontype` tag. A raw `instanceof ObjectId`,
 * `instanceof Binary` or a duck-typed `toHexString` anywhere else is false for a value made
 * by another copy of `bson` (the `mongodb` driver ships one), which is how `findOne({_id: oid})`
 * came back null. This fails on any such spelling in `src/` outside that file, so a new one
 * is caught by `npm test` and not by a user. Plain `npm test`, no MongoDB.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const srcDir = fileURLToPath(new URL('../../src/', import.meta.url));

function sourceFiles(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? sourceFiles(path) : path.endsWith('.ts') ? [path] : [];
  });
}

/** The class names the guard knows: a tagged BSON class has one predicate in bson-types.ts. */
const CLASSES = 'ObjectId|Binary|Decimal128|Long|Timestamp|BSONRegExp|MinKey|MaxKey|Int32|Double';

const FORBIDDEN: { name: string; pattern: RegExp }[] = [
  { name: 'instanceof <bson class>', pattern: new RegExp(`instanceof\\s+(${CLASSES})\\b`) },
  {
    name: 'duck-typing on toHexString',
    pattern:
      /toHexString\s*(\?)?\s*[:=]==?|typeof[^;\n]*toHexString|\.toHexString\s*===\s*'function'/,
  },
  { name: 'duck-typing on getTimestamp', pattern: /typeof[^;\n]*getTimestamp/ },
  {
    name: 'duck-typing on `.equals` of an id',
    pattern: /typeof[^;\n]*\.equals\s*===\s*'function'/,
  },
  { name: 'hand-written _bsontype comparison', pattern: /_bsontype\s*[!=]==/ },
];

/** Comments are prose: they may name `instanceof ObjectId` to explain why it is not used. */
function code(text: string): string {
  return text
    .replace(/\/\*[\s\S]*?\*\//g, (m) => m.replace(/[^\n]/g, ' '))
    .replace(/(^|[^:])\/\/.*$/gm, '$1');
}

describe('BSON class predicates live in one file', () => {
  const files = sourceFiles(srcDir).filter((f) => relative(srcDir, f) !== 'bson-types.ts');

  it('finds the source files', () => {
    assert.ok(files.length > 20, `found only ${files.length} files under src/`);
  });

  for (const { name, pattern } of FORBIDDEN) {
    it(`no ${name} outside src/bson-types.ts`, () => {
      const hits: string[] = [];
      for (const file of files) {
        code(readFileSync(file, 'utf8'))
          .split('\n')
          .forEach((line, i) => {
            if (pattern.test(line)) hits.push(`${relative(srcDir, file)}:${i + 1}: ${line.trim()}`);
          });
      }
      assert.deepStrictEqual(
        hits,
        [],
        `use the predicates in src/bson-types.ts:\n${hits.join('\n')}`
      );
    });
  }

  it('the guard catches what it is for', () => {
    for (const bad of [
      'if (x instanceof ObjectId) {}',
      'if (a instanceof Binary && b) {}',
      "typeof (id as { toHexString?: () => string }).toHexString === 'function'",
      "typeof x.toHexString === 'function'",
    ]) {
      assert.ok(
        FORBIDDEN.some(({ pattern }) => pattern.test(bad)),
        bad
      );
    }
    assert.ok(!FORBIDDEN.some(({ pattern }) => pattern.test('const id = value.toHexString();')));
  });

  it('isObjectIdLike is the one ObjectId predicate', () => {
    const decls = files.flatMap((file) =>
      code(readFileSync(file, 'utf8'))
        .split('\n')
        .filter((line) =>
          /function\s+is(ObjectId\w*|Oid\w*)\s*\(|const\s+isObjectId\w*\s*=/.test(line)
        )
        .map((line) => `${relative(srcDir, file)}: ${line.trim()}`)
    );
    assert.deepStrictEqual(decls, []);
    const own = readFileSync(join(srcDir, 'bson-types.ts'), 'utf8');
    assert.strictEqual((own.match(/export function isObjectIdLike\b/g) ?? []).length, 1);
  });
});
