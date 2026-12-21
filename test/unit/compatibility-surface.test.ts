/**
 * docs/COMPATIBILITY.md is the one register of what MangoDB lacks (MAN-67, finding-06c11673).
 * Its "API surface" section lists, per class, the public methods of the `mongodb` driver that
 * MangoDB does not have ("Not implemented") and the ones only MangoDB has ("MangoDB-only").
 * This test computes both lists from the type declarations (the installed driver's, and
 * `src/`) and fails when the page and the code disagree in either direction, the way
 * `compatibility-options.test.ts` does for options.
 *
 * It reads the driver's installed types, and `mongodb` floats (`^6.21.0`), so a driver upgrade
 * that adds a method fails here until the method gets a line in the page. That is intended:
 * the page then says what a user of the new driver version can no longer rely on.
 *
 * It also guards the other half of the drift: the page and the README carry no `31/32`-style
 * coverage counts, which were the 0.1.0 numbers and had stopped adding up.
 *
 * A "public method" is a property whose declaration is not `private`, `protected`, `@internal`
 * or underscore-prefixed, and whose type is callable. Properties (`options`, `namespace`, ...)
 * are not compared.
 */

import { describe, it } from 'node:test';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import ts from 'typescript';

const ROOT = fileURLToPath(new URL('../../', import.meta.url));
const DOC = path.join(ROOT, 'docs/COMPATIBILITY.md');
const README = path.join(ROOT, 'README.md');

/** [driver class, MangoDB class, the type expression for each]. */
const PAIRS = [
  ['MongoClient', 'MangoClient'],
  ['Db', 'MangoDb'],
  ['Collection', 'MangoCollection'],
  ['FindCursor', 'MangoCursor'],
  ['AggregationCursor', 'AggregationCursor'],
] as const;

function publicMethods(checker: ts.TypeChecker, type: ts.Type): Set<string> {
  const names = new Set<string>();
  for (const symbol of checker.getPropertiesOfType(type)) {
    const declaration = symbol.declarations?.[0];
    if (!declaration) continue;
    const name = symbol.name;
    if (name.startsWith('_') || name.startsWith('#') || name === 'constructor') continue;
    const flags = ts.getCombinedModifierFlags(declaration);
    if (flags & (ts.ModifierFlags.Private | ts.ModifierFlags.Protected)) continue;
    if (ts.getJSDocTags(declaration).some((tag) => tag.tagName.text === 'internal')) continue;
    const isMethod =
      ts.isMethodDeclaration(declaration) ||
      ts.isMethodSignature(declaration) ||
      checker.getTypeOfSymbolAtLocation(symbol, declaration).getCallSignatures().length > 0;
    if (isMethod) names.add(name);
  }
  return names;
}

function surfaces(): Map<string, { driverOnly: string[]; mangoOnly: string[] }> {
  const probe = path.join(ROOT, 'test/unit/__surface-probe__.ts');
  const source = [
    `import type { MongoClient, Db, Collection, FindCursor, AggregationCursor } from 'mongodb';`,
    `import type { MangoClient, MangoDb, MangoCollection, MangoCursor, AggregationCursor as MangoAggregationCursor } from '../../src/index.ts';`,
    `export type Driver = [MongoClient, Db, Collection, FindCursor, AggregationCursor];`,
    `export type Mango = [MangoClient, MangoDb, MangoCollection, MangoCursor, MangoAggregationCursor];`,
  ].join('\n');

  const config = ts.getParsedCommandLineOfConfigFile(
    path.join(ROOT, 'tsconfig.json'),
    {},
    { ...ts.sys, onUnRecoverableConfigFileDiagnostic: () => {} }
  );
  assert.ok(config, 'tsconfig.json did not parse');
  const host = ts.createCompilerHost(config.options);
  const getSourceFile = host.getSourceFile.bind(host);
  const fileExists = host.fileExists.bind(host);
  host.getSourceFile = (file, ...rest) =>
    file === probe ? ts.createSourceFile(file, source, rest[0]) : getSourceFile(file, ...rest);
  host.fileExists = (file) => file === probe || fileExists(file);

  const program = ts.createProgram([probe], config.options, host);
  const checker = program.getTypeChecker();
  const file = program.getSourceFile(probe)!;
  const tuple = (alias: string): readonly ts.Type[] => {
    const statement = file.statements.find(
      (s): s is ts.TypeAliasDeclaration => ts.isTypeAliasDeclaration(s) && s.name.text === alias
    )!;
    return checker.getTypeArguments(checker.getTypeAtLocation(statement.type) as ts.TypeReference);
  };
  const driver = tuple('Driver');
  const mango = tuple('Mango');

  const result = new Map<string, { driverOnly: string[]; mangoOnly: string[] }>();
  PAIRS.forEach(([driverName], i) => {
    const d = publicMethods(checker, driver[i]);
    const m = publicMethods(checker, mango[i]);
    result.set(driverName, {
      driverOnly: [...d].filter((x) => !m.has(x)).sort(),
      mangoOnly: [...m].filter((x) => !d.has(x)).sort(),
    });
  });
  return result;
}

/** The rows under a `###` heading as [class, method names in backticks]. */
function rowsUnder(markdown: string, heading: string): Map<string, string[]> {
  const lines = markdown.split('\n');
  const start = lines.findIndex((line) => line.trim() === heading);
  assert.notStrictEqual(start, -1, `docs/COMPATIBILITY.md has no "${heading}" heading`);
  const rows = new Map<string, string[]>();
  for (const line of lines.slice(start + 1)) {
    if (/^#{1,3} /.test(line)) break;
    const cells = line.split('|').map((cell) => cell.trim());
    if (cells.length < 4 || cells[0] !== '' || !cells[1].startsWith('`')) continue;
    const cls = cells[1].replaceAll('`', '');
    rows.set(
      cls,
      [...cells[2].matchAll(/`([^`]+)`/g)].map((m) => m[1].replace(/\(\)$/, ''))
    );
  }
  return rows;
}

const difference = (a: Iterable<string>, b: Iterable<string>) => {
  const other = new Set(b);
  return [...a].filter((x) => !other.has(x)).sort();
};

describe('docs/COMPATIBILITY.md matches the public methods of MangoDB and the driver', () => {
  const markdown = readFileSync(DOC, 'utf8');
  const actual = surfaces();

  for (const [name, section, key] of [
    ['Not implemented', '### Not implemented', 'driverOnly'],
    ['MangoDB-only', '### MangoDB-only', 'mangoOnly'],
  ] as const) {
    it(`"${name}" lists exactly the methods the code differs by, per class`, () => {
      const rows = rowsUnder(markdown, section);
      const problems: string[] = [];
      for (const [driverName] of PAIRS) {
        const inCode = actual.get(driverName)![key];
        const inDoc = rows.get(driverName) ?? [];
        const missingFromDoc = difference(inCode, inDoc);
        const notInCode = difference(inDoc, inCode);
        if (missingFromDoc.length) {
          problems.push(
            `${driverName}: in the code, not on the page: ${missingFromDoc.join(', ')}`
          );
        }
        if (notInCode.length) {
          problems.push(`${driverName}: on the page, not in the code: ${notInCode.join(', ')}`);
        }
      }
      for (const cls of rows.keys()) {
        if (!PAIRS.some(([d]) => d === cls)) problems.push(`unknown class row: ${cls}`);
      }
      assert.deepStrictEqual(problems, [], `${section} in docs/COMPATIBILITY.md is out of date`);
    });
  }
});

describe('no coverage counts in the README or docs/COMPATIBILITY.md', () => {
  // "31/32", "121/127 (95%)": counts of supported operators. They were the 0.1.0 numbers,
  // were copied into two files and stopped adding up. The page's tables are the support list.
  for (const file of [README, DOC]) {
    it(`${path.relative(ROOT, file)} has no n/m count`, () => {
      const text = readFileSync(file, 'utf8');
      const hits = [...text.matchAll(/(?<![\w./-])\d+\/\d+(?![\w./-])/g)].map((m) => m[0]);
      assert.deepStrictEqual(hits, [], 'count of supported features found; list names, not counts');
    });
  }
});
