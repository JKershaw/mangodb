/**
 * docs/COMPATIBILITY.md lists the options each method honours, and the code is the source:
 * `HONOURED_OPTIONS` and `NO_EFFECT_OPTIONS` in src/options.ts (MAN-74). This test parses the
 * two tables under "## Options" and fails when the page and the code disagree in either
 * direction: a method or option in the code but not on the page, or on the page but not in
 * the code. To add an option, add it to the map and to its row.
 */

import { describe, it } from 'node:test';
import assert from 'node:assert';
import { readFileSync } from 'node:fs';
import {
  HONOURED_OPTIONS,
  METHOD_NO_EFFECT_OPTIONS,
  NO_EFFECT_OPTIONS,
} from '../../src/options.ts';

const DOC = new URL('../../docs/COMPATIBILITY.md', import.meta.url);

/** The table rows under a `###` heading, as [first cell, second cell], backticks removed. */
function tableUnder(markdown: string, heading: string): Array<[string, string]> {
  const lines = markdown.split('\n');
  const start = lines.findIndex((line) => line.trim() === heading);
  assert.notStrictEqual(start, -1, `docs/COMPATIBILITY.md has no "${heading}" heading`);
  const rows: Array<[string, string]> = [];
  for (const line of lines.slice(start + 1)) {
    if (/^#{1,3} /.test(line)) break;
    const cells = line.split('|').map((cell) => cell.trim());
    // A table row is `| a | b |`: empty first and last cell around the content.
    if (cells.length < 4 || cells[0] !== '' || !cells[1].startsWith('`')) continue;
    rows.push([cells[1].replaceAll('`', ''), cells[2]]);
  }
  return rows;
}

function optionNames(cell: string): string[] {
  if (cell === 'none') return [];
  return [...cell.matchAll(/`([^`]+)`/g)].map((m) => m[1]);
}

function difference(a: Iterable<string>, b: Iterable<string>): string[] {
  const other = new Set(b);
  return [...a].filter((x) => !other.has(x)).sort();
}

describe('docs/COMPATIBILITY.md matches the options in src/options.ts', () => {
  const markdown = readFileSync(DOC, 'utf8');

  it('lists every method of HONOURED_OPTIONS, and only those', () => {
    const rows = tableUnder(markdown, '### Honoured options per method');
    const documented = rows.map(([method]) => method);
    assert.deepStrictEqual(
      documented.filter((method, i) => documented.indexOf(method) !== i),
      [],
      'a method is listed twice'
    );
    assert.deepStrictEqual(
      difference(Object.keys(HONOURED_OPTIONS), documented),
      [],
      'methods in the code but not on the page (add a row under "Honoured options per method")'
    );
    assert.deepStrictEqual(
      difference(documented, Object.keys(HONOURED_OPTIONS)),
      [],
      'methods on the page but not in the code (remove the row, or add the method to HONOURED_OPTIONS)'
    );
  });

  it("lists each method's honoured options exactly", () => {
    const rows = tableUnder(markdown, '### Honoured options per method');
    const problems: string[] = [];
    for (const [method, cell] of rows) {
      const inCode = (HONOURED_OPTIONS as Record<string, readonly string[]>)[method];
      if (inCode === undefined) continue; // reported by the test above
      const inDoc = optionNames(cell);
      const missingFromDoc = difference(inCode, inDoc);
      const missingFromCode = difference(inDoc, inCode);
      if (missingFromDoc.length) {
        problems.push(`${method}: in the code, not on the page: ${missingFromDoc.join(', ')}`);
      }
      if (missingFromCode.length) {
        problems.push(`${method}: on the page, not in the code: ${missingFromCode.join(', ')}`);
      }
      if (!cell.startsWith('`') && cell !== 'none') {
        problems.push(`${method}: the cell must be "none" or a list of backticked options`);
      }
    }
    assert.deepStrictEqual(problems, []);
  });

  it('lists the accepted-without-effect options exactly', () => {
    const documented = tableUnder(markdown, '### Accepted, no effect').map(([option]) => option);
    assert.deepStrictEqual(
      difference(NO_EFFECT_OPTIONS, documented),
      [],
      'accepted options in the code but not on the page (add a row under "Accepted, no effect")'
    );
    assert.deepStrictEqual(
      difference(documented, NO_EFFECT_OPTIONS),
      [],
      'accepted options on the page but not in the code'
    );
  });

  it('lists the options one method accepts without effect exactly', () => {
    const documented = tableUnder(markdown, '### Accepted, no effect, one method only').map(
      ([method, cell]) => `${method}.${optionNames(cell)[0]}`
    );
    const inCode = Object.entries(METHOD_NO_EFFECT_OPTIONS).flatMap(([method, options]) =>
      (options as readonly string[]).map((option) => `${method}.${option}`)
    );
    assert.deepStrictEqual(
      difference(inCode, documented),
      [],
      'per-method accepted options in the code but not on the page'
    );
    assert.deepStrictEqual(
      difference(documented, inCode),
      [],
      'per-method accepted options on the page but not in the code'
    );
  });

  it('keeps an option off both lists for the same method', () => {
    const accepted = new Set<string>(NO_EFFECT_OPTIONS);
    const both = Object.entries(HONOURED_OPTIONS).flatMap(([method, options]) =>
      (options as readonly string[])
        .filter(
          (o) =>
            accepted.has(o) ||
            (
              (METHOD_NO_EFFECT_OPTIONS as Partial<Record<string, readonly string[]>>)[method] ?? []
            ).includes(o)
        )
        .map((o) => `${method}.${o}`)
    );
    assert.deepStrictEqual(both, [], 'an option is either honoured or accepted without effect');
  });
});
