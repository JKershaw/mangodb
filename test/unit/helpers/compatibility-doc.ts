/**
 * How the tests read docs/COMPATIBILITY.md: the markdown tables under a `###` heading, and a
 * set difference for comparing a table with the code. `compatibility-options.test.ts` and
 * `compatibility-surface.test.ts` both import this, so a change to the page layout is one edit.
 */

import assert from 'node:assert';

/** The table rows under a `###` heading, as [first cell, second cell], backticks removed from the first. */
export function tableUnder(markdown: string, heading: string): Array<[string, string]> {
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

/** The items of `a` that are not in `b`, sorted. */
export function difference(a: Iterable<string>, b: Iterable<string>): string[] {
  const other = new Set(b);
  return [...a].filter((x) => !other.has(x)).sort();
}
