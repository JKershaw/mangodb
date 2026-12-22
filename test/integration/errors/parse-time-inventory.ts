/**
 * MAN-47 parse-time oracle: what has to be classified.
 *
 * Reads the places the code names an operator and returns every name in the inventory's
 * vocabulary: `operator:$add` (the expression registry), `matcher:$in` (a `case` of
 * `matchesOperators`), `top:$and` (a top-level filter key) and `stage:$match` (a stage in
 * `KNOWN_STAGES`). Nothing is exported from `src` for this, so the matcher and the stage set
 * are read from the source text; `anchors` in the test fail loudly if a refactor moves them.
 */
import { readFileSync } from 'node:fs';
import { operators } from '../../../src/aggregation/operators/index.ts';

const SRC = new URL('../../../src/', import.meta.url);

function source(path: string): string {
  return readFileSync(new URL(path, SRC), 'utf8');
}

/** The text of the top-level function `name`: from its `export function` to the closing `}` at column 0. */
function functionBody(text: string, signature: string): string {
  const start = text.indexOf(signature);
  if (start < 0) throw new Error(`inventory: ${signature} not found`);
  const end = text.indexOf('\n}\n', start);
  if (end < 0) throw new Error(`inventory: end of ${signature} not found`);
  return text.slice(start, end);
}

function matches(text: string, re: RegExp): string[] {
  return [...text.matchAll(re)].map((m) => m[1]);
}

export interface Inventory {
  operators: string[];
  matchers: string[];
  topLevel: string[];
  stages: string[];
}

export function readInventory(): Inventory {
  const matcher = source('query-matcher.ts');

  const matcherCases = matches(
    functionBody(matcher, 'export function matchesOperators('),
    /^\s*case '(\$\w+)':/gm
  );

  const filterBody = functionBody(matcher, 'export function matchesFilter<');
  const passthrough = /const TOP_LEVEL_PASSTHROUGH = new Set\(\[([\s\S]*?)\]\);/.exec(matcher);
  if (!passthrough) throw new Error('inventory: TOP_LEVEL_PASSTHROUGH not found');
  const topLevel = [
    ...matches(filterBody, /key === '(\$\w+)'/g),
    ...matches(passthrough[1], /'(\$\w+)'/g),
  ];

  const cursor = source('aggregation/cursor.ts');
  const stageSet = /const KNOWN_STAGES = new Set\(\[([\s\S]*?)\]\);/.exec(cursor);
  if (!stageSet) throw new Error('inventory: KNOWN_STAGES not found');

  const unique = (names: string[]): string[] => [...new Set(names)].sort();
  return {
    operators: unique(Object.keys(operators)),
    matchers: unique(matcherCases),
    topLevel: unique(topLevel),
    stages: unique(matches(stageSet[1], /'(\$\w+)'/g)),
  };
}

/** Every name, in the vocabulary rows and the allow-list use. */
export function inventoryNames(inventory: Inventory): string[] {
  return [
    ...inventory.operators.map((n) => `operator:${n}`),
    ...inventory.matchers.map((n) => `matcher:${n}`),
    ...inventory.topLevel.map((n) => `top:${n}`),
    ...inventory.stages.map((n) => `stage:${n}`),
  ];
}
