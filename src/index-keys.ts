/**
 * The keys a document has in a regular (ascending/descending) index, as the
 * server generates them (MAN-50).
 *
 * An array along an index path makes the index multikey: every element is a
 * key, so a unique index refuses two documents that share one element. This is
 * deliberately not `getValuesByPath`, which is the query matcher's rule and
 * differs from the key rule on nested arrays, a path ending in an array and
 * empty arrays.
 *
 * These keys serve uniqueness only. The planner never uses a multikey index
 * (docs/areas/indexes.md), and `IndexManager.extractKeyValue`, which it does
 * use, still keys an array whole.
 */
import { getOwn } from './document-utils.ts';
import { isLeafValue } from './bson-types.ts';
import { MongoServerError } from './errors.ts';

/** The key of an empty array: the server's `undefined`, not `null` and not a missing field. */
export const EMPTY_ARRAY_KEY: undefined = undefined;

/** One value an index field takes in one key, and where in the document's arrays it came from. */
interface Candidate {
  value: unknown;
  /** The field is absent here (the key is `null`); a sparse index does not key it. */
  missing: boolean;
  /** For each array walked to get here, the position of the element taken */
  positions: Map<string, number>;
}

/** One key of a document: a value per index field. */
export interface DocumentKey {
  values: unknown[];
  missing: boolean[];
}

function isPlainDocument(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === 'object' && value !== null && !Array.isArray(value) && !isLeafValue(value)
  );
}

/**
 * Every value `path` takes in `doc`, one candidate per array element on the way,
 * plus the paths of the arrays it walked (empty ones too).
 */
function expandPath(doc: unknown, path: string): { candidates: Candidate[]; arrays: Set<string> } {
  const segments = path.split('.');
  const candidates: Candidate[] = [];
  const arrays = new Set<string>();

  const withPosition = (
    positions: Map<string, number>,
    arrayPath: string,
    index: number
  ): Map<string, number> => new Map(positions).set(arrayPath, index);

  const walk = (
    node: unknown,
    depth: number,
    here: string,
    positions: Map<string, number>
  ): void => {
    if (depth === segments.length) {
      if (Array.isArray(node)) {
        // The last array is expanded; an element that is itself an array is one key.
        arrays.add(here);
        if (node.length === 0) {
          candidates.push({ value: EMPTY_ARRAY_KEY, missing: false, positions });
        }
        node.forEach((element, i) =>
          candidates.push({
            value: element,
            missing: false,
            positions: withPosition(positions, here, i),
          })
        );
      } else if (node === undefined) {
        candidates.push({ value: null, missing: true, positions });
      } else {
        candidates.push({ value: node, missing: false, positions });
      }
      return;
    }

    const segment = segments[depth];
    const next = `${here}.${segment}`;
    if (Array.isArray(node)) {
      if (/^\d+$/.test(segment)) {
        // `a.0`: the element at that position, no expansion.
        walk(node[Number(segment)], depth + 1, next, positions);
        return;
      }
      arrays.add(here);
      if (node.length === 0) {
        candidates.push({ value: null, missing: true, positions });
      }
      node.forEach((element, i) => {
        const at = withPosition(positions, here, i);
        // Only a document is entered; a scalar or a nested array gives null.
        if (isPlainDocument(element)) walk(getOwn(element, segment), depth + 1, next, at);
        else candidates.push({ value: null, missing: true, positions: at });
      });
      return;
    }
    if (isPlainDocument(node)) {
      walk(getOwn(node, segment), depth + 1, next, positions);
      return;
    }
    candidates.push({ value: null, missing: true, positions });
  };

  // `here` is the path of the node being read; the top node has none.
  const first = segments[0];
  if (isPlainDocument(doc)) walk(getOwn(doc, first), 1, first, new Map());
  else candidates.push({ value: null, missing: true, positions: new Map() });
  return { candidates, arrays };
}

/** The last segment of the first array path the field walks alone. */
function privateArrayName(own: Set<string>, other: Set<string>): string | null {
  for (const path of own) {
    if (!other.has(path)) return path.slice(path.lastIndexOf('.') + 1);
  }
  return null;
}

/**
 * Every key `doc` has in an index over `fields`, unsorted and with repeats.
 *
 * Fields under the same array pair per element; arrays in different places are
 * not allowed in one key: `cannot index parallel arrays` (code 171).
 */
export function documentKeys(doc: unknown, fields: string[]): DocumentKey[] {
  const expanded = fields.map((field) => expandPath(doc, field));
  for (let g = 1; g < expanded.length; g++) {
    for (let f = 0; f < g; f++) {
      const earlier = privateArrayName(expanded[f].arrays, expanded[g].arrays);
      const later = privateArrayName(expanded[g].arrays, expanded[f].arrays);
      if (earlier !== null && later !== null) {
        throw new MongoServerError(`cannot index parallel arrays [${later}] [${earlier}]`, 171);
      }
    }
  }

  let keys: Array<{ key: DocumentKey; positions: Map<string, number> }> = [
    { key: { values: [], missing: [] }, positions: new Map() },
  ];
  for (const { candidates } of expanded) {
    const product: typeof keys = [];
    for (const partial of keys) {
      for (const candidate of candidates) {
        // Elements of one array pair up: the same position in every field.
        let agrees = true;
        for (const [arrayPath, index] of candidate.positions) {
          const taken = partial.positions.get(arrayPath);
          if (taken !== undefined && taken !== index) agrees = false;
        }
        if (!agrees) continue;
        product.push({
          key: {
            values: [...partial.key.values, candidate.value],
            missing: [...partial.key.missing, candidate.missing],
          },
          positions: new Map([...partial.positions, ...candidate.positions]),
        });
      }
    }
    keys = product;
  }
  return keys.map((k) => k.key);
}
