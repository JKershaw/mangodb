/**
 * Test-only tripwire for the parse-at-the-command rule (MAN-47, MAN-97).
 *
 * A command prepares every filter and expression once, before anything runs (`prepareFilter`,
 * the expression walk in `aggregation/parse.ts`). This file is how the suite proves no command
 * path evaluates one it did not prepare: with `MANGODB_PARSE_TRIPWIRE=1` the walks record each
 * object and array they visit, and the top of `matchesFilter` and `evaluateExpression` refuse
 * one that was never recorded. `npm test` turns it on. Without the flag nothing is recorded
 * and each check is one constant test, so production pays nothing.
 *
 * A trip is a missed place. Fix the command to prepare what it evaluates (or reopen the piece of
 * MAN-47 that owns that operator); do not add the object to the tripwire to quiet it, unless
 * MangoDB builds the object itself from operands that were already prepared (a `$pull`
 * condition wrapped as `{_elem: condition}`): `markPrepared` it where it is built, and say why.
 *
 * Out of scope, by decision: a stored `partialFilterExpression` that `index-manager.ts`
 * evaluates is validated when the index is created, not at each command (finding-cc7a0aa7).
 */
import { isLeafValue } from './bson-types.ts';

/** Whether the tripwire is on; read once, so a production call is a constant test. */
export const PARSE_TRIPWIRE: boolean = process.env.MANGODB_PARSE_TRIPWIRE === '1';

const prepared = new WeakSet<object>();
const trips: string[] = [];

/** Record that a walk visited this filter or expression (an object or an array). */
export function markPrepared(value: unknown): void {
  if (PARSE_TRIPWIRE && value !== null && typeof value === 'object') prepared.add(value);
}

/**
 * Record a value and everything inside it as prepared: for DATA that MangoDB places where an
 * expression or filter is read (a `$lookup` `let` value substituted into its pipeline), which
 * is a constant and never parsed.
 */
export function markPreparedDeep(value: unknown): void {
  if (!PARSE_TRIPWIRE || value === null || typeof value !== 'object' || isLeafValue(value)) return;
  if (prepared.has(value)) return;
  prepared.add(value);
  for (const child of Object.values(value)) markPreparedDeep(child);
}

/**
 * Record `copy` as prepared when `source` was: for a filter or pipeline MangoDB rebuilds from
 * a prepared one (a `$lookup` `let` substituted into its pipeline). A copy of something that was
 * never prepared stays unprepared, so the tripwire still sees it.
 */
export function carryPrepared(source: unknown, copy: unknown): void {
  if (PARSE_TRIPWIRE && typeof source === 'object' && source !== null && prepared.has(source)) {
    markPrepared(copy);
  }
}

/**
 * Refuse a filter or expression no walk visited. Throws, and also records the trip and fails
 * the process at exit, so a caller that catches the error cannot turn a trip into a pass.
 */
export function assertPrepared(kind: 'filter' | 'expression', value: unknown): void {
  if (!PARSE_TRIPWIRE || value === null || typeof value !== 'object' || prepared.has(value)) return;
  // A Date, an ObjectId and the other BSON values are data, never an expression to parse.
  if (isLeafValue(value)) return;
  const message = `parse tripwire: a ${kind} was evaluated that no command prepared: ${safeJson(value)}`;
  trips.push(`${message}\n${new Error().stack ?? ''}`);
  throw new Error(message);
}

function safeJson(value: unknown): string {
  try {
    return JSON.stringify(value)?.slice(0, 300) ?? String(value);
  } catch {
    return Object.prototype.toString.call(value);
  }
}

if (PARSE_TRIPWIRE) {
  process.on('exit', () => {
    if (trips.length === 0) return;
    console.error(`\n${trips.length} parse tripwire trip(s):\n${trips.join('\n\n')}`);
    process.exitCode = 1;
  });
}
