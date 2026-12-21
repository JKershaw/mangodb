/**
 * Helpers for the BSON-type tests (MAN-68).
 *
 * Two copies of `bson` are in play. `own*` is the copy MangoDB's `src` imports (ESM build);
 * `foreign*` is the CommonJS build, which is the copy the `mongodb` driver loads. They are
 * different classes of the same version, so an ObjectId from one is not `instanceof` the
 * other. Both are accepted by the driver, and both must be accepted by MangoDB.
 */
import { createRequire } from 'node:module';
import * as ownBson from 'bson';

export const foreignBson = createRequire(import.meta.url)('bson') as typeof ownBson;
export { ownBson };

/** A value described the same way whatever bson copy (or the driver) made it. */
export function describeValue(value: unknown): string {
  if (value === undefined) return 'undefined';
  if (value === null) return 'null';
  if (typeof value === 'number') return `number:${Object.is(value, -0) ? '-0' : String(value)}`;
  if (typeof value === 'string') return `string:${value}`;
  if (typeof value === 'boolean') return `bool:${value}`;
  if (value instanceof Date) return `Date(${value.toISOString()})`;
  if (value instanceof RegExp) return `RegExp(/${value.source}/${value.flags})`;
  if (Array.isArray(value)) return `[${value.map(describeValue).join(', ')}]`;
  const tag = (value as { _bsontype?: string })._bsontype;
  if (tag === 'ObjectId' || tag === 'ObjectID') {
    return `ObjectId(${(value as { toHexString(): string }).toHexString()})`;
  }
  if (tag === 'Binary') {
    const bin = value as { sub_type: number; buffer: Uint8Array; position: number };
    return `Binary(${bin.sub_type}, ${Buffer.from(bin.buffer.subarray(0, bin.position)).toString('hex')})`;
  }
  if (tag === 'Timestamp') {
    const ts = value as { t: number; i: number };
    return `Timestamp(${ts.t}, ${ts.i})`;
  }
  if (tag === 'Long' || tag === 'Decimal128') return `${tag}(${String(value)})`;
  if (tag === 'BSONRegExp') {
    const re = value as { pattern: string; options: string };
    return `BSONRegExp(/${re.pattern}/${re.options})`;
  }
  if (tag === 'MinKey' || tag === 'MaxKey') return `${tag}()`;
  if (tag === 'Int32' || tag === 'Double') {
    return `${tag}(${(value as { value: number }).value})`;
  }
  const entries = Object.entries(value as Record<string, unknown>).map(
    ([k, v]) => `${k}: ${describeValue(v)}`
  );
  return `{${entries.join(', ')}}`;
}

/** Result of an action, or the server error code it threw, as a comparable string. */
export async function outcome(fn: () => Promise<unknown>): Promise<string> {
  try {
    return describeValue(await fn());
  } catch (err) {
    const e = err as { code?: unknown; message?: string };
    return `error:${e.code ?? e.message}`;
  }
}
