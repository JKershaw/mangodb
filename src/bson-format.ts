/**
 * Render values the way the server prints BSON in error messages
 * (`BSONElement::toString`), e.g. `{ a: "x", b: ObjectId('...') }`.
 *
 * JavaScript numbers are rendered as the driver would encode them: an integer
 * in the int32 range is an `int`, anything else (including -0) a `double`.
 */
import { binaryParts, isBinaryValue } from './document-utils.ts';

type Tagged = { _bsontype?: string };

function bsonTag(value: unknown): string | undefined {
  return typeof value === 'object' && value !== null ? (value as Tagged)._bsontype : undefined;
}

function isInt32(value: number): boolean {
  return (
    Number.isInteger(value) && !Object.is(value, -0) && value >= -2147483648 && value <= 2147483647
  );
}

/** A double, printed like the server's `%.16g` plus a `.0` on integral values. */
export function formatDouble(value: number): string {
  if (Number.isNaN(value)) return 'nan';
  if (value === Infinity) return 'inf';
  if (value === -Infinity) return '-inf';
  if (value === 0) return Object.is(value, -0) ? '-0.0' : '0.0';

  const [mantissa, exp] = value.toExponential(15).split('e');
  const exponent = Number(exp);
  let out: string;
  if (exponent < -4 || exponent >= 16) {
    const m = mantissa.includes('.') ? mantissa.replace(/0+$/, '').replace(/\.$/, '') : mantissa;
    const sign = exponent < 0 ? '-' : '+';
    out = `${m}e${sign}${String(Math.abs(exponent)).padStart(2, '0')}`;
  } else {
    out = value.toFixed(Math.max(0, 15 - exponent));
    if (out.includes('.')) out = out.replace(/0+$/, '').replace(/\.$/, '');
  }
  if (!/[.e]/.test(out)) out += '.0';
  return out;
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, '0'))
    .join('')
    .toUpperCase();
}

/** One BSON value as the server prints it. */
export function formatBsonValue(value: unknown): string {
  if (value === null) return 'null';
  if (value === undefined) return 'undefined';
  if (typeof value === 'number') return isInt32(value) ? String(value) : formatDouble(value);
  if (typeof value === 'bigint') return String(value);
  if (typeof value === 'boolean') return String(value);
  if (typeof value === 'string') return `"${value}"`;
  if (value instanceof Date) return `new Date(${value.getTime()})`;
  if (value instanceof RegExp) return `/${value.source}/${value.flags}`;
  if (Array.isArray(value)) {
    return value.length === 0 ? '[]' : `[ ${value.map(formatBsonValue).join(', ')} ]`;
  }
  if (isBinaryValue(value)) {
    const { bytes, subType } = binaryParts(value);
    return `BinData(${subType}, ${hex(bytes)})`;
  }
  const tag = bsonTag(value);
  if (tag === 'ObjectId' || tag === 'ObjectID') {
    return `ObjectId('${(value as { toHexString(): string }).toHexString()}')`;
  }
  if (tag === 'Long' || tag === 'Int32' || tag === 'Decimal128') return String(value);
  if (tag === 'Double') return formatDouble((value as { value: number }).value);
  if (tag === 'Timestamp') {
    const ts = value as { t: number; i: number };
    return `Timestamp(${ts.t}, ${ts.i})`;
  }
  if (tag === 'BSONRegExp') {
    const re = value as { pattern: string; options: string };
    return `/${re.pattern}/${re.options}`;
  }
  if (tag === 'MinKey') return 'MinKey';
  if (tag === 'MaxKey') return 'MaxKey';
  return formatBsonDocument(value as Record<string, unknown>);
}

/** A document as the server prints it: `{ a: 1, b: "x" }`, or `{}`. */
export function formatBsonDocument(doc: Record<string, unknown>): string {
  const entries = Object.entries(doc).filter(([, v]) => v !== undefined);
  if (entries.length === 0) return '{}';
  return `{ ${entries.map(([k, v]) => `${k}: ${formatBsonValue(v)}`).join(', ')} }`;
}

/** The server's type name for a value (`$type` alias), e.g. `int`, `objectId`. */
export function bsonTypeName(value: unknown): string {
  if (value === null) return 'null';
  if (value === undefined) return 'missing';
  if (typeof value === 'number') return isInt32(value) ? 'int' : 'double';
  if (typeof value === 'bigint') return 'long';
  if (typeof value === 'boolean') return 'bool';
  if (typeof value === 'string') return 'string';
  if (value instanceof Date) return 'date';
  if (value instanceof RegExp) return 'regex';
  if (Array.isArray(value)) return 'array';
  if (isBinaryValue(value)) return 'binData';
  switch (bsonTag(value)) {
    case 'ObjectId':
    case 'ObjectID':
      return 'objectId';
    case 'Long':
      return 'long';
    case 'Int32':
      return 'int';
    case 'Double':
      return 'double';
    case 'Decimal128':
      return 'decimal';
    case 'Timestamp':
      return 'timestamp';
    case 'BSONRegExp':
      return 'regex';
    case 'MinKey':
      return 'minKey';
    case 'MaxKey':
      return 'maxKey';
    default:
      return 'object';
  }
}
