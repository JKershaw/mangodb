/**
 * Values for the BSON-order tables (MAN-69): one document per BSON kind, and one operand per
 * kind. Used by the three tests that pin the one order (`indexes/bson-types.test.ts`,
 * `bson/mixed-sort.test.ts`, `update/min-max-types.test.ts`) and by the script that takes their
 * expected results from a real server (`generate-order-tables.ts`).
 *
 * Values are made by the second copy of `bson` (the one the `mongodb` driver loads), which both
 * the driver and MangoDB accept, so one fixture serves both targets.
 */
import { describeValue, foreignBson as F } from './bson-helpers.ts';

export interface Kind {
  /** Stable name, used as the key in the expected tables */
  name: string;
  /** A new value of this kind; absent for a document that has no field */
  make: (() => unknown) | null;
  /**
   * A document the range operators leave out: null, a missing field and an array in a range
   * are the next ticket's (their matching differs from the server's on purpose until then).
   */
  bystander?: boolean;
  /** A regex is not a value of a range operator or `$ne`: the server refuses it (BadValue) */
  noRange?: boolean;
}

const D = new Date('2024-03-04T05:06:07.008Z');

/** One document per kind, in `_id` order (the first kind is `_id` 1). */
export const KINDS: Kind[] = [
  { name: 'minKey', make: () => new F.MinKey() },
  { name: 'null', make: () => null, bystander: true },
  { name: 'missing', make: null, bystander: true },
  { name: 'int', make: () => 5 },
  { name: 'double', make: () => 1.5 },
  { name: 'negative', make: () => -3 },
  { name: 'nan', make: () => NaN },
  { name: 'infinity', make: () => Infinity },
  { name: 'long', make: () => F.Long.fromString('9007199254740993') },
  { name: 'decimal', make: () => F.Decimal128.fromString('1.50') },
  { name: 'decimalBig', make: () => F.Decimal128.fromString('9007199254740993') },
  { name: 'string', make: () => 'abc' },
  { name: 'stringNumeric', make: () => '5' },
  { name: 'object9', make: () => ({ a: 9 }) },
  { name: 'object10', make: () => ({ a: 10 }) },
  { name: 'array', make: () => [7, 'q'], bystander: true },
  { name: 'binary1', make: () => Buffer.from([1]) },
  { name: 'binary00', make: () => Buffer.from([0, 0]) },
  { name: 'objectId', make: () => new F.ObjectId('507f1f77bcf86cd799439011') },
  { name: 'true', make: () => true },
  { name: 'false', make: () => false },
  { name: 'date', make: () => D },
  { name: 'timestamp', make: () => new F.Timestamp({ t: 1700000000, i: 7 }) },
  { name: 'regex', make: () => /ab+c/i, noRange: true },
  { name: 'bsonRegex', make: () => new F.BSONRegExp('abd', 'i'), noRange: true },
  { name: 'maxKey', make: () => new F.MaxKey() },
];

/** The documents of a table: `_id` is the 1-based position in `KINDS`. */
export function fixtureDocs(options: { withoutBystanders?: boolean; withoutArray?: boolean } = {}) {
  const docs: Record<string, unknown>[] = [];
  KINDS.forEach((kind, i) => {
    if (options.withoutBystanders && kind.bystander) return;
    if (options.withoutArray && kind.name === 'array') return;
    docs.push(kind.make ? { _id: i + 1, v: kind.make() } : { _id: i + 1 });
  });
  return docs;
}

/** Kinds usable as the operand of a filter or an update: everything with a value. */
export const OPERAND_KINDS = KINDS.filter((k) => k.make !== null && k.name !== 'array');

/** The names of the operand kinds that are not bystanders: the operands of range operators. */
export const RANGE_OPERAND_KINDS = OPERAND_KINDS.filter((k) => !k.bystander && !k.noRange);

/** Operands of `$ne`: every kind but a regex */
const RANGE_OR_BYSTANDER = OPERAND_KINDS.filter((k) => !k.noRange);

export const COMPARISON_OPS = ['$eq', '$gt', '$gte', '$lt', '$lte', '$ne'] as const;

/** The `$in` rows: one operand each, and one list across several kinds. */
export const IN_LISTS: Record<string, () => unknown[]> = {
  ...Object.fromEntries(OPERAND_KINDS.map((k) => [k.name, () => [k.make!()]])),
  mixed: () => [5, 'abc', new F.ObjectId('507f1f77bcf86cd799439011'), null],
};

/** Every filter of the index-vs-scan table: key `<op>:<operand>` and its filter on `v`. */
export function tableFilters(): {
  key: string;
  ranged: boolean;
  filter: Record<string, unknown>;
}[] {
  const out: { key: string; ranged: boolean; filter: Record<string, unknown> }[] = [];
  for (const op of COMPARISON_OPS) {
    const ranged = op !== '$eq' && op !== '$ne';
    for (const kind of ranged
      ? RANGE_OPERAND_KINDS
      : op === '$ne'
        ? RANGE_OR_BYSTANDER
        : OPERAND_KINDS) {
      out.push({ key: `${op}:${kind.name}`, ranged, filter: { v: { [op]: kind.make!() } } });
    }
  }
  for (const [name, list] of Object.entries(IN_LISTS)) {
    out.push({ key: `$in:${name}`, ranged: false, filter: { v: { $in: list() } } });
  }
  return out;
}

/** What the `$min`/`$max` tables need of a collection: the driver's and MangoDB's both fit. */
export interface PairCollection {
  deleteMany(filter: object): Promise<unknown>;
  insertOne(doc: never): Promise<unknown>;
  updateOne(filter: never, update: never): Promise<unknown>;
  findOne(filter: never): Promise<Record<string, unknown> | null>;
}

/** Each kind as the target returns it (what an update's result is compared with). */
export async function readBackKinds(c: PairCollection): Promise<Record<string, string>> {
  const out: Record<string, string> = {};
  for (const kind of KINDS) {
    if (!kind.make) continue;
    await c.deleteMany({});
    await c.insertOne({ _id: 1, v: kind.make() } as never);
    out[kind.name] = describeValue((await c.findOne({ _id: 1 } as never))!.v);
  }
  return out;
}

/**
 * What `{ [op]: { v: operand } }` does to a document whose `v` is `current` (or missing):
 * `operand` if it wrote the operand, `current` if it left the value, `missing` if the field is
 * still absent, `same` if the two read back alike so nothing can tell.
 */
export async function minMaxOutcome(
  c: PairCollection,
  op: '$min' | '$max',
  current: Kind,
  operand: Kind,
  readBack: Record<string, string>
): Promise<string> {
  await c.deleteMany({});
  await c.insertOne({ _id: 1, ...(current.make ? { v: current.make() } : {}) } as never);
  await c.updateOne({ _id: 1 } as never, { [op]: { v: operand.make!() } } as never);
  const after = (await c.findOne({ _id: 1 } as never))!;
  if (!('v' in after) || after.v === undefined) return 'missing';
  const now = describeValue(after.v);
  const isCurrent = current.make !== null && now === readBack[current.name];
  const isOperand = now === readBack[operand.name];
  if (isCurrent && isOperand) return 'same';
  return isOperand ? 'operand' : isCurrent ? 'current' : `other:${now}`;
}

/** The `_id` of the array document: it makes an index multikey, which no query uses. */
export const ARRAY_ID = KINDS.findIndex((k) => k.name === 'array') + 1;
