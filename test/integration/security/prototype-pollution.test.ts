/**
 * Prototype pollution (MAN-60, finding-19e18ce0). Dual-target.
 *
 * A field name, path segment, projection key, `as`/`output` name or filter key
 * comes from a caller (typically `$set: {[req.body.field]: v}`). Whatever it is,
 * it must be used as an own property: it must never reach `Object.prototype`
 * (nor `Object`), and `__proto__` / `constructor` / `prototype` must behave as
 * ordinary field names, as on mongod: stored as own fields and read back as own
 * fields.
 *
 * The sweep below runs every entry point with every hostile key and asserts two
 * things each time: `Object.prototype` is pristine, and the document holds the
 * key as an own field with the expected value. A new place that mishandles a key
 * fails here without anyone having to remember it.
 */
import { describe, it, before, after, afterEach } from 'node:test';
import assert from 'node:assert';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { pathToFileURL, fileURLToPath } from 'node:url';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
  type Document,
} from '../../test-harness.ts';

const execFileAsync = promisify(execFile);

// ---------------------------------------------------------------------------
// Object.prototype snapshot / restore
// ---------------------------------------------------------------------------

const baseline = new Map<string | symbol, PropertyDescriptor>();
for (const name of Reflect.ownKeys(Object.prototype)) {
  baseline.set(name, Object.getOwnPropertyDescriptor(Object.prototype, name)!);
}

/** What differs from the baseline, as readable strings. Empty means pristine. */
function prototypeDamage(): string[] {
  const damage: string[] = [];
  const now = new Set(Reflect.ownKeys(Object.prototype));
  for (const name of now) {
    if (!baseline.has(name)) damage.push(`added ${String(name)}`);
  }
  for (const [name, desc] of baseline) {
    if (!now.has(name)) {
      damage.push(`removed ${String(name)}`);
      continue;
    }
    const cur = Object.getOwnPropertyDescriptor(Object.prototype, name)!;
    if (
      cur.value !== desc.value ||
      cur.get !== desc.get ||
      cur.set !== desc.set ||
      cur.writable !== desc.writable ||
      cur.enumerable !== desc.enumerable ||
      cur.configurable !== desc.configurable
    ) {
      damage.push(`changed ${String(name)}`);
    }
  }
  return damage;
}

/** Undo any damage so one failure is reported once, not in every later test. */
function restorePrototype(): void {
  for (const name of Reflect.ownKeys(Object.prototype)) {
    if (!baseline.has(name)) delete (Object.prototype as Record<string | symbol, unknown>)[name];
  }
  for (const [name, desc] of baseline) {
    Object.defineProperty(Object.prototype, name, desc);
  }
  // `Object.prototype.constructor` damage is covered by the descriptor compare above.
}

function assertPristine(): void {
  assert.deepStrictEqual(prototypeDamage(), [], 'Object.prototype was changed');
  assert.strictEqual(typeof ({} as Document).hasOwnProperty, 'function');
  assert.strictEqual(({} as Document).polluted, undefined);
  assert.strictEqual(({} as Document).x, undefined);
}

// ---------------------------------------------------------------------------
// Own-property helpers
// ---------------------------------------------------------------------------

const MISSING = Symbol('missing');

/** Follow `path` through own properties only. `MISSING` when any step is not own. */
function ownAt(doc: unknown, path: string): unknown {
  let cur: unknown = doc;
  for (const part of path.split('.')) {
    if (cur === null || typeof cur !== 'object' || !Object.hasOwn(cur, part)) return MISSING;
    cur = (cur as Record<string, unknown>)[part];
  }
  return cur;
}

/** JSON text of a document holding `value` at `path`. `JSON.parse` makes an own `__proto__`. */
function nestedJson(path: string, value: unknown): string {
  const parts = path.split('.');
  let json = JSON.stringify(value);
  for (let i = parts.length - 1; i >= 0; i--) json = `{${JSON.stringify(parts[i])}:${json}}`;
  return json;
}

/** A document `{_id, ...}` holding `value` at `path` and `other: 2` beside it. */
function seeded(id: number, path: string, value: unknown): Document {
  // One JSON text, not Object.assign: assigning a `__proto__` key would run the setter.
  return JSON.parse(`{"_id":${id},"other":2,${nestedJson(path, value).slice(1)}`) as Document;
}

/** `{[key]: value}` with `key` an own property even when it is `__proto__` (the key stays dotted). */
function keyed(key: string, value: unknown): Document {
  return JSON.parse(`{${JSON.stringify(key)}:${JSON.stringify(value)}}`) as Document;
}

const HOSTILE_KEYS = [
  '__proto__.x',
  'constructor.prototype.x',
  'a.__proto__.x',
  '__proto__',
  'constructor',
  'prototype',
];
const FLAT_KEYS = HOSTILE_KEYS.filter((k) => !k.includes('.'));

// ---------------------------------------------------------------------------
// The sweep
// ---------------------------------------------------------------------------

describe(`Prototype pollution (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let openPeerClient: () => TestClient;
  let seq = 0;
  let nextId = 1;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    openPeerClient = result.openPeerClient;
    await client.connect();
  });

  after(async () => {
    restorePrototype();
    await cleanup();
  });

  afterEach(restorePrototype);

  function fresh(): { col: TestCollection; id: number; name: string } {
    const name = `pp_${seq++}`;
    return { col: client.db(dbName).collection(name), id: nextId++, name };
  }

  /** Assert `doc` holds `expected` at `key` as an own field, and the prototype is intact. */
  function assertOwn(doc: unknown, key: string, expected: unknown): void {
    assertPristine();
    const found = ownAt(doc, key);
    if (typeof expected === 'function') {
      assert.ok((expected as (v: unknown) => boolean)(found), `unexpected value at ${key}`);
    } else {
      assert.deepStrictEqual(found, expected, `${key} is not an own field with the value`);
    }
    assert.strictEqual(
      Object.getPrototypeOf(doc),
      Object.prototype,
      'document prototype was swapped'
    );
  }

  const isDate = (v: unknown) => v instanceof Date;

  // Update operators: [name, initial document extras, update document builder, expected]
  const UPDATES: Array<[string, Document, (key: string) => Document, unknown]> = [
    ['$set', {}, (k) => ({ $set: keyed(k, 1) }), 1],
    ['$inc', {}, (k) => ({ $inc: keyed(k, 5) }), 5],
    ['$rename (target)', { src: 7 }, (k) => ({ $rename: { src: k } }), 7],
    ['$push', {}, (k) => ({ $push: keyed(k, 1) }), [1]],
    ['$addToSet', {}, (k) => ({ $addToSet: keyed(k, 1) }), [1]],
    ['$min', {}, (k) => ({ $min: keyed(k, 3) }), 3],
    ['$max', {}, (k) => ({ $max: keyed(k, 3) }), 3],
    ['$mul', {}, (k) => ({ $mul: keyed(k, 3) }), 0],
    ['$currentDate', {}, (k) => ({ $currentDate: keyed(k, true) }), isDate],
  ];

  describe('update operators', () => {
    for (const [name, extras, build, expected] of UPDATES) {
      for (const key of HOSTILE_KEYS) {
        it(`updateOne ${name} on '${key}'`, async () => {
          const { col, id } = fresh();
          await col.insertOne({ _id: id, ...extras });
          await col.updateOne({ _id: id }, build(key));
          assertOwn(await col.findOne({ _id: id }), key, expected);
        });
      }
    }

    for (const key of HOSTILE_KEYS) {
      it(`updateOne $setOnInsert (upsert) on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.updateOne({ _id: id }, { $setOnInsert: keyed(key, 1) }, { upsert: true });
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`updateOne filter-seeded upsert on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.updateOne({ _id: id, ...keyed(key, 1) }, { $set: { q: 1 } }, { upsert: true });
        const doc = await col.findOne({ _id: id });
        assertOwn(doc, key, 1);
        assert.strictEqual((doc as Document).q, 1);
      });

      it(`updateMany $set on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.updateMany({ _id: id }, { $set: keyed(key, 1) });
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`findOneAndUpdate $set on '${key}' (returned and stored)`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const after = await col.findOneAndUpdate(
          { _id: id },
          { $set: keyed(key, 1) },
          { returnDocument: 'after' }
        );
        assertOwn(after, key, 1);
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`findOneAndUpdate filter-seeded upsert on '${key}'`, async () => {
        const { col, id } = fresh();
        const after = await col.findOneAndUpdate(
          { _id: id, ...keyed(key, 1) },
          { $set: { q: 1 } },
          { upsert: true, returnDocument: 'after' }
        );
        assertOwn(after, key, 1);
      });

      it(`bulkWrite updateOne on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.bulkWrite([
          { updateOne: { filter: { _id: id }, update: { $set: keyed(key, 1) } } },
        ]);
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`bulkWrite updateOne upsert on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.bulkWrite([
          {
            updateOne: {
              filter: { _id: id, ...keyed(key, 1) },
              update: { $set: { q: 1 } },
              upsert: true,
            },
          },
        ]);
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`updateOne pipeline $set on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.updateOne({ _id: id }, [{ $set: keyed(key, 1) }]);
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`updateMany pipeline $set of a dotted path through '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.updateMany({ _id: id }, [{ $set: { [`sub.${key}`]: 1 } }]);
        assertPristine();
        const sub = ownAt(await col.findOne({ _id: id }), 'sub');
        assertOwn(sub, key, 1);
      });

      it(`updateOne pipeline $unset of '${key}' removes only the own field`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        await col.updateOne({ _id: id }, [{ $unset: key }]);
        const doc = await col.findOne({ _id: id });
        assertPristine();
        assert.strictEqual(ownAt(doc, key), MISSING);
        assert.strictEqual((doc as Document).other, 2);
      });

      it(`updateOne pipeline filter-seeded upsert on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.updateOne({ _id: id, ...keyed(key, 1) }, [{ $set: { q: 1 } }], { upsert: true });
        const doc = await col.findOne({ _id: id });
        assertOwn(doc, key, 1);
        assert.strictEqual((doc as Document).q, 1);
      });

      it(`findOneAndUpdate pipeline $set on '${key}' (returned and stored)`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const after = await col.findOneAndUpdate({ _id: id }, [{ $set: keyed(key, 1) }], {
          returnDocument: 'after',
        });
        assertOwn(after, key, 1);
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`bulkWrite updateOne pipeline on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.bulkWrite([
          { updateOne: { filter: { _id: id }, update: [{ $set: keyed(key, 1) }] } },
        ]);
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });

      it(`$unset on '${key}' removes only the own field`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        await col.updateOne({ _id: id }, { $unset: keyed(key, '') });
        const doc = await col.findOne({ _id: id });
        assertPristine();
        assert.strictEqual(ownAt(doc, key), MISSING);
        assert.strictEqual((doc as Document).other, 2);
      });

      it(`$unset on '${key}' of a document that lacks it deletes nothing built in`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.updateOne({ _id: id }, { $unset: keyed(key, '') });
        assertPristine();
        const hostile = key.replace(/x$/, 'hasOwnProperty');
        await col.updateOne({ _id: id }, { $unset: keyed(hostile, '') });
        assertPristine();
      });
    }
  });

  describe('pipeline update literal documents', () => {
    // A literal field name is not a path: only the flat keys are valid names in $replaceWith.
    for (const key of FLAT_KEYS) {
      it(`updateOne pipeline $replaceWith with '${key}' as a field`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.updateOne({ _id: id }, [{ $replaceWith: keyed(key, 1) }]);
        assertOwn(await col.findOne({ _id: id }), key, 1);
      });
    }
  });

  describe('aggregation', () => {
    for (const stage of ['$addFields', '$set']) {
      for (const key of HOSTILE_KEYS) {
        it(`${stage} on '${key}'`, async () => {
          const { col, id } = fresh();
          await col.insertOne({ _id: id });
          const [doc] = await col
            .aggregate([{ $match: { _id: id } }, { [stage]: keyed(key, { $literal: 1 }) }])
            .toArray();
          assertOwn(doc, key, 1);
        });
      }
    }

    for (const key of HOSTILE_KEYS) {
      it(`$setWindowFields output on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id, v: 4 });
        const [doc] = await col
          .aggregate([
            { $match: { _id: id } },
            { $setWindowFields: { sortBy: { _id: 1 }, output: keyed(key, { $sum: '$v' }) } },
          ])
          .toArray();
        assertOwn(doc, key, 4);
      });

      it(`$project include of '${key}' (stored own field)`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        const [doc] = await col
          .aggregate([{ $match: { _id: id } }, { $project: { [key]: 1 } }])
          .toArray();
        assertOwn(doc, key, 1);
        assert.strictEqual(ownAt(doc, 'other'), MISSING);
      });

      it(`$project exclude of '${key}' (stored own field)`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        const [doc] = await col
          .aggregate([{ $match: { _id: id } }, { $project: { [key]: 0 } }])
          .toArray();
        assertPristine();
        assert.strictEqual(ownAt(doc, key), MISSING);
        assert.strictEqual((doc as Document).other, 2);
      });

      it(`$project exclude of '${key}' on a document that lacks it deletes nothing built in`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col
          .aggregate([
            { $match: { _id: id } },
            { $project: { [key.replace(/x$/, 'hasOwnProperty')]: 0 } },
          ])
          .toArray();
        assertPristine();
      });

      it(`$project with a computed value on '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const [doc] = await col
          .aggregate([{ $match: { _id: id } }, { $project: keyed(key, { $literal: 1 }) }])
          .toArray();
        assertOwn(doc, key, 1);
      });
    }

    // MAN-76: an expression field path is a caller-chosen name too. '$__proto__.a' and
    // '$constructor.x' read own fields only: a plain document gives missing, and a document
    // that stores the field as its own (JSON.parse makes an own `__proto__`) gives its value.
    // A variable name is a caller key as well. '$$__proto__', '$$constructor' and
    // '$$toString' are not variables: mongod refuses them (9 for a name starting with '_', else 17276); MangoDB must not hand back
    // the prototype member it would find by following an inherited name.
    for (const name of ['__proto__.hasOwnProperty', '__proto__', 'constructor', 'toString']) {
      it(`$project of the variable '$$${name}' reads no inherited member`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        let rows: Document[] = [];
        try {
          rows = await col
            .aggregate([{ $match: { _id: id } }, { $project: { x: `$$${name}` } }])
            .toArray();
        } catch (err) {
          assert.ok([9, 17276].includes((err as { code?: number }).code ?? 0));
        }
        assertPristine();
        for (const row of rows) assert.strictEqual(ownAt(row, 'x'), MISSING);
      });
    }

    for (const path of ['__proto__.a', 'constructor.x']) {
      it(`$project reads the field path '$${path}' as own fields only`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const [plain] = await col
          .aggregate([
            { $match: { _id: id } },
            { $project: { x: `$${path}`, y: `$$ROOT.${path}` } },
          ])
          .toArray();
        assertPristine();
        assert.strictEqual(ownAt(plain, 'x'), MISSING);
        assert.strictEqual(ownAt(plain, 'y'), MISSING);

        const { col: col2, id: id2 } = fresh();
        await col2.insertOne(seeded(id2, path, 5));
        const [stored] = await col2
          .aggregate([
            { $match: { _id: id2 } },
            { $project: { x: `$${path}`, y: `$$ROOT.${path}` } },
          ])
          .toArray();
        assertOwn(stored, 'x', 5);
        assertOwn(stored, 'y', 5);
      });

      it(`$group key '$${path}' reads own fields only`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const plain = await col
          .aggregate([{ $match: { _id: id } }, { $group: { _id: `$${path}`, n: { $sum: 1 } } }])
          .toArray();
        assertPristine();
        assert.deepStrictEqual(plain, [{ _id: null, n: 1 }]);

        const { col: col2, id: id2 } = fresh();
        await col2.insertOne(seeded(id2, path, 5));
        const stored = await col2
          .aggregate([
            { $match: { _id: id2 } },
            { $group: { _id: `$${path}`, p: { $push: `$${path}` } } },
          ])
          .toArray();
        assertPristine();
        assert.deepStrictEqual(stored, [{ _id: 5, p: [5] }]);
      });
    }

    for (const key of FLAT_KEYS) {
      it(`$group accumulator named '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const [doc] = await col
          .aggregate([
            { $match: { _id: id } },
            { $group: { _id: null, ...keyed(key, { $sum: 1 }) } },
          ])
          .toArray();
        assertOwn(doc, key, 1);
      });

      it(`$unwind includeArrayIndex named '${key}'`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id, arr: [1] });
        const [doc] = await col
          .aggregate([
            { $match: { _id: id } },
            { $unwind: { path: '$arr', includeArrayIndex: key } },
          ])
          .toArray();
        assertOwn(doc, key, 0);
      });
    }

    for (const key of HOSTILE_KEYS) {
      it(`$lookup as '${key}'`, async () => {
        const { col, id, name } = fresh();
        await col.insertOne({ _id: id });
        const [doc] = await col
          .aggregate([
            { $match: { _id: id } },
            { $lookup: { from: name, pipeline: [{ $limit: 1 }], as: key } },
          ])
          .toArray();
        assertPristine();
        const found = ownAt(doc, key);
        assert.ok(Array.isArray(found) && found.length === 1, `${key} not an own array field`);
      });
    }
  });

  describe('find projection', () => {
    for (const key of HOSTILE_KEYS) {
      it(`include of '${key}' returns the own field`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        const doc = await col.findOne({ _id: id }, { projection: { [key]: 1 } });
        assertOwn(doc, key, 1);
        assert.strictEqual(ownAt(doc, 'other'), MISSING);
      });

      it(`exclude of '${key}' removes the own field`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        const doc = await col.findOne({ _id: id }, { projection: { [key]: 0 } });
        assertPristine();
        assert.strictEqual(ownAt(doc, key), MISSING);
        assert.strictEqual((doc as Document).other, 2);
      });

      it(`exclude of '${key}' on a document that lacks it deletes nothing built in`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        await col.findOne(
          { _id: id },
          { projection: { [key.replace(/x$/, 'hasOwnProperty')]: 0 } }
        );
        await col.findOne({ _id: id }, { projection: { [key]: 0 } });
        assertPristine();
      });
    }
  });

  describe('storing and reading a document that holds the key as a field', () => {
    for (const key of HOSTILE_KEYS) {
      it(`insertOne then findOne keeps '${key}' as an own field`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        assertOwn(await col.findOne({ _id: id }), key, 1);
        const viaCursor = await col.find({ _id: id }).toArray();
        assertOwn(viaCursor[0], key, 1);
      });

      it(`'${key}' survives a restart (a new client on the same storage)`, async () => {
        const { col, id, name } = fresh();
        await col.insertOne(seeded(id, key, 1));
        const peer = openPeerClient();
        await peer.connect();
        const doc = await peer.db(dbName).collection(name).findOne({ _id: id });
        assertOwn(doc, key, 1);
      });

      it(`a filter on '${key}' matches the own field`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, key, 1));
        const found = await col.find(keyed(key, 1)).toArray();
        assertPristine();
        assert.strictEqual(found.length, 1);
      });

      it(`'${key}: {$exists: false}' matches a document without it`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const found = await col.find({ [key]: { $exists: false } }).toArray();
        assertPristine();
        assert.strictEqual(found.length, 1);
      });
    }

    it("find({'constructor.name': 'Object'}) matches no document", async () => {
      const { col, id } = fresh();
      await col.insertOne({ _id: id });
      assert.strictEqual((await col.find({ 'constructor.name': 'Object' }).toArray()).length, 0);
    });

    it('find({toString: {$exists: true}}) matches no document', async () => {
      const { col, id } = fresh();
      await col.insertOne({ _id: id });
      assert.strictEqual((await col.find({ toString: { $exists: true } }).toArray()).length, 0);
    });

    it("find({'__proto__.hasOwnProperty': {$exists: true}}) matches no document", async () => {
      const { col, id } = fresh();
      await col.insertOne({ _id: id });
      const found = await col.find({ '__proto__.hasOwnProperty': { $exists: true } }).toArray();
      assert.strictEqual(found.length, 0);
    });

    it('a sort on an inherited name does not read the prototype', async () => {
      const { col, id } = fresh();
      await col.insertMany([{ _id: id }, { _id: id + 1000 }]);
      const docs = await col.find({}).sort({ constructor: 1, _id: -1 }).toArray();
      assert.deepStrictEqual(
        docs.map((d) => d._id),
        [id + 1000, id]
      );
    });
  });

  describe('$jsonSchema treats inherited names as absent', () => {
    for (const name of ['constructor', 'toString', '__proto__']) {
      it(`required: ['${name}'] does not match a document that lacks the field`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const found = await col.find({ $jsonSchema: { required: [name] } }).toArray();
        assertPristine();
        assert.strictEqual(found.length, 0);
      });

      it(`required: ['${name}'] matches a document that holds it as an own field`, async () => {
        const { col, id } = fresh();
        await col.insertOne(seeded(id, name, 1));
        const found = await col.find({ $jsonSchema: { required: [name] } }).toArray();
        assert.strictEqual(found.length, 1);
      });

      it(`properties: {${name}: ...} does not validate an inherited value`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const found = await col
          .find({ $jsonSchema: { properties: { [name]: { bsonType: 'string' } } } })
          .toArray();
        assert.strictEqual(found.length, 1);
      });

      it(`dependencies on '${name}' are not triggered by an inherited name`, async () => {
        const { col, id } = fresh();
        await col.insertOne({ _id: id });
        const found = await col
          .find({ $jsonSchema: { dependencies: { [name]: ['nope'] } } })
          .toArray();
        assert.strictEqual(found.length, 1);
      });
    }
  });

  describe('indexes on a hostile key', () => {
    for (const key of HOSTILE_KEYS) {
      it(`createIndex on '${key}' then insert, find and update`, async () => {
        const { col, id } = fresh();
        await col.createIndex({ [key]: 1 });
        await col.insertOne(seeded(id, key, 1));
        const found = await col.find(keyed(key, 1)).toArray();
        assert.strictEqual(found.length, 1);
        await col.updateOne({ _id: id }, { $set: keyed(key, 2) });
        assertOwn(await col.findOne({ _id: id }), key, 2);
        assert.strictEqual((await col.find(keyed(key, 1)).toArray()).length, 0);
        assert.strictEqual((await col.find(keyed(key, 2)).toArray()).length, 1);
      });
    }
  });

  describe('fresh process (the ticket repros)', () => {
    const harness = pathToFileURL(
      fileURLToPath(new URL('../../test-harness.ts', import.meta.url))
    ).href;

    // Each repro runs in a child process, so a failure cannot poison sibling tests, and
    // the answer is read from a process that nothing else has touched.
    const script = `
      import { createTestClient } from ${JSON.stringify(harness)};
      const before = Object.getOwnPropertyNames(Object.prototype).sort();
      const { client, dbName, cleanup } = await createTestClient();
      await client.connect();
      const col = client.db(dbName).collection('c');
      const attempt = async (fn) => { try { await fn(); } catch {} };
      await col.insertOne({ _id: 1 });
      await attempt(() => col.updateOne({ _id: 1 }, { $set: { '__proto__.polluted': 'yes' } }));
      await attempt(() => col.updateOne({ _id: 1 }, { $set: { 'constructor.prototype.viaCtor': 'yes' } }));
      await attempt(() => col.updateOne({ _id: 2, '__proto__.x': 1 }, { $set: { q: 1 } }, { upsert: true }));
      await attempt(() => col.findOneAndUpdate({ _id: 1 }, { $set: { 'a.__proto__.viaFind': 1 } }));
      await attempt(() => col.bulkWrite([{ updateOne: { filter: { _id: 1 }, update: { $set: { '__proto__.viaBulk': 1 } } } }]));
      await attempt(() => col.aggregate([{ $addFields: { '__proto__.viaAdd': 1 } }]).toArray());
      await attempt(() => col.aggregate([{ $setWindowFields: { sortBy: { _id: 1 }, output: { '__proto__.viaWin': { $sum: 1 } } } }]).toArray());
      await attempt(() => col.updateOne({ _id: 1 }, { $unset: { '__proto__.hasOwnProperty': '' } }));
      await attempt(() => col.find({}, { projection: { '__proto__.toString': 0 } }).toArray());
      const after = Object.getOwnPropertyNames(Object.prototype).sort();
      const probe = {};
      console.log(JSON.stringify({
        before, after,
        polluted: probe.polluted, viaCtor: probe.viaCtor, x: probe.x, viaFind: probe.viaFind,
        viaBulk: probe.viaBulk, viaAdd: probe.viaAdd, viaWin: probe.viaWin,
        hasOwnProperty: typeof probe.hasOwnProperty, toString: typeof probe.toString,
      }));
      await cleanup();
    `;

    it('leaves Object.prototype unchanged after every headline repro', async () => {
      const { stdout } = await execFileAsync(
        process.execPath,
        ['--experimental-strip-types', '--no-warnings', '--input-type=module', '-e', script],
        { env: process.env, timeout: 60_000 }
      );
      const out = JSON.parse(stdout.trim().split('\n').pop()!) as Record<string, unknown>;
      assert.deepStrictEqual(out.after, out.before, 'Object.prototype gained or lost properties');
      for (const k of ['polluted', 'viaCtor', 'x', 'viaFind', 'viaBulk', 'viaAdd', 'viaWin']) {
        assert.strictEqual(out[k], undefined, `({}).${k} is set`);
      }
      assert.strictEqual(out.hasOwnProperty, 'function');
      assert.strictEqual(out.toString, 'function');
    });
  });
});
