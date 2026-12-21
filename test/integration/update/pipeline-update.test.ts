/**
 * Pipeline-style updates (MAN-73, finding-1d9d7d93): `update` is an array of
 * $addFields/$set, $project/$unset, $replaceRoot/$replaceWith stages.
 *
 * Before this, `updateMany({}, [{ $set: ... }])` matched documents and changed
 * nothing, with no error. Every expected value here was probed on mongod 8.2; the
 * same assertions run on both targets (set MONGODB_URI for MongoDB).
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
  type TestCollection,
  type Document,
} from '../../test-harness.ts';

type Failure = {
  name?: string;
  code?: number;
  codeName?: string;
  message: string;
  writeErrors?: { code: number; errmsg: string }[];
};

/** The error a call rejects with (the test fails if it resolves). */
async function failure(call: Promise<unknown>): Promise<Failure> {
  try {
    await call;
  } catch (e) {
    return e as Failure;
  }
  assert.fail('expected the call to throw');
}

const NOT_ALLOWED = (stage: string): string =>
  `${stage} is not allowed to be used within an update`;

describe(`Pipeline-style updates (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let counter = 0;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  async function fresh(
    docs: Document[] = [
      { _id: 1, q: 5 },
      { _id: 2, q: 0 },
    ]
  ): Promise<TestCollection> {
    const coll = client.db(dbName).collection(`pipe_${counter++}`);
    if (docs.length > 0) await coll.insertMany(docs);
    return coll;
  }
  const all = (coll: TestCollection): Promise<Document[]> =>
    coll.find({}).sort({ _id: 1 }).toArray();

  describe('applies the pipeline to the stored documents', () => {
    const witness = [{ $set: { s: { $cond: [{ $gt: ['$q', 0] }, 'in', 'out'] } } }];
    const stored = [
      { _id: 1, q: 5, s: 'in' },
      { _id: 2, q: 0, s: 'out' },
      { _id: 3, q: 2, s: 'in' },
    ];
    const docs = (): Document[] => [
      { _id: 1, q: 5 },
      { _id: 2, q: 0 },
      { _id: 3, q: 2 },
    ];

    it('updateMany: the filed witness changes every matched document', async () => {
      const coll = await fresh(docs());
      const r = await coll.updateMany({}, witness);
      assert.strictEqual(r.matchedCount, 3);
      assert.strictEqual(r.modifiedCount, 3);
      assert.deepStrictEqual(await all(coll), stored);
    });

    it('updateOne: changes the first match only', async () => {
      const coll = await fresh(docs());
      const r = await coll.updateOne({}, witness);
      assert.strictEqual(r.matchedCount, 1);
      assert.strictEqual(r.modifiedCount, 1);
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5, s: 'in' },
        { _id: 2, q: 0 },
        { _id: 3, q: 2 },
      ]);
    });

    it('findOneAndUpdate: returns the document before or after', async () => {
      const coll = await fresh(docs());
      assert.deepStrictEqual(await coll.findOneAndUpdate({ _id: 1 }, witness), { _id: 1, q: 5 });
      assert.deepStrictEqual(
        await coll.findOneAndUpdate({ _id: 2 }, witness, { returnDocument: 'after' }),
        { _id: 2, q: 0, s: 'out' }
      );
    });

    it('findOneAndUpdate: honours sort', async () => {
      const coll = await fresh(docs());
      await coll.findOneAndUpdate({}, witness, { sort: { q: -1 } });
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5, s: 'in' },
        { _id: 2, q: 0 },
        { _id: 3, q: 2 },
      ]);
    });

    it('bulkWrite updateOne and updateMany', async () => {
      const coll = await fresh(docs());
      const r = await coll.bulkWrite([
        { updateOne: { filter: { _id: 1 }, update: [{ $set: { a: 1 } }] } },
        { updateMany: { filter: {}, update: witness } },
      ]);
      assert.strictEqual(r.matchedCount, 4);
      assert.strictEqual(r.modifiedCount, 4);
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5, a: 1, s: 'in' },
        { _id: 2, q: 0, s: 'out' },
        { _id: 3, q: 2, s: 'in' },
      ]);
    });

    it('runs the stages in order: $set, $unset, $project, $replaceWith, $replaceRoot', async () => {
      const coll = await fresh([{ _id: 1, q: 5, a: [1, 2], n: { m: 1 } }]);
      await coll.updateOne({}, [
        { $set: { t: { $add: ['$q', 1] } } },
        { $unset: 'a' },
        { $set: { u: '$t' } },
      ]);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, q: 5, n: { m: 1 }, t: 6, u: 6 }]);
      await coll.updateOne({}, [{ $project: { q: 1, dbl: { $multiply: ['$q', 2] } } }]);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, q: 5, dbl: 10 }]);
      await coll.updateOne({}, [{ $replaceWith: { w: '$dbl' } }]);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, w: 10 }]);
      await coll.updateOne({}, [{ $replaceRoot: { newRoot: { z: '$w' } } }]);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, z: 10 }]);
      await coll.updateOne({}, [{ $unset: ['z'] }, { $addFields: { y: 1 } }]);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, y: 1 }]);
    });

    it('does not write when nothing matches', async () => {
      const coll = await fresh(docs());
      const r = await coll.updateMany({ _id: 99 }, witness);
      assert.strictEqual(r.matchedCount, 0);
      assert.strictEqual(r.modifiedCount, 0);
      assert.deepStrictEqual(await all(coll), docs());
    });
  });

  describe('modifiedCount is by document equality', () => {
    it('a no-op pipeline matches and modifies nothing', async () => {
      const coll = await fresh();
      const r = await coll.updateMany({}, [{ $set: { q: '$q' } }]);
      assert.strictEqual(r.matchedCount, 2);
      assert.strictEqual(r.modifiedCount, 0);
    });

    it('$unset of a missing field and $set from a missing field modify nothing', async () => {
      const coll = await fresh();
      assert.strictEqual((await coll.updateMany({}, [{ $unset: 'nope' }])).modifiedCount, 0);
      assert.strictEqual((await coll.updateMany({}, [{ $set: { z: '$nope' } }])).modifiedCount, 0);
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5 },
        { _id: 2, q: 0 },
      ]);
    });

    it('counts only the documents that changed', async () => {
      const coll = await fresh([
        { _id: 1, q: 5, flag: true },
        { _id: 2, q: 0 },
      ]);
      const r = await coll.updateMany({}, [{ $set: { flag: { $gt: ['$q', 0] } } }]);
      assert.strictEqual(r.matchedCount, 2);
      assert.strictEqual(r.modifiedCount, 1);
    });
  });

  describe('_id', () => {
    it('an _id the pipeline changes is refused with code 66 (update)', async () => {
      const coll = await fresh();
      for (const [id, text] of [
        [7, '7'],
        ['other', '"other"'],
      ] as const) {
        const e = await failure(coll.updateOne({ _id: 1 }, [{ $set: { _id: id } }]));
        assert.strictEqual(e.code, 66);
        assert.strictEqual(
          e.message,
          `Plan executor error during update :: caused by :: After applying the update, the (immutable) field '_id' was found to have been altered to _id: ${text}`
        );
      }
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5 },
        { _id: 2, q: 0 },
      ]);
    });

    it('is refused by $replaceRoot, findOneAndUpdate (findAndModify) and bulk', async () => {
      const coll = await fresh();
      const e1 = await failure(
        coll.updateOne({ _id: 1 }, [{ $replaceRoot: { newRoot: { _id: 9, k: 1 } } }])
      );
      assert.strictEqual(e1.code, 66);
      assert.match(e1.message, /altered to _id: 9$/);

      const e2 = await failure(coll.findOneAndUpdate({ _id: 1 }, [{ $set: { _id: 7 } }]));
      assert.strictEqual(e2.code, 66);
      assert.strictEqual(e2.codeName, 'ImmutableField');
      assert.strictEqual(
        e2.message,
        "Plan executor error during findAndModify :: caused by :: After applying the update, the (immutable) field '_id' was found to have been altered to _id: 7"
      );

      const e3 = await failure(
        coll.bulkWrite([{ updateOne: { filter: { _id: 1 }, update: [{ $set: { _id: 7 } }] } }])
      );
      assert.strictEqual(e3.writeErrors?.[0].code, 66);
      assert.match(e3.writeErrors?.[0].errmsg ?? '', /altered to _id: 7$/);
    });

    it('an _id that nothing matches is not checked', async () => {
      const coll = await fresh();
      const r = await coll.updateOne({ _id: 99 }, [{ $set: { _id: 7 } }]);
      assert.strictEqual(r.matchedCount, 0);
    });

    it('setting _id to its own value is a no-op', async () => {
      const coll = await fresh();
      const r = await coll.updateOne({ _id: 1 }, [{ $set: { _id: 1 } }]);
      assert.strictEqual(r.matchedCount, 1);
      assert.strictEqual(r.modifiedCount, 0);
    });

    it('an _id the pipeline removes is put back, and the document counts as modified', async () => {
      const coll = await fresh([{ _id: 1, q: 5, a: [1] }]);
      const r1 = await coll.updateOne({ _id: 1 }, [{ $unset: '_id' }]);
      assert.strictEqual(r1.modifiedCount, 1);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, q: 5, a: [1] }]);

      const r2 = await coll.updateOne({ _id: 1 }, [{ $project: { _id: 0, q: 1 } }]);
      assert.strictEqual(r2.modifiedCount, 1);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, q: 5 }]);

      await coll.updateOne({ _id: 1 }, [{ $replaceWith: { k: 1 } }]);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, k: 1 }]);
    });
  });

  describe('the pipeline is checked before any document is matched', () => {
    const STAGES: [Document, string][] = [
      [{ $match: { q: 1 } }, NOT_ALLOWED('$match')],
      [{ $group: { _id: null } }, NOT_ALLOWED('$group')],
      [{ $sort: { q: 1 } }, NOT_ALLOWED('$sort')],
      [{ $limit: 1 }, NOT_ALLOWED('$limit')],
      [{ $skip: 1 }, NOT_ALLOWED('$skip')],
      [{ $unwind: '$a' }, NOT_ALLOWED('$unwind')],
      [
        { $lookup: { from: 'x', localField: 'a', foreignField: 'b', as: 'z' } },
        NOT_ALLOWED('$lookup'),
      ],
      [{ $out: 'zz' }, NOT_ALLOWED('$out')],
      [{ $redact: '$$KEEP' }, NOT_ALLOWED('$redact')],
      [{ $sample: { size: 1 } }, NOT_ALLOWED('$sample')],
      // The server rewrites these stages before it checks them, and names what they became.
      [{ $count: 'n' }, NOT_ALLOWED('$group')],
      [{ $sortByCount: '$q' }, NOT_ALLOWED('$group')],
      [{ $bucket: { groupBy: '$q', boundaries: [0, 9] } }, NOT_ALLOWED('$group')],
    ];

    for (const [stage, message] of STAGES) {
      const name = Object.keys(stage)[0];

      it(`${name} throws code 72 from updateOne, updateMany, findOneAndUpdate and bulk, matching nothing`, async () => {
        const coll = await fresh();
        const filter = { _id: 99 };
        const one = await failure(coll.updateOne(filter, [stage]));
        assert.strictEqual(one.code, 72);
        assert.strictEqual(one.message, message);
        // A write error: the driver gives it no codeName.
        assert.strictEqual(one.codeName, undefined);

        const many = await failure(coll.updateMany(filter, [stage]));
        assert.strictEqual(many.code, 72);
        assert.strictEqual(many.message, message);

        const fau = await failure(coll.findOneAndUpdate(filter, [stage]));
        assert.strictEqual(fau.code, 72);
        assert.strictEqual(fau.codeName, 'InvalidOptions');
        assert.strictEqual(fau.message, message);

        const bulk = await failure(coll.bulkWrite([{ updateMany: { filter, update: [stage] } }]));
        assert.strictEqual(bulk.name, 'MongoBulkWriteError');
        assert.strictEqual(bulk.writeErrors?.[0].code, 72);
        assert.strictEqual(bulk.writeErrors?.[0].errmsg, message);
      });
    }

    it('a disallowed stage leaves the collection untouched even when documents match', async () => {
      const coll = await fresh();
      const e = await failure(coll.updateMany({}, [{ $set: { z: 1 } }, { $match: { q: 1 } }]));
      assert.strictEqual(e.code, 72);
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5 },
        { _id: 2, q: 0 },
      ]);
    });

    it('$documents is refused with code 73', async () => {
      const coll = await fresh();
      const e = await failure(coll.updateOne({ _id: 99 }, [{ $documents: [{ x: 1 }] }]));
      assert.strictEqual(e.code, 73);
      assert.strictEqual(
        e.message,
        "'$documents' can only be run with database or cluster-level aggregation {aggregate: 1}"
      );
    });

    it('a stage the server does not know is code 40324, with its codeName', async () => {
      const coll = await fresh();
      const message = "Unrecognized pipeline stage name: '$bogus'";
      const one = await failure(coll.updateOne({ _id: 99 }, [{ $bogus: 1 }]));
      assert.strictEqual(one.code, 40324);
      assert.strictEqual(one.codeName, 'Location40324');
      assert.strictEqual(one.message, message);
      const fau = await failure(coll.findOneAndUpdate({ _id: 99 }, [{ $bogus: 1 }]));
      assert.strictEqual(fau.code, 40324);
      assert.strictEqual(fau.message, message);
      // An unknown stage is checked before a disallowed one, in either order.
      const mixed = await failure(coll.updateOne({ _id: 99 }, [{ $match: {} }, { $bogus: 1 }]));
      assert.strictEqual(mixed.code, 40324);
      // $setOnInsert is an operator, not a stage
      const op = await failure(
        coll.updateOne({ _id: 99 }, [{ $setOnInsert: { z: 1 } }], { upsert: true })
      );
      assert.strictEqual(op.code, 40324);
      assert.strictEqual(op.message, "Unrecognized pipeline stage name: '$setOnInsert'");
    });

    it('a stage with two fields is code 40323', async () => {
      const coll = await fresh();
      const e = await failure(coll.updateOne({ _id: 99 }, [{ $set: { z: 1 }, $unset: 'a' }]));
      assert.strictEqual(e.code, 40323);
      assert.strictEqual(e.codeName, 'Location40323');
      assert.strictEqual(
        e.message,
        'A pipeline stage specification object must contain exactly one field.'
      );
    });

    it('a stage that is not an object is code 14 once the driver lets the array through', async () => {
      const coll = await fresh();
      const e = await failure(coll.updateOne({ _id: 99 }, [{ $set: { z: 1 } }, 5 as never]));
      assert.strictEqual(e.code, 14);
      assert.strictEqual(e.codeName, 'TypeMismatch');
      assert.strictEqual(e.message, "Each element of the 'pipeline' array must be an object");
    });

    it('the pipeline parse errors of an allowed stage are raised although nothing matches', async () => {
      const coll = await fresh();
      const e = await failure(coll.updateOne({ _id: 99 }, [{ $project: {} }]));
      assert.strictEqual(e.code, 51272);
      assert.strictEqual(
        e.message,
        'Invalid $project :: caused by :: projection specification must have at least one field'
      );
    });
  });

  describe("the empty pipeline is the driver's error", () => {
    // The server accepts []; the driver refuses it before sending anything, with no code.
    const driverError = (e: Failure): void => {
      assert.strictEqual(e.name, 'MongoInvalidArgumentError');
      assert.strictEqual(e.message, 'Update document requires atomic operators');
      assert.strictEqual(e.code, undefined);
    };

    it('updateOne, updateMany and findOneAndUpdate refuse [] whether or not anything matches', async () => {
      const coll = await fresh();
      for (const filter of [{ _id: 1 }, { _id: 99 }]) {
        driverError(await failure(coll.updateOne(filter, [])));
        driverError(await failure(coll.updateMany(filter, [])));
        driverError(await failure(coll.findOneAndUpdate(filter, [])));
      }
    });

    it('refuses an array with no stage whose first key is an operator', async () => {
      const coll = await fresh();
      driverError(await failure(coll.updateOne({ _id: 1 }, [{ a: 1 }])));
      driverError(await failure(coll.updateOne({ _id: 1 }, [5 as never])));
      driverError(await failure(coll.updateOne({ _id: 1 }, [{}])));
      // One operator stage is enough for the driver; the server then reads the rest.
      const e = await failure(coll.updateOne({ _id: 99 }, [{ a: 1 }, { $set: { z: 1 } }]));
      assert.strictEqual(e.code, 40324);
      assert.strictEqual(e.message, "Unrecognized pipeline stage name: 'a'");
    });

    it('bulkWrite refuses it before it runs any operation', async () => {
      const coll = await fresh();
      const e = await failure(
        coll.bulkWrite([
          { updateOne: { filter: { _id: 1 }, update: { $set: { done: 1 } } } },
          { updateOne: { filter: { _id: 1 }, update: [] } },
        ])
      );
      driverError(e);
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5 },
        { _id: 2, q: 0 },
      ]);
      driverError(
        await failure(coll.bulkWrite([{ updateMany: { filter: {}, update: [{ a: 1 }] } }]))
      );
    });
  });

  describe('arrayFilters cannot go with a pipeline', () => {
    const UPDATE_TEXT = 'arrayFilters may not be specified for pipeline-style updates';
    const FAM_TEXT = "Cannot specify 'arrayFilters' and a pipeline update";
    const pipeline = [{ $set: { z: 1 } }];
    const arrayFilters = [{ x: 1 }];

    it('updateOne, updateMany and bulk: code 9, whether or not anything matches', async () => {
      const coll = await fresh();
      for (const filter of [{ _id: 1 }, { _id: 99 }]) {
        const one = await failure(coll.updateOne(filter, pipeline, { arrayFilters }));
        assert.strictEqual(one.code, 9);
        assert.strictEqual(one.message, UPDATE_TEXT);
        assert.strictEqual(one.codeName, undefined);
        const many = await failure(coll.updateMany(filter, pipeline, { arrayFilters }));
        assert.strictEqual(many.code, 9);
        assert.strictEqual(many.message, UPDATE_TEXT);
        const bulk = await failure(
          coll.bulkWrite([{ updateOne: { filter, update: pipeline, arrayFilters } }])
        );
        assert.strictEqual(bulk.writeErrors?.[0].code, 9);
        assert.strictEqual(bulk.writeErrors?.[0].errmsg, UPDATE_TEXT);
      }
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, q: 5 },
        { _id: 2, q: 0 },
      ]);
    });

    it('findOneAndUpdate: code 9 FailedToParse, with the findAndModify text', async () => {
      const coll = await fresh();
      const e = await failure(coll.findOneAndUpdate({ _id: 1 }, pipeline, { arrayFilters }));
      assert.strictEqual(e.code, 9);
      assert.strictEqual(e.codeName, 'FailedToParse');
      assert.strictEqual(e.message, FAM_TEXT);
    });

    it('an empty arrayFilters is accepted', async () => {
      const coll = await fresh();
      const r = await coll.updateOne({ _id: 1 }, pipeline, { arrayFilters: [] });
      assert.strictEqual(r.modifiedCount, 1);
    });

    it('is checked after the stage shape and before a disallowed stage', async () => {
      const coll = await fresh();
      const filter = { _id: 99 };
      const match = await failure(coll.updateOne(filter, [{ $match: {} }], { arrayFilters }));
      assert.strictEqual(match.code, 9);
      const bogus = await failure(coll.updateOne(filter, [{ $bogus: 1 }], { arrayFilters }));
      assert.strictEqual(bogus.code, 40324);
    });
  });

  describe('$$NOW and $$CLUSTER_TIME', () => {
    it('one $$NOW, a Date, for every document of one call', async () => {
      const coll = await fresh([{ _id: 1 }, { _id: 2 }, { _id: 3 }]);
      await coll.updateMany({}, [{ $set: { t: '$$NOW' } }]);
      const docs = await all(coll);
      assert.ok(docs.every((d) => d.t instanceof Date));
      assert.ok(docs.every((d) => (d.t as Date).getTime() === (docs[0].t as Date).getTime()));
    });

    it('$$NOW is a Date through findOneAndUpdate, bulk and an upsert', async () => {
      const coll = await fresh();
      const out = await coll.findOneAndUpdate({ _id: 1 }, [{ $set: { t: '$$NOW' } }], {
        returnDocument: 'after',
      });
      assert.ok(out?.t instanceof Date);
      await coll.bulkWrite([{ updateMany: { filter: {}, update: [{ $set: { t: '$$NOW' } }] } }]);
      assert.ok((await all(coll)).every((d) => d.t instanceof Date));
      await coll.updateOne({ k: 1 }, [{ $set: { t: '$$NOW' } }], { upsert: true });
      assert.ok((await coll.findOne({ k: 1 }))?.t instanceof Date);
    });

    it('$$CLUSTER_TIME is an error in an update on a standalone server (code 10071200)', async () => {
      // A fresh standalone mongod 8.3 refuses the variable in an update, as in aggregate; the
      // same server answered with a fixed Timestamp later in a long suite run (8.2 always did), so
      // the server is allowed either answer. MangoDB is a standalone server and always refuses.
      const coll = await fresh();
      let failed: Failure | undefined;
      try {
        await coll.updateMany({}, [{ $set: { t: '$$CLUSTER_TIME' } }]);
      } catch (e) {
        failed = e as Failure;
      }
      if (failed === undefined) {
        assert.ok(isMongoDBMode(), 'MangoDB must refuse $$CLUSTER_TIME');
        const docs = await all(coll);
        assert.ok(docs.every((d) => (d.t as { _bsontype?: string })?._bsontype === 'Timestamp'));
        return;
      }
      assert.strictEqual(failed.code, 10071200);
      assert.strictEqual(
        failed.message,
        'system variable $$CLUSTER_TIME is not available in standalone mode'
      );
    });

    it('$$CLUSTER_TIME is an error in aggregate on a standalone server (code 10071200)', async () => {
      const coll = await fresh();
      const e = await failure(
        coll.aggregate([{ $set: { t: '$$CLUSTER_TIME' } }]).toArray() as Promise<unknown>
      );
      assert.strictEqual(e.code, 10071200);
      assert.strictEqual(
        e.message,
        'system variable $$CLUSTER_TIME is not available in standalone mode'
      );
    });
  });

  describe('upsert', () => {
    it("starts from the filter's equality fields, and generates an _id", async () => {
      const coll = await fresh([]);
      const r = await coll.updateOne({ k: 1, j: { $gt: 3 } }, [{ $set: { z: 'x' } }], {
        upsert: true,
      });
      assert.strictEqual(r.upsertedCount, 1);
      assert.strictEqual(r.matchedCount, 0);
      const docs = await all(coll);
      assert.strictEqual(docs.length, 1);
      const { _id, ...rest } = docs[0];
      assert.deepStrictEqual(rest, { k: 1, z: 'x' });
      assert.deepStrictEqual(_id, r.upsertedId);
    });

    it('the pipeline sees the filter fields', async () => {
      const coll = await fresh([]);
      await coll.updateOne({ k: 5 }, [{ $set: { z: { $add: ['$k', 1] } } }], { upsert: true });
      const { _id, ...rest } = (await all(coll))[0];
      assert.ok(_id);
      assert.deepStrictEqual(rest, { k: 5, z: 6 });
    });

    it('takes _id from the filter', async () => {
      const coll = await fresh([]);
      const r = await coll.updateOne({ _id: 42, k: 1 }, [{ $set: { z: 'x' } }], { upsert: true });
      assert.strictEqual(r.upsertedId, 42);
      assert.deepStrictEqual(await all(coll), [{ _id: 42, k: 1, z: 'x' }]);
    });

    it('takes _id from the pipeline when the filter has none, and generates one when it has none', async () => {
      const coll = await fresh([]);
      const given = await coll.updateOne({ k: 1 }, [{ $replaceWith: { _id: 'mine', w: 1 } }], {
        upsert: true,
      });
      assert.strictEqual(given.upsertedId, 'mine');
      const generated = await coll.updateOne({ k: 2 }, [{ $replaceWith: { w: 2 } }], {
        upsert: true,
      });
      assert.strictEqual(typeof generated.upsertedId, 'object');
      assert.deepStrictEqual(await coll.findOne({ _id: generated.upsertedId } as Document), {
        _id: generated.upsertedId,
        w: 2,
      });
    });

    it("a pipeline that changes the filter's _id is code 66", async () => {
      const coll = await fresh([]);
      const e = await failure(coll.updateOne({ _id: 5 }, [{ $set: { _id: 6 } }], { upsert: true }));
      assert.strictEqual(e.code, 66);
      assert.strictEqual(
        e.message,
        "Plan executor error during update :: caused by :: After applying the update, the (immutable) field '_id' was found to have been altered to _id: 6"
      );
      assert.deepStrictEqual(await all(coll), []);
    });

    it('$unset can remove a field the filter seeded', async () => {
      const coll = await fresh([]);
      await coll.updateOne({ k: 1 }, [{ $unset: 'k' }], { upsert: true });
      const { _id, ...rest } = (await all(coll))[0];
      assert.ok(_id);
      assert.deepStrictEqual(rest, {});
    });

    it('updateMany, findOneAndUpdate and bulk upsert the same way', async () => {
      const coll = await fresh([]);
      const many = await coll.updateMany({ k: 1 }, [{ $set: { z: 2 } }], { upsert: true });
      assert.strictEqual(many.upsertedCount, 1);
      const fau = await coll.findOneAndUpdate({ k: 3 }, [{ $set: { z: 2 } }], {
        upsert: true,
        returnDocument: 'after',
      });
      assert.strictEqual(fau?.k, 3);
      assert.strictEqual(fau?.z, 2);
      const bulk = await coll.bulkWrite([
        { updateOne: { filter: { k: 4 }, update: [{ $set: { z: 2 } }], upsert: true } },
      ]);
      assert.strictEqual(bulk.upsertedCount, 1);
      assert.strictEqual(bulk.matchedCount, 0);
      const docs = await coll.find({}).toArray();
      assert.deepStrictEqual(docs.map((d) => [d.k, d.z]).sort(), [
        [1, 2],
        [3, 2],
        [4, 2],
      ]);
    });

    it('a match is updated, not upserted', async () => {
      const coll = await fresh([{ _id: 1, k: 1, n: 1 }]);
      const r = await coll.updateOne({ k: 1 }, [{ $set: { n: 2 } }], { upsert: true });
      assert.strictEqual(r.upsertedCount, 0);
      assert.deepStrictEqual(await all(coll), [{ _id: 1, k: 1, n: 2 }]);
    });

    it('a stage error stops an upsert before it inserts', async () => {
      const coll = await fresh([]);
      await failure(coll.updateOne({ k: 1 }, [{ $match: {} }], { upsert: true }));
      assert.deepStrictEqual(await all(coll), []);
    });
  });

  describe('errors while the pipeline runs', () => {
    const divide = [{ $set: { z: { $divide: [1, '$q'] } } }];

    it('carry the executor prefix of the command', async () => {
      const coll = await fresh();
      const one = await failure(coll.updateOne({ _id: 2 }, divide));
      assert.strictEqual(one.code, 2);
      assert.strictEqual(
        one.message,
        "Plan executor error during update :: caused by :: can't $divide by zero"
      );
      const fau = await failure(coll.findOneAndUpdate({ _id: 2 }, divide));
      assert.strictEqual(fau.code, 2);
      assert.strictEqual(
        fau.message,
        "Plan executor error during findAndModify :: caused by :: can't $divide by zero"
      );
      const bulk = await failure(
        coll.bulkWrite([{ updateOne: { filter: { _id: 2 }, update: divide } }])
      );
      assert.strictEqual(bulk.writeErrors?.[0].code, 2);
      assert.strictEqual(
        bulk.writeErrors?.[0].errmsg,
        "Plan executor error during update :: caused by :: can't $divide by zero"
      );
    });

    it('$replaceWith of a non-document names the input document', async () => {
      const coll = await fresh();
      const e = await failure(coll.updateOne({ _id: 1 }, [{ $replaceWith: '$q' }]));
      assert.strictEqual(e.code, 40228);
      assert.strictEqual(
        e.message,
        "Plan executor error during update :: caused by :: 'replacement document'  must evaluate to an object, but resulting value was: 5. Type of resulting value: 'int'. Input document: {_id: 1, q: 5}"
      );
    });

    it('an expression the server rejects at parse time has no executor prefix', async () => {
      const coll = await fresh();
      const e = await failure(coll.updateOne({ _id: 1 }, [{ $set: { z: { $bogusOp: 1 } } }]));
      assert.strictEqual(e.code, 168);
      assert.strictEqual(
        e.message,
        "Invalid $set :: caused by :: Unrecognized expression '$bogusOp'"
      );
    });

    it('a unique index violation is code 11000 under the executor prefix', async () => {
      const coll = await fresh([
        { _id: 1, u: 1 },
        { _id: 2, u: 2 },
      ]);
      await coll.createIndex({ u: 1 }, { unique: true });
      const e = await failure(coll.updateOne({ _id: 2 }, [{ $set: { u: 1 } }]));
      assert.strictEqual(e.code, 11000);
      assert.match(
        e.message,
        /^Plan executor error during update :: caused by :: E11000 duplicate key/
      );
      assert.deepStrictEqual(await all(coll), [
        { _id: 1, u: 1 },
        { _id: 2, u: 2 },
      ]);
    });
  });

  describe('values come back as stored types', () => {
    it('Date, ObjectId and Decimal128 survive a field reference and a literal', async () => {
      const { Decimal128, ObjectId } = await import('bson');
      const oid = new ObjectId();
      const coll = await fresh([
        { _id: 1, d: new Date(5000), o: oid, dec: Decimal128.fromString('2.5') },
      ]);
      await coll.updateOne({ _id: 1 }, [
        {
          $set: {
            d2: '$d',
            o2: '$o',
            dec2: '$dec',
            when: { $add: ['$d', 1000] },
            lit: { fixed: new Date(0), id: oid },
          },
        },
      ]);
      const doc = (await coll.findOne({ _id: 1 })) as Document;
      assert.ok(doc.d2 instanceof Date);
      assert.strictEqual((doc.d2 as Date).getTime(), 5000);
      assert.strictEqual((doc.o2 as { _bsontype?: string })._bsontype, 'ObjectId');
      assert.strictEqual(String(doc.o2), String(oid));
      assert.strictEqual((doc.dec2 as { _bsontype?: string })._bsontype, 'Decimal128');
      assert.strictEqual(String(doc.dec2), '2.5');
      assert.strictEqual((doc.when as Date).getTime(), 6000);
      const lit = doc.lit as { fixed: Date; id: { _bsontype?: string } };
      assert.ok(lit.fixed instanceof Date);
      assert.strictEqual(lit.id._bsontype, 'ObjectId');
    });
  });
});
