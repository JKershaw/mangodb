/**
 * `$near`, `$nearSphere` and `$geoNear` over every geometry type (MAN-80, finding-e8febfc9).
 *
 * A stored geometry's distance is the distance to the NEAREST point of it (0 inside a polygon,
 * holes excluded, the minimum over the parts of a Multi* geometry or a GeometryCollection), and
 * results sort and filter by it. Dual-target: every expected number below was read from
 * mongod 8.2.4 (2dsphere index, `$geoNear` with `spherical: true`), and the suite passes
 * against it with `MONGODB_URI` set. Distances are metres on a sphere of radius 6378100 m;
 * they are compared to the server's within 1 m or 1e-6 relative.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';

type Pt = [number, number];
const point = (x: number, y: number) => ({ type: 'Point', coordinates: [x, y] as Pt });
const square = (a: number, b: number): Pt[] => [
  [a, a],
  [b, a],
  [b, b],
  [a, b],
  [a, a],
];

/** The seven geometry types, nearest to farthest from (0,0); metres from the server. */
const SEVEN: Array<{ name: string; g: unknown; metres: number }> = [
  { name: 'pt', g: point(0.5, 0.5), metres: 78713.81064540471 },
  { name: 'poly', g: { type: 'Polygon', coordinates: [square(1, 2)] }, metres: 157424.6238723255 },
  {
    name: 'line',
    g: {
      type: 'LineString',
      coordinates: [
        [3, 3],
        [4, 4],
      ],
    },
    metres: 472177.9094766105,
  },
  {
    name: 'mpt',
    g: {
      type: 'MultiPoint',
      coordinates: [
        [5, 5],
        [6, 6],
      ],
    },
    metres: 786642.899270763,
  },
  {
    name: 'mline',
    g: {
      type: 'MultiLineString',
      coordinates: [
        [
          [7, 7],
          [8, 8],
        ],
        [
          [9, 9],
          [10, 10],
        ],
      ],
    },
    metres: 1100626.029682862,
  },
  {
    name: 'mpoly',
    g: { type: 'MultiPolygon', coordinates: [[square(11, 12)], [square(13, 14)]] },
    metres: 1726361.3459351491,
  },
  {
    name: 'coll',
    g: {
      type: 'GeometryCollection',
      geometries: [
        point(13, 13),
        {
          type: 'LineString',
          coordinates: [
            [15, 15],
            [16, 16],
          ],
        },
      ],
    },
    metres: 2037712.7782221714,
  },
];
const NAMES = SEVEN.map((s) => s.name);

const closeTo = (actual: unknown, expected: number, label: string) => {
  assert.strictEqual(typeof actual, 'number', `${label}: distance is a number`);
  const tolerance = Math.max(1, Math.abs(expected) * 1e-6);
  assert.ok(
    Math.abs((actual as number) - expected) <= tolerance,
    `${label}: expected ${expected} +/- ${tolerance}, got ${actual}`
  );
};

describe(`$near over every geometry type (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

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

  const names = (docs: Array<Record<string, unknown>>) => docs.map((d) => d.name);

  /** `$geoNear` results as [name, distance] in output order. */
  const geoNear = async (
    collection: TestCollection,
    near: unknown,
    extra: Record<string, unknown> = {}
  ) =>
    (
      await collection
        .aggregate([
          { $geoNear: { near, distanceField: 'dist', spherical: true, ...extra } },
          { $project: { _id: 0, name: 1, dist: 1, loc: 1 } },
        ])
        .toArray()
    ).map((d) => d as { name: string; dist: number; loc?: unknown });

  let seven: TestCollection;

  before(async () => {
    seven = client.db(dbName).collection('seven');
    await seven.createIndex({ g: '2dsphere' });
    // Insert out of distance order so that a result in order is the sort's doing.
    await seven.insertMany([...SEVEN].reverse().map(({ name, g }) => ({ name, g })));
  });

  describe('the seven-geometry set from (0,0)', () => {
    it('$near returns all seven, nearest first', async () => {
      const docs = await seven
        .find({ g: { $near: { $geometry: point(0, 0) } } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(names(docs), NAMES);
    });

    it('$nearSphere returns all seven, nearest first', async () => {
      const docs = await seven
        .find(
          { g: { $nearSphere: { $geometry: point(0, 0) } } },
          { projection: { _id: 0, name: 1 } }
        )
        .toArray();
      assert.deepStrictEqual(names(docs), NAMES);
    });

    it('$maxDistance keeps the geometries whose nearest point is within it', async () => {
      const near = await seven
        .find(
          { g: { $near: { $geometry: point(0, 0), $maxDistance: 300000 } } },
          { projection: { _id: 0, name: 1 } }
        )
        .toArray();
      assert.deepStrictEqual(names(near), ['pt', 'poly']);
      const sphere = await seven
        .find(
          { g: { $nearSphere: { $geometry: point(0, 0), $maxDistance: 300000 } } },
          { projection: { _id: 0, name: 1 } }
        )
        .toArray();
      assert.deepStrictEqual(names(sphere), ['pt', 'poly']);
    });

    it('$minDistance with $maxDistance keeps a band, and a line is in it', async () => {
      const docs = await seven
        .find(
          { g: { $near: { $geometry: point(0, 0), $minDistance: 200000, $maxDistance: 500000 } } },
          { projection: { _id: 0, name: 1 } }
        )
        .toArray();
      assert.deepStrictEqual(names(docs), ['line']);
    });

    it('$geoNear returns the same order with the distance to the nearest point', async () => {
      const results = await geoNear(seven, point(0, 0));
      assert.deepStrictEqual(
        results.map((r) => r.name),
        NAMES
      );
      results.forEach((r, i) => closeTo(r.dist, SEVEN[i].metres, r.name));
    });

    it('$geoNear applies maxDistance, minDistance and distanceMultiplier to that distance', async () => {
      const band = await geoNear(seven, point(0, 0), { minDistance: 200000, maxDistance: 500000 });
      assert.deepStrictEqual(
        band.map((r) => r.name),
        ['line']
      );
      const km = await geoNear(seven, point(0, 0), {
        maxDistance: 300000,
        distanceMultiplier: 0.001,
      });
      assert.deepStrictEqual(
        km.map((r) => r.name),
        ['pt', 'poly']
      );
      closeTo(km[0].dist, SEVEN[0].metres / 1000, 'pt km');
      closeTo(km[1].dist, SEVEN[1].metres / 1000, 'poly km');
    });

    it('$geoNear keeps query, includeLocs and key working over non-points', async () => {
      const results = await geoNear(seven, point(0, 0), {
        query: { name: { $in: ['coll', 'line', 'poly'] } },
        includeLocs: 'loc',
        key: 'g',
      });
      assert.deepStrictEqual(
        results.map((r) => r.name),
        ['poly', 'line', 'coll']
      );
      assert.deepStrictEqual(results[1].loc, SEVEN[2].g);
    });

    it('$near keeps filtering the other fields of the query', async () => {
      const docs = await seven
        .find(
          { g: { $near: { $geometry: point(0, 0) } }, name: { $ne: 'poly' } },
          { projection: { _id: 0, name: 1 } }
        )
        .toArray();
      assert.deepStrictEqual(
        names(docs),
        NAMES.filter((n) => n !== 'poly')
      );
    });
  });

  describe('a query point inside a polygon', () => {
    it('is 0 from the polygon, which comes first in $near, $nearSphere and $geoNear', async () => {
      const q = point(1.5, 1.5);
      const expected = ['poly', 'pt', 'line', 'mpt', 'mline', 'mpoly', 'coll'];
      const near = await seven
        .find({ g: { $near: { $geometry: q } } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(names(near), expected);
      const sphere = await seven
        .find({ g: { $nearSphere: { $geometry: q } } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(names(sphere), expected);
      const results = await geoNear(seven, q);
      assert.deepStrictEqual(
        results.map((r) => r.name),
        expected
      );
      // The server answers ~1e-11 m, not exactly 0.
      assert.ok(results[0].dist < 1e-3, `inside the polygon: ${results[0].dist}`);
    });

    it('is within a $maxDistance of 1 metre', async () => {
      const docs = await seven
        .find(
          { g: { $near: { $geometry: point(1.5, 1.5), $maxDistance: 1 } } },
          { projection: { _id: 0, name: 1 } }
        )
        .toArray();
      assert.deepStrictEqual(names(docs), ['poly']);
    });
  });

  describe('a polygon with a hole', () => {
    let holey: TestCollection;
    before(async () => {
      holey = client.db(dbName).collection('holey');
      await holey.createIndex({ g: '2dsphere' });
      await holey.insertOne({
        name: 'holey',
        g: {
          type: 'Polygon',
          coordinates: [
            square(1, 3),
            [
              [1.8, 1.8],
              [1.8, 2.2],
              [2.2, 2.2],
              [2.2, 1.8],
              [1.8, 1.8],
            ],
          ],
        },
      });
    });

    it('a query point in the hole is the distance to the hole boundary, not 0', async () => {
      const [r] = await geoNear(holey, point(2, 2));
      closeTo(r.dist, 22250.206462724695, 'in the hole');
      const within = await holey
        .find({ g: { $near: { $geometry: point(2, 2), $maxDistance: 30000 } } })
        .toArray();
      assert.strictEqual(within.length, 1);
      const tooFar = await holey
        .find({ g: { $near: { $geometry: point(2, 2), $maxDistance: 20000 } } })
        .toArray();
      assert.strictEqual(tooFar.length, 0, 'the hole is not inside the polygon');
    });

    it('a query point in the polygon but outside the hole is 0', async () => {
      const [r] = await geoNear(holey, point(1.4, 2));
      assert.ok(r.dist < 1e-3, `outside the hole: ${r.dist}`);
    });

    it('a query point outside the polygon is the distance to its outer edge', async () => {
      const [r] = await geoNear(holey, point(0, 0));
      closeTo(r.dist, 157424.6238723255, 'outside');
    });
  });

  describe('segments: endpoint-nearest and interior-nearest, away from the equator', () => {
    let lines: TestCollection;
    before(async () => {
      lines = client.db(dbName).collection('lines');
      await lines.createIndex({ g: '2dsphere' });
      await lines.insertMany([
        {
          name: 'par60',
          g: {
            type: 'LineString',
            coordinates: [
              [0, 60],
              [10, 60],
            ],
          },
        },
        {
          name: 'mer',
          g: {
            type: 'LineString',
            coordinates: [
              [0, -1],
              [0, 1],
            ],
          },
        },
        { name: 'far', g: point(30, 60) },
      ]);
    });

    const check = async (q: Pt, expected: Array<[string, number]>) => {
      const results = await geoNear(lines, point(...q));
      assert.deepStrictEqual(
        results.map((r) => r.name),
        expected.map(([n]) => n)
      );
      results.forEach((r, i) => closeTo(r.dist, expected[i][1], `${r.name} from ${q}`));
      const near = await lines
        .find({ g: { $near: { $geometry: point(...q) } } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(
        names(near),
        expected.map(([n]) => n)
      );
    };

    it('latitude 60, nearest point interior to the segment', async () => {
      // A flat degree would say 111319 m; the great-circle arc bows toward the pole.
      await check(
        [5, 59],
        [
          ['par60', 121838.31933021471],
          ['far', 1408353.9848844134],
          ['mer', 6471220.2163514495],
        ]
      );
      await check(
        [5, 61],
        [
          ['par60', 100799.37071268552],
          ['far', 1366504.2629547976],
          ['mer', 6692707.220406166],
        ]
      );
    });

    it('latitude 60, nearest point an endpoint', async () => {
      await check(
        [12, 60],
        [
          ['par60', 111314.60623333693],
          ['far', 998774.8390353387],
          ['mer', 6648793.555536573],
        ]
      );
    });

    it('on the equator, nearest point interior to a meridian segment', async () => {
      await check(
        [1, 0],
        [
          ['mer', 111318.84502145034],
          ['par60', 6679691.534065557],
          ['far', 7131935.156376434],
        ]
      );
    });
  });

  describe('a document with no usable geometry is skipped, not thrown', () => {
    let mixed: TestCollection;
    before(async () => {
      mixed = client.db(dbName).collection('mixed');
      await mixed.createIndex({ g: '2dsphere' });
      await mixed.insertMany([
        { name: 'ok', g: point(1, 1) },
        { name: 'null', g: null },
        { name: 'missing' },
      ]);
    });

    it('$near and $geoNear return only the document with a geometry', async () => {
      const near = await mixed
        .find({ g: { $near: { $geometry: point(0, 0) } } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(names(near), ['ok']);
      const results = await geoNear(mixed, point(0, 0));
      assert.deepStrictEqual(
        results.map((r) => r.name),
        ['ok']
      );
      closeTo(results[0].dist, 157424.6238723255, 'ok');
    });

    it('the server refuses an invalid geometry on insert (16755)', async () => {
      const bad = [
        {
          name: 'open',
          g: {
            type: 'Polygon',
            coordinates: [
              [
                [0, 0],
                [1, 0],
                [1, 1],
              ],
            ],
          },
        },
        { name: 'short', g: { type: 'LineString', coordinates: [[0, 0]] } },
      ];
      if (isMongoDBMode()) {
        for (const doc of bad) {
          await assert.rejects(
            mixed.insertOne({ ...doc }),
            (err: { code?: number }) => err.code === 16755
          );
        }
      }
    });

    it('MangoDB, which stores them, skips a stored invalid geometry', async (t) => {
      if (isMongoDBMode()) return t.skip('the server never stores one');
      const loose = client.db(dbName).collection('loose');
      await loose.createIndex({ g: '2dsphere' });
      await loose.insertMany([
        { name: 'ok', g: point(1, 1) },
        {
          name: 'open',
          g: {
            type: 'Polygon',
            coordinates: [
              [
                [0, 0],
                [1, 0],
                [1, 1],
              ],
            ],
          },
        },
        { name: 'short', g: { type: 'LineString', coordinates: [[0, 0]] } },
        { name: 'empty', g: { type: 'MultiPoint', coordinates: [] } },
        { name: 'empty-collection', g: { type: 'GeometryCollection', geometries: [] } },
        { name: 'unknown', g: { type: 'Circle', coordinates: [0, 0] } },
        { name: 'string', g: 'x' },
        { name: 'object', g: {} },
        { name: 'nested', g: { type: 'GeometryCollection', geometries: [{ type: 'Nope' }] } },
      ]);
      const near = await loose
        .find({ g: { $near: { $geometry: point(0, 0) } } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(names(near), ['ok']);
      const results = await geoNear(loose, point(0, 0));
      assert.deepStrictEqual(
        results.map((r) => r.name),
        ['ok']
      );
    });
  });

  describe('2d and 2dsphere behaviour that does not change', () => {
    let flat: TestCollection;
    before(async () => {
      flat = client.db(dbName).collection('flat');
      await flat.createIndex({ g: '2d' });
      await flat.insertMany([
        { name: 'a', g: [0.5, 0.5] },
        { name: 'b', g: [3, 4] },
        { name: 'c', g: [1, 0] },
        { name: 'd', g: { x: 0, y: 2 } },
        { name: 'e' },
      ]);
    });

    it('2d $near orders by planar distance and applies $maxDistance in coordinate units', async () => {
      const all = await flat
        .find({ g: { $near: [0, 0] } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(names(all), ['a', 'c', 'd', 'b']);
      const some = await flat
        .find({ g: { $near: [0, 0], $maxDistance: 1.5 } }, { projection: { _id: 0, name: 1 } })
        .toArray();
      assert.deepStrictEqual(names(some), ['a', 'c']);
    });

    it('2d $geoNear with spherical:false reports planar distances', async () => {
      const results = await flat
        .aggregate([
          { $geoNear: { near: [0, 0], distanceField: 'dist', spherical: false } },
          { $project: { _id: 0, name: 1, dist: 1 } },
        ])
        .toArray();
      assert.deepStrictEqual(results, [
        { name: 'a', dist: 0.7071067811865476 },
        { name: 'c', dist: 1 },
        { name: 'd', dist: 2 },
        { name: 'b', dist: 5 },
      ]);
    });

    it('2d $geoNear keeps distanceMultiplier, minDistance, maxDistance, query and includeLocs', async () => {
      const results = await flat
        .aggregate([
          {
            $geoNear: {
              near: [0, 0],
              distanceField: 'dist',
              spherical: false,
              distanceMultiplier: 10,
              minDistance: 0.9,
              maxDistance: 4,
              includeLocs: 'loc',
              query: { name: { $ne: 'b' } },
            },
          },
          { $project: { _id: 0, name: 1, dist: 1, loc: 1 } },
        ])
        .toArray();
      assert.deepStrictEqual(results, [
        { name: 'c', dist: 10, loc: [1, 0] },
        { name: 'd', dist: 20, loc: { x: 0, y: 2 } },
      ]);
    });

    it('2dsphere $geoNear on a point keeps multiplier, key, includeLocs and the bounds', async () => {
      const ok = client.db(dbName).collection('mixed');
      const results = await ok
        .aggregate([
          {
            $geoNear: {
              near: point(0, 0),
              distanceField: 'dist',
              spherical: true,
              distanceMultiplier: 0.001,
              key: 'g',
              includeLocs: 'loc',
              minDistance: 1,
              maxDistance: 200000,
            },
          },
          { $project: { _id: 0, name: 1, dist: 1, loc: 1 } },
        ])
        .toArray();
      assert.strictEqual(results.length, 1);
      assert.strictEqual(results[0].name, 'ok');
      closeTo(results[0].dist, 157.4246238723255, 'ok in km');
      assert.deepStrictEqual(results[0].loc, point(1, 1));
    });
  });
});
