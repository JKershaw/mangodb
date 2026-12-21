/**
 * Distance from a query point to a stored geometry (`src/geo/distance.ts`, MAN-80).
 *
 * Expected values are NOT computed by the code under test. The spherical segment values come
 * from an independent reference: sample the slerp parameter of the arc, refine with a
 * golden-section search, and measure each candidate with an atan2 angle (no cross-track
 * formula, no haversine), on the sphere of radius 6378100 m that mongod uses. The endpoint
 * case also agrees with mongod 8.2.4 (a polygon whose nearest vertex is (1,1) is 157425 m
 * from (0,0)). Metres, compared to within 0.01 m.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import type { Position } from '../../src/geo/geometry.ts';
import { sphericalPointToSegmentDistance, distanceToGeometry } from '../../src/geo/distance.ts';

const near = (actual: number, expected: number, tolerance = 0.01) =>
  assert.ok(
    Math.abs(actual - expected) <= tolerance,
    `expected ${expected} +/- ${tolerance}, got ${actual}`
  );

describe('sphericalPointToSegmentDistance', () => {
  it('is the distance to the nearer endpoint when the arc ends before the foot of the perpendicular', () => {
    near(sphericalPointToSegmentDistance([0, 0], [1, 1], [2, 2]), 157424.6239);
  });

  it('is the distance to the arc when the nearest point is interior', () => {
    // Foot of the perpendicular from (1,0) onto the meridian segment is (0,0): exactly 1 degree.
    near(sphericalPointToSegmentDistance([1, 0], [0, -1], [0, 1]), 111318.845);
  });

  it('at latitude 60: interior-nearest uses the great circle, not a flat degree', () => {
    // The arc from (0,60) to (10,60) bows towards the pole. A planar projection says 111319 m.
    near(sphericalPointToSegmentDistance([5, 59], [0, 60], [10, 60]), 121838.3193);
    near(sphericalPointToSegmentDistance([5, 61], [0, 60], [10, 60]), 100799.3707);
    near(sphericalPointToSegmentDistance([5, 60], [0, 60], [10, 60]), 10519.4743);
  });

  it('at latitude 60: endpoint-nearest is the great-circle distance to the endpoint', () => {
    // 2 degrees of longitude at latitude 60 is about one degree of arc, not two.
    near(sphericalPointToSegmentDistance([12, 60], [0, 60], [10, 60]), 111314.6062);
  });

  it('does not depend on the direction of the segment', () => {
    near(sphericalPointToSegmentDistance([5, 59], [10, 60], [0, 60]), 121838.3193);
    near(sphericalPointToSegmentDistance([0, 0], [2, 2], [1, 1]), 157424.6239);
  });

  it('a zero-length segment is the distance to its point', () => {
    near(sphericalPointToSegmentDistance([0, 0], [3, 4], [3, 4]), 556431.3523);
  });

  it('is 0 for a point on the segment, and for a point at an endpoint', () => {
    near(sphericalPointToSegmentDistance([0.5, 0], [0, 0], [1, 0]), 0);
    near(sphericalPointToSegmentDistance([1, 0], [0, 0], [1, 0]), 0);
  });
});

const square: Position[] = [
  [1, 1],
  [3, 1],
  [3, 3],
  [1, 3],
  [1, 1],
];

describe('distanceToGeometry', () => {
  it('a GeoJSON Point and a legacy point are the distance between the two points', () => {
    near(distanceToGeometry([0, 0], { type: 'Point', coordinates: [0.5, 0.5] }, true)!, 78713.8106);
    near(distanceToGeometry([0, 0], [0.5, 0.5], true)!, 78713.8106);
    near(distanceToGeometry([0, 0], { x: 3, y: 4 }, false)!, 5, 1e-12);
  });

  it('a Polygon is 0 from a point inside it and the distance to its boundary from outside', () => {
    const polygon = { type: 'Polygon', coordinates: [square] };
    assert.strictEqual(distanceToGeometry([2, 2], polygon, true), 0);
    assert.strictEqual(distanceToGeometry([2, 2], polygon, false), 0);
    near(distanceToGeometry([0, 0], polygon, true)!, 157424.6239);
    near(distanceToGeometry([0, 0], polygon, false)!, Math.SQRT2, 1e-12);
  });

  it('a hole is not inside: the distance is to the nearest edge of the hole', () => {
    const hole: Position[] = [
      [1.8, 1.8],
      [1.8, 2.2],
      [2.2, 2.2],
      [2.2, 1.8],
      [1.8, 1.8],
    ];
    const polygon = { type: 'Polygon', coordinates: [square, hole] };
    // (2,2) is in the hole; the nearest edges are the meridians x=1.8 and x=2.2 (reference value).
    near(distanceToGeometry([2, 2], polygon, true)!, 22250.2065);
    near(distanceToGeometry([2, 2], polygon, false)!, 0.2, 1e-12);
    // A point in the polygon but outside the hole is still 0.
    assert.strictEqual(distanceToGeometry([1.4, 2], polygon, true), 0);
  });

  it('Multi* and GeometryCollection take the minimum over their parts', () => {
    const point = (c: Position) => ({ type: 'Point', coordinates: c });
    const multiPoint = {
      type: 'MultiPoint',
      coordinates: [
        [5, 5],
        [0, 1],
        [9, 9],
      ],
    };
    near(distanceToGeometry([0, 0], multiPoint, false)!, 1, 1e-12);
    const multiLine = {
      type: 'MultiLineString',
      coordinates: [
        [
          [5, 5],
          [6, 6],
        ],
        [
          [0, -1],
          [0, 1],
        ],
      ],
    };
    near(distanceToGeometry([1, 0], multiLine, true)!, 111318.845);
    const multiPolygon = {
      type: 'MultiPolygon',
      coordinates: [
        [square],
        [
          [
            [-1, -1],
            [1, -1],
            [1, 1],
            [-1, 1],
            [-1, -1],
          ],
        ],
      ],
    };
    assert.strictEqual(distanceToGeometry([0, 0], multiPolygon, true), 0);
    const collection = { type: 'GeometryCollection', geometries: [point([4, 4]), multiLine] };
    near(distanceToGeometry([1, 0], collection, true)!, 111318.845);
  });

  it('a LineString is the minimum over its segments', () => {
    const line = {
      type: 'LineString',
      coordinates: [
        [5, 5],
        [0, 1],
        [0, 3],
      ],
    };
    near(distanceToGeometry([0, 0], line, false)!, 1, 1e-12);
  });

  it('an invalid or unsupported value has no distance and does not throw', () => {
    const bad: unknown[] = [
      null,
      undefined,
      'x',
      42,
      {},
      [],
      [1],
      { type: 'Point', coordinates: [] },
      { type: 'Point', coordinates: ['a', 'b'] },
      { type: 'LineString', coordinates: [[0, 0]] },
      {
        type: 'Polygon',
        coordinates: [
          [
            [0, 0],
            [1, 0],
            [1, 1],
          ],
        ],
      },
      { type: 'Polygon', coordinates: [] },
      { type: 'MultiPoint', coordinates: [] },
      { type: 'GeometryCollection', geometries: [] },
      { type: 'GeometryCollection', geometries: [{ type: 'Nope' }] },
      { type: 'Circle', coordinates: [0, 0] },
    ];
    for (const value of bad) {
      for (const spherical of [true, false]) {
        assert.strictEqual(distanceToGeometry([0, 0], value, spherical), null);
      }
    }
  });
});
