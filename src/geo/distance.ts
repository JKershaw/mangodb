/**
 * Distance from a query point to a stored geometry (MAN-80).
 *
 * The one place that answers "how far is this document's geometry from the query point", for
 * `$near`, `$nearSphere` and the `$geoNear` stage. The distance is to the NEAREST point of the
 * geometry, not to a representative point: 0 inside a polygon (holes are not inside), the
 * minimum over the parts of a Multi* geometry or a GeometryCollection.
 *
 * Spherical form: metres on the sphere of `EARTH_RADIUS_METERS`, edges are great-circle arcs
 * (as in mongod's S2), computed with unit vectors, never by projecting longitude and latitude
 * onto a plane (a degree of longitude is not a degree of arc away from the equator).
 * Planar form: the units of the coordinates, edges are straight lines in the (x, y) plane.
 *
 * Polygon containment is the planar ray cast in both forms, so a polygon too large for its
 * edges to be straight lines in longitude/latitude can answer 0 or not-0 differently from the
 * sphere. That is the documented `$geoWithin` limit, not a new one.
 */

import type { Position, GeoJSONGeometry } from './geometry.ts';
import {
  haversineDistance,
  pointInPolygon,
  pointToPolygonDistance,
  pointToSegmentDistance,
  euclideanDistance,
  EARTH_RADIUS_METERS,
  DEGREES_TO_RADIANS,
} from './calculations.ts';
import { extractGeometryFromDocument } from './operators.ts';

type Vec3 = [number, number, number];

function toUnitVector(p: Position): Vec3 {
  const lng = p[0] * DEGREES_TO_RADIANS;
  const lat = p[1] * DEGREES_TO_RADIANS;
  const cosLat = Math.cos(lat);
  return [cosLat * Math.cos(lng), cosLat * Math.sin(lng), Math.sin(lat)];
}

function dot(a: Vec3, b: Vec3): number {
  return a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
}

function cross(a: Vec3, b: Vec3): Vec3 {
  return [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
}

function norm(a: Vec3): number {
  return Math.sqrt(dot(a, a));
}

// Below this the two ends are the same point (or antipodal) and no single great circle exists.
const DEGENERATE_ARC = 1e-12;

/**
 * Distance in metres from `point` to the great-circle arc from `start` to `end`.
 * The nearest point is the foot of the perpendicular on the arc's great circle when that lies
 * between the ends, else the nearer end. A zero-length segment is the distance to its point.
 */
export function sphericalPointToSegmentDistance(
  point: Position,
  start: Position,
  end: Position
): number {
  const endpoints = () => Math.min(haversineDistance(point, start), haversineDistance(point, end));

  const a = toUnitVector(start);
  const b = toUnitVector(end);
  const normal = cross(a, b);
  const normalLength = norm(normal);
  if (normalLength < DEGENERATE_ARC) {
    return endpoints();
  }
  const n: Vec3 = [normal[0] / normalLength, normal[1] / normalLength, normal[2] / normalLength];

  const p = toUnitVector(point);
  // Signed sine of the angle between the point and the great circle's plane.
  const side = dot(p, n);
  // The point's projection onto the plane; its direction is the nearest point on the circle.
  const foot: Vec3 = [p[0] - side * n[0], p[1] - side * n[1], p[2] - side * n[2]];
  const footLength = norm(foot);
  if (footLength < DEGENERATE_ARC) {
    // The point is a pole of the circle: every point of the arc is a quarter turn away.
    return endpoints();
  }

  // The foot is on the arc when it is after `start` and before `end` in the arc's direction.
  const afterStart = dot(cross(a, foot), n) >= 0;
  const beforeEnd = dot(cross(foot, b), n) >= 0;
  if (!afterStart || !beforeEnd) {
    return endpoints();
  }
  return EARTH_RADIUS_METERS * Math.atan2(Math.abs(side), footLength);
}

/** Smallest `distanceOf` over the items; Infinity for none. A loop, not a spread: parts can be many. */
function minOver<T>(items: T[], distanceOf: (item: T) => number): number {
  let min = Infinity;
  for (const item of items) {
    min = Math.min(min, distanceOf(item));
  }
  return min;
}

function segmentDistance(point: Position, a: Position, b: Position, spherical: boolean): number {
  return spherical
    ? sphericalPointToSegmentDistance(point, a, b)
    : pointToSegmentDistance(point, a, b);
}

function pointDistance(point: Position, other: Position, spherical: boolean): number {
  return spherical ? haversineDistance(point, other) : euclideanDistance(point, other);
}

function lineDistance(point: Position, line: Position[], spherical: boolean): number {
  let min = Infinity;
  for (let i = 0; i < line.length - 1; i++) {
    min = Math.min(min, segmentDistance(point, line[i], line[i + 1], spherical));
  }
  return min;
}

function polygonDistance(point: Position, rings: Position[][], spherical: boolean): number {
  if (!spherical) {
    return pointToPolygonDistance(point, { type: 'Polygon', coordinates: rings });
  }
  if (pointInPolygon(point, { type: 'Polygon', coordinates: rings })) {
    return 0;
  }
  let min = Infinity;
  for (const ring of rings) {
    min = Math.min(min, lineDistance(point, ring, true));
  }
  return min;
}

/** Distance to an already validated geometry; Infinity when it has no parts. */
function geometryDistance(point: Position, geometry: GeoJSONGeometry, spherical: boolean): number {
  switch (geometry.type) {
    case 'Point':
      return pointDistance(point, geometry.coordinates, spherical);
    case 'MultiPoint':
      return minOver(geometry.coordinates, (c) => pointDistance(point, c, spherical));
    case 'LineString':
      return lineDistance(point, geometry.coordinates, spherical);
    case 'MultiLineString':
      return minOver(geometry.coordinates, (line) => lineDistance(point, line, spherical));
    case 'Polygon':
      return polygonDistance(point, geometry.coordinates, spherical);
    case 'MultiPolygon':
      return minOver(geometry.coordinates, (rings) => polygonDistance(point, rings, spherical));
    case 'GeometryCollection':
      return minOver(geometry.geometries, (g) => geometryDistance(point, g, spherical));
    default:
      return Infinity;
  }
}

/**
 * Distance from `point` to the geometry stored in a document field, or null when the value is
 * not a usable geometry (the caller skips the document). Accepts a GeoJSON geometry of any
 * type or a legacy point (`[x, y]`, `{x, y}`, `{lng, lat}`). Never throws.
 *
 * @param point Query point [lng, lat] (or [x, y] for the planar form)
 * @param value The stored field value
 * @param spherical Metres on the sphere when true, coordinate units on a plane when false
 */
export function distanceToGeometry(
  point: Position,
  value: unknown,
  spherical: boolean
): number | null {
  const geometry = extractGeometryFromDocument(value);
  if (!geometry) {
    return null;
  }
  const distance = geometryDistance(point, geometry, spherical);
  return Number.isFinite(distance) ? distance : null;
}
