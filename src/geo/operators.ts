/**
 * Geospatial operator implementations for MangoDB.
 * These functions are used by query-matcher.ts and collection.ts.
 */

import type { Position } from './geometry.ts';
import { extractCoordinates, extractGeometryFromDocument } from './geometry.ts';
import { haversineDistance, euclideanDistance, geometriesIntersect } from './calculations.ts';
import { distanceToGeometry } from './distance.ts';
import {
  parseNearQuery,
  type NearQuery,
  pointWithinShape,
  validateGeoWithinShape,
  validateGeoIntersectsShape,
} from './shapes.ts';
import { MongoServerError } from '../errors.ts';
import { formatBsonDocument } from '../bson-format.ts';

/**
 * Extract a point from a document field value.
 * Supports GeoJSON Point and legacy coordinate formats.
 *
 * @param value The document field value
 * @returns Position [lng, lat] or null if not a valid point
 */
export function extractPointFromDocument(value: unknown): Position | null {
  return extractCoordinates(value);
}

/**
 * Evaluate a $geoWithin query operator.
 *
 * @param docValue The document field value to test
 * @param opValue The $geoWithin operator value (shape specifier)
 * @returns true if the document point is within the shape
 */
export function evaluateGeoWithin(docValue: unknown, opValue: unknown): boolean {
  // Validate and parse the shape specifier
  const shape = validateGeoWithinShape(opValue);

  // Extract the point from the document
  const point = extractPointFromDocument(docValue);
  if (!point) {
    return false;
  }

  return pointWithinShape(point, shape);
}

/**
 * Evaluate a $geoIntersects query operator.
 *
 * @param docValue The document field value to test
 * @param opValue The $geoIntersects operator value (must have $geometry)
 * @returns true if the geometries intersect
 */
export function evaluateGeoIntersects(docValue: unknown, opValue: unknown): boolean {
  // Validate $geoIntersects - must have $geometry
  const shape = validateGeoIntersectsShape(opValue);

  // Extract geometry from document
  const docGeometry = extractGeometryFromDocument(docValue);
  if (!docGeometry) {
    return false;
  }

  return geometriesIntersect(docGeometry, shape.$geometry);
}

/**
 * Result of a $near/$nearSphere evaluation including distance.
 */
export interface NearResult {
  matches: boolean;
  distance: number;
}

/**
 * Parse a $near/$nearSphere specification, raising the server's error for one without a
 * usable point. Used by `evaluateNear` per document and by `prepareFilter` at the command.
 */
export function parseNearSpec(nearSpec: unknown): NearQuery {
  const nearQuery = parseNearQuery(nearSpec);
  if (!nearQuery) {
    throw invalidNearError(nearSpec);
  }
  return nearQuery;
}

/**
 * Evaluate a $near query operator.
 * Note: This is used by collection.ts, not query-matcher.ts,
 * because $near requires sorting results by distance.
 *
 * @param docValue The document field value to test
 * @param nearSpec The $near operator specification
 * @param spherical Whether to use spherical (true) or planar (false) geometry
 * @returns NearResult with match status and distance
 */
export function evaluateNear(docValue: unknown, nearSpec: unknown, spherical: boolean): NearResult {
  // Parse the near query
  const nearQuery = parseNearSpec(nearSpec);

  // Distance to the nearest point of the stored geometry (any type; a value that is not a
  // usable geometry has none and is skipped)
  const distance = distanceToGeometry(nearQuery.point, docValue, spherical);
  if (distance === null) {
    return { matches: false, distance: Infinity };
  }

  // Check distance constraints
  if (nearQuery.maxDistance !== undefined && distance > nearQuery.maxDistance) {
    return { matches: false, distance };
  }
  if (nearQuery.minDistance !== undefined && distance < nearQuery.minDistance) {
    return { matches: false, distance };
  }

  return { matches: true, distance };
}

/**
 * Extract $near/$nearSphere query from a filter object.
 * Returns the geo field name, query spec, and remaining filter.
 */
export interface ExtractedNearQuery {
  geoField: string;
  nearSpec: unknown;
  spherical: boolean;
  remainingFilter: Record<string, unknown>;
}

export function extractNearQuery(filter: Record<string, unknown>): ExtractedNearQuery | null {
  for (const [field, value] of Object.entries(filter)) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      continue;
    }

    const fieldOps = value as Record<string, unknown>;

    // Check for $near
    if ('$near' in fieldOps) {
      const remaining = { ...filter };
      delete remaining[field];

      // Check for $maxDistance/$minDistance at field level
      const nearSpec: Record<string, unknown> = {};
      if (isPlainGeoJSONOrArray(fieldOps.$near)) {
        nearSpec.$geometry = fieldOps.$near;
      } else {
        Object.assign(nearSpec, fieldOps.$near);
      }

      if ('$maxDistance' in fieldOps && !('$maxDistance' in nearSpec)) {
        nearSpec.$maxDistance = fieldOps.$maxDistance;
      }
      if ('$minDistance' in fieldOps && !('$minDistance' in nearSpec)) {
        nearSpec.$minDistance = fieldOps.$minDistance;
      }

      return {
        geoField: field,
        nearSpec,
        spherical: false,
        remainingFilter: remaining,
      };
    }

    // Check for $nearSphere
    if ('$nearSphere' in fieldOps) {
      const remaining = { ...filter };
      delete remaining[field];

      const nearSpec: Record<string, unknown> = {};
      if (isPlainGeoJSONOrArray(fieldOps.$nearSphere)) {
        nearSpec.$geometry = fieldOps.$nearSphere;
      } else {
        Object.assign(nearSpec, fieldOps.$nearSphere);
      }

      if ('$maxDistance' in fieldOps && !('$maxDistance' in nearSpec)) {
        nearSpec.$maxDistance = fieldOps.$maxDistance;
      }
      if ('$minDistance' in fieldOps && !('$minDistance' in nearSpec)) {
        nearSpec.$minDistance = fieldOps.$minDistance;
      }

      return {
        geoField: field,
        nearSpec,
        spherical: true,
        remainingFilter: remaining,
      };
    }
  }

  return null;
}

/**
 * Check if a filter contains a $near or $nearSphere operator.
 */
export function hasNearQuery(filter: Record<string, unknown>): boolean {
  return extractNearQuery(filter) !== null;
}

/**
 * Check if value is a plain GeoJSON point or coordinate array (not wrapped in $geometry).
 */
function isPlainGeoJSONOrArray(value: unknown): boolean {
  if (Array.isArray(value)) return true;
  if (!value || typeof value !== 'object') return false;
  const obj = value as Record<string, unknown>;
  return obj.type === 'Point' && !('$geometry' in obj);
}

/**
 * Calculate distance between two points.
 *
 * @param p1 First point [lng, lat]
 * @param p2 Second point [lng, lat]
 * @param spherical Use spherical (true) or planar (false) geometry
 * @returns Distance (meters for spherical, coordinate units for planar)
 */
export function calculateDistance(p1: Position, p2: Position, spherical: boolean): number {
  return spherical ? haversineDistance(p1, p2) : euclideanDistance(p1, p2);
}

/**
 * The message for a $near/$nearSphere/$geoNear argument that is not a point: MongoDB 8.3 prints
 * the argument itself, an array as a document keyed by index (`{ 0: "a", 1: "b" }`). 8.2 named
 * the first offending field (`invalid argument in geo near query: foo`).
 */
export function invalidNearPointMessage(spec: object): string {
  const shown = Array.isArray(spec) ? Object.fromEntries(spec.map((v, i) => [String(i), v])) : spec;
  return `invalid point provided to geo near query: ${formatBsonDocument(shown as Record<string, unknown>)}`;
}

/**
 * The server's error for a $near/$nearSphere argument without a usable point.
 * `spec` is the near spec as written.
 */
function invalidNearError(spec: unknown): MongoServerError {
  if (spec && typeof spec === 'object') {
    const obj = spec as Record<string, unknown>;
    if (Array.isArray(spec) || Object.keys(obj).some((k) => !k.startsWith('$'))) {
      return new MongoServerError(invalidNearPointMessage(spec), 2);
    }
    if (Array.isArray(obj.$geometry)) {
      // A bare legacy point (`$near: ['a', 'b']`) arrives wrapped as `{ $geometry: [...] }`, so
      // this is the bare-point message. A point the user wrapped in `$geometry` themselves gets a
      // longer text on the server ('invalid point in geo near query $geometry argument: ...'),
      // which is not reproduced.
      return new MongoServerError(invalidNearPointMessage(obj.$geometry), 2);
    }
  }
  // An object with no `$geometry` at all (`{}`, `{$maxDistance: 5}`) has no point to find.
  if (spec && typeof spec === 'object' && !Array.isArray(spec) && !('$geometry' in spec)) {
    return new MongoServerError(invalidNearPointMessage(spec), 2);
  }
  return new MongoServerError('$geometry is required for geo near query', 2);
}

/**
 * Validate that a value is a valid point for $near/$geoNear.
 * Throws an error if invalid.
 */
export function validateNearPoint(value: unknown): Position {
  const point = extractCoordinates(value);
  if (!point) {
    throw invalidNearError(value);
  }
  return point;
}

/**
 * Get the default geo index field from a collection's indexes.
 * Used by $geoNear when 'key' is not specified.
 */
export function getGeoFieldFromIndexes(
  indexes: Array<{ key: Record<string, unknown> }>
): string | null {
  for (const index of indexes) {
    for (const [field, type] of Object.entries(index.key)) {
      if (type === '2d' || type === '2dsphere') {
        return field;
      }
    }
  }
  return null;
}
