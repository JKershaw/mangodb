/**
 * Geospatial-specific error classes for MangoDB.
 * Error codes and messages match MongoDB behavior.
 */

import { MongoServerError } from '../errors.ts';
import { plannerErrorMessage } from '../utils.ts';

/**
 * Error thrown when a $near/$nearSphere query runs without a geo index.
 * The server reports this as a planner failure (NoQueryExecutionPlans); the
 * full message describes the query, so the cursor rebuilds it with the
 * namespace, filter and cursor options.
 */
export class GeoIndexRequiredError extends MongoServerError {
  declare readonly code: 291;
  readonly operator: string;

  constructor(operator: string, message?: string) {
    super(
      message ??
        plannerErrorMessage(
          { filter: { '?': { [operator]: [] } } },
          'unable to find index for $geoNear query'
        ),
      291
    );
    this.operator = operator;
  }
}

/**
 * Error thrown when a $geoNear query doesn't have a geospatial index.
 */
export class GeoNearIndexRequiredError extends MongoServerError {
  declare readonly code: 27;

  constructor() {
    super('$geoNear requires a 2d or 2dsphere index, but none were found', 27);
  }
}

/**
 * Error thrown when invalid GeoJSON is encountered.
 */
export class InvalidGeoJSONError extends MongoServerError {
  declare readonly code: 16755;

  constructor(message: string) {
    super(`Can't extract geo keys: ${message}`, 16755);
  }
}

/**
 * Error thrown when $geoNear is not the first pipeline stage.
 */
export class GeoNearNotFirstError extends MongoServerError {
  declare readonly code: 40602;

  constructor() {
    super('$geoNear is only valid as the first stage in an aggregation pipeline', 40602);
  }
}

/**
 * Error thrown when $geoNear is missing required fields.
 */
export class GeoNearMissingFieldError extends MongoServerError {
  declare readonly code: 40412;

  constructor(field: string) {
    super(`$geoNear requires a '${field}' option`, 40412);
  }
}

/**
 * Error thrown when a $geoWithin shape specifier is invalid.
 */
export class InvalidGeoWithinError extends MongoServerError {
  declare readonly code: 2;

  constructor() {
    super(
      '$geoWithin not supported with provided geometry: ' +
        'requires a $geometry, $box, $polygon, $center, or $centerSphere',
      2,
      'BadValue'
    );
  }
}

/**
 * Error thrown when $geoIntersects is missing $geometry.
 */
export class InvalidGeoIntersectsError extends MongoServerError {
  declare readonly code: 2;

  constructor() {
    super('$geoIntersects requires a $geometry argument', 2, 'BadValue');
  }
}

/**
 * Error thrown when attempting to create multiple geo indexes on the same field.
 */
export class DuplicateGeoIndexError extends MongoServerError {
  declare readonly code: 16800;

  constructor(field: string) {
    super(`can't have 2 geo indexes on a single collection: already have ${field}`, 16800);
  }
}

/**
 * Error thrown when coordinates are out of valid bounds.
 */
export class CoordinateOutOfBoundsError extends MongoServerError {
  declare readonly code: 16755;

  constructor(type: 'longitude' | 'latitude', value: number) {
    super(`Can't extract geo keys: ${type}/latitude is out of bounds, ${type}: ${value}`, 16755);
  }
}
