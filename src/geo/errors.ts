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
