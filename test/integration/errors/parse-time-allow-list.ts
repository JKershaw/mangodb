/**
 * MAN-47 parse-time oracle: the allow-list, and the progress measure.
 *
 * `parse-time-inventory.test.ts` requires every operator, matcher operator, top-level filter
 * key and stage to have a row in the oracle table (`covers` in `parse-time-oracle-rows.ts`)
 * or an entry here. An entry is one of two things:
 *
 *   - UNMIGRATED: the name's parse-time argument checks are not done yet. Its owner is the
 *     piece of the MAN-47 plan that migrates it. That piece adds oracle rows for the name
 *     (rows first, red) and deletes the entry in the same change. This list starts full and
 *     must end with no entries.
 *   - PROBED_NONE: a server was probed and checks nothing about this name's arguments when it
 *     parses, so there is nothing to migrate. Each entry carries what was probed.
 *     An operator the server does check at parse time never belongs here.
 *
 * A name with a row must not also be listed (the test fails), and a listed name must exist
 * in the code (so a removed operator cannot linger).
 */
import type { Owner } from './parse-time-oracle-rows.ts';

export const UNMIGRATED: Readonly<Partial<Record<Owner, string[]>>> = {
  'MAN-90': [
    'operator:$concat',
    'operator:$indexOfBytes',
    'operator:$indexOfCP',
    'operator:$ltrim',
    'operator:$regexFind',
    'operator:$regexFindAll',
    'operator:$regexMatch',
    'operator:$replaceAll',
    'operator:$replaceOne',
    'operator:$rtrim',
    'operator:$split',
    'operator:$strLenBytes',
    'operator:$strLenCP',
    'operator:$strcasecmp',
    'operator:$substrBytes',
    'operator:$substrCP',
    'operator:$toLower',
    'operator:$toString',
    'operator:$toUpper',
    'operator:$trim',
  ],
  'MAN-91': [
    'operator:$allElementsTrue',
    'operator:$anyElementTrue',
    'operator:$arrayToObject',
    'operator:$concatArrays',
    'operator:$first',
    'operator:$firstN',
    'operator:$in',
    'operator:$indexOfArray',
    'operator:$isArray',
    'operator:$last',
    'operator:$lastN',
    'operator:$maxN',
    'operator:$minN',
    'operator:$objectToArray',
    'operator:$range',
    'operator:$reverseArray',
    'operator:$setDifference',
    'operator:$setEquals',
    'operator:$setIntersection',
    'operator:$setIsSubset',
    'operator:$setUnion',
    'operator:$size',
    'operator:$slice',
    'operator:$sortArray',
    'operator:$zip',
  ],
  'piece-7': [
    'operator:$dateAdd',
    'operator:$dateDiff',
    'operator:$dateFromParts',
    'operator:$dateFromString',
    'operator:$dateSubtract',
    'operator:$dateToParts',
    'operator:$dateToString',
    'operator:$dayOfMonth',
    'operator:$dayOfWeek',
    'operator:$dayOfYear',
    'operator:$hour',
    'operator:$isoDayOfWeek',
    'operator:$isoWeek',
    'operator:$isoWeekYear',
    'operator:$millisecond',
    'operator:$minute',
    'operator:$month',
    'operator:$second',
    'operator:$week',
    'operator:$year',
  ],
  'piece-8': [
    'operator:$acos',
    'operator:$acosh',
    'operator:$asin',
    'operator:$asinh',
    'operator:$atan',
    'operator:$atan2',
    'operator:$atanh',
    'operator:$convert',
    'operator:$cos',
    'operator:$cosh',
    'operator:$degreesToRadians',
    'operator:$getField',
    'operator:$isNumber',
    'operator:$mergeObjects',
    'operator:$radiansToDegrees',
    'operator:$setField',
    'operator:$sin',
    'operator:$sinh',
    'operator:$tan',
    'operator:$tanh',
    'operator:$toBool',
    'operator:$toDate',
    'operator:$toDecimal',
    'operator:$toDouble',
    'operator:$toInt',
    'operator:$toLong',
    'operator:$toObjectId',
    'operator:$type',
  ],
  'piece-9': [
    'operator:$avg',
    'operator:$max',
    'operator:$min',
    'operator:$stdDevPop',
    'operator:$stdDevSamp',
    'operator:$sum',
  ],
  'piece-10': [
    'stage:$bucket',
    'stage:$bucketAuto',
    'stage:$count',
    'stage:$densify',
    'stage:$documents',
    'stage:$fill',
    'stage:$geoNear',
    'stage:$graphLookup',
    'stage:$limit',
    'stage:$merge',
    'stage:$out',
    'stage:$redact',
    'stage:$replaceRoot',
    'stage:$replaceWith',
    'stage:$sample',
    'stage:$setWindowFields',
    'stage:$skip',
    'stage:$sort',
    'stage:$sortByCount',
    'stage:$unset',
    'stage:$unwind',
  ],
};

/** name -> what was probed on which server. */
export const PROBED_NONE: Readonly<Record<string, string>> = {
  'matcher:$eq':
    'mongo:8.3.18: {a: {$eq: <regex>}} and {a: {$eq: 1}} parse on an empty collection; an operand of any type is a value to compare (MAN-87)',
  'matcher:$exists':
    "mongo:8.3.18: {a: {$exists: 'x'}} and {a: {$exists: {}}} parse on an empty collection; any value is read as truthy or falsy (MAN-87)",
  'top:$comment':
    'mongo:8.3.18: {$comment: {x: 1}} parses on an empty collection; the value is never read (MAN-87)',
};
