/**
 * MAN-47 parse-time oracle: the allow-list.
 *
 * `parse-time-inventory.test.ts` requires every operator, matcher operator, top-level filter
 * key and stage to have a row in the oracle table (`covers` in `parse-time-oracle-rows.ts`)
 * or an entry here. An entry says a server was probed and checks nothing about this name's
 * arguments when it parses, so there is nothing to migrate. Each entry carries what was
 * probed. An operator the server does check at parse time never belongs here.
 *
 * A name with a row must not also be listed (the test fails), and a listed name must exist
 * in the code (so a removed operator cannot linger). MAN-47 is finished, so this is the only
 * kind of entry there is; a new operator without a row gets one here only after a probe.
 */

/** name -> what was probed on which server. */
export const PROBED_NONE: Readonly<Record<string, string>> = {
  'matcher:$eq':
    'mongo:8.3.18: {a: {$eq: <regex>}} and {a: {$eq: 1}} parse on an empty collection; an operand of any type is a value to compare (MAN-87)',
  'matcher:$exists':
    "mongo:8.3.18: {a: {$exists: 'x'}} and {a: {$exists: {}}} parse on an empty collection; any value is read as truthy or falsy (MAN-87)",
  'top:$comment':
    'mongo:8.3.18: {$comment: {x: 1}} parses on an empty collection; the value is never read (MAN-87)',
};
