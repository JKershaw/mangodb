# Changelog

All notable changes to `@jkershaw/mangodb` are listed here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project follows
[Semantic Versioning](https://semver.org/); while the version is 0.x, a minor release may
contain breaking changes, and they are marked **Breaking**.

Earlier history (0.1.0 and 0.1.1) is in git and on npm. Ticket ids (MAN-n) are the project's
tracker; `docs/COMPATIBILITY.md` is the register of what MangoDB does and does not match.

## [Unreleased]

## [0.3.2] - 2026-12-24

The code is the same as 0.3.1.

### Changed

- **Releases are built, tested and uploaded to npm by GitHub Actions**, from a version tag in this
  repository, and approved by a maintainer. Earlier versions were published from a local machine.

## [0.3.1] - 2026-12-24

### Fixed

- **A saved document could stay hidden from searches that use an index until something else was
  saved to the collection** (MAN-104). It was in 0.3.0 only. The document was always safe in the
  file; a `find` that ran in the short moment between the document being written and the save
  being confirmed could leave the index without it. Such a search no longer keeps the index it
  built, so the next one builds it again from the whole file.

## [0.3.0] - 2026-12-23

Everything merged since the 0.2.0 tag (`v0.2.0`, `7ac19e0`).

**Upgrading from 0.2.0 or older: read this first.**

- Collection files change format the first time they are written (by any insert, update,
  replace or delete). A file that is only read is left as it is.
- 0.2.0 and older cannot read a converted file.
- Copy your data folder before you upgrade, for example `cp -r ./data ./data.backup`.

To go back, see the NDJSON bullet under **Breaking** below and
[Convert a collection file back to a JSON array](docs/MIGRATION.md#convert-a-collection-file-back-to-a-json-array).

### Breaking

- **Server-side errors are `MongoServerError`** (MAN-13). Every typed server error now extends
  `MongoServerError`: its `name` is `'MongoServerError'` (it used to be the subclass's name), and
  it carries a numeric `code`, the server's `codeName`, `errmsg` and `errorResponse`, with the
  server's message text. `instanceof` the old classes still works. `BadHintError.code` is now 2
  (`BadValue`). Single writes drop `codeName`, as the driver does; `insertMany` and `bulkWrite`
  throw `MongoBulkWriteError`. Code that compared `err.name` to a class name must change.
- **Options a method does not honour throw `UnsupportedOptionError`** instead of being silently
  ignored (MAN-74). A small set that cannot change a single-process file store's result is
  accepted without effect (for example `writeConcern`, `maxTimeMS`, `comment`); see "Options" in
  `docs/COMPATIBILITY.md`.
- **`dropIndex` and `dropIndexes` of an index that does not exist now do nothing** (MAN-70),
  as on MongoDB 8.3, instead of throwing `IndexNotFound` (code 27). MangoDB tracks 8.3 only.
  Dropping `_id_` still throws code 72, and a collection that does not exist still throws code 26.
  `IndexNotFoundError` is still exported, but nothing in MangoDB throws it any more.
- **MangoDB follows MongoDB 8.3's messages and codes where 8.3 changed them** (MAN-70). A hint
  that names no index is the bare `hint provided does not correspond to an existing index` (code
  2) and `$near`/`$nearSphere` without a geo index the bare `unable to find index for $geoNear
  query` (code 291), with no planner dump around them (`BadHintError` and `GeoIndexRequiredError`
  lose their query arguments); `$documents` outside a database-level aggregate says `database or
  cluster-level aggregation`; an invalid `$near` or `$geoNear` point is `invalid point provided to
  geo near query: <the argument>`; `$toDouble` of text with no number is `Invalid number`, and
  trailing text `Did not consume whole string` (no full stop); a whitespace-only date string is
  `Error parsing date string`; `$$CLUSTER_TIME` is refused in an update, as it is in `aggregate`;
  `$split` with a non-string, non-regex separator is code 40086 and `$replaceOne`/`$replaceAll`
  with such a `find` is 10503903.
- **`$out: { coll }` without `db` is refused**, as on the server (code 40414) (MAN-59).
- **Names that could leave the data directory are refused or encoded** (MAN-59). Database and
  collection names go through one validated name-to-file rule. Names the server accepts but that
  are unsafe as file names (`a/b`, `x.indexes`) are encoded on disk; every other name keeps its
  existing file name. `docs/MIGRATION.md` notes the escaping.

- **Unique indexes key each array element, a collection has one text index, and `$merge` needs a
  unique index on its `on` fields** (MAN-50). These are checks MangoDB lacked, so writes that used
  to succeed now fail as they do on the server: a unique index on `{ a: 1 }` refuses `{ a: [2, 3] }`
  after `{ a: [1, 2] }` (11000, `dup key: { a: 2 }`), and an empty array is the key `undefined`;
  a unique compound index refuses two arrays in one key (171); a second text index is 67 (or 85
  when it is the same index); a `$merge` whose `on` fields no unique index covers is 51183, raised
  before any stage runs, and a malformed `on` is 51186, 51187, 51134, 40352, 40353 or 31465. A data
  file that already holds documents sharing an array element refuses writes that touch that key.
  `$lookup`, `$graphLookup` and `$unionWith` with an empty collection name carry the server's text
  (`$lookup` and `$graphLookup` check it first). The non-unique case of 171 and a failing
  `createIndexes` batch are listed in [Deviations](docs/COMPATIBILITY.md#deviations).
- **A collection file is NDJSON, and a MangoDB from before it cannot read one** (MAN-83, MAN-84,
  MAN-44). `<db>/<collection>.json` is now a header line, one compact Extended JSON document per
  line, and commit lines (`["commit",n]`, with `["begin",bytes]` before each appended batch); see
  the file-format row under "Deviations" in `docs/COMPATIBILITY.md`. A JSON-array file (every
  earlier version, or a `mongoexport --jsonArray` file) is still read, and its first write
  converts it. Back up the data folder before upgrading: 0.2.0 throws `SyntaxError: Expected a
  JSON array in <file>` on a converted file and leaves it alone. To go back, or to give a tool an
  array, convert a file that no process is writing and whose line 1 is the header
  `{"mangodb":"ndjson","v":1}` (a file that is still a JSON array needs no conversion, and the
  command below would drop its first document):

  ```bash
  tail -n +2 users.json | grep -v '^\[' | jq -s . > users.array.json
  ```

  (Drops the header line and every line starting with `[`; `mongoimport` without `--jsonArray`
  takes the output of the first two commands as it is. See "Convert a collection file back to a
  JSON array" in `docs/MIGRATION.md`.) A hand edit now has to keep the commit counts and batch
  byte lengths right, or the next read throws `Corrupt collection file <path>, line <n>: ...`
  (`docs/TROUBLESHOOTING.md`). Two processes on one folder, already unsupported, can now also
  leave a file the next read refuses, instead of only losing updates.

### Security

- `db('..').dropDatabase()` could delete the parent of the data directory, and a collection
  named like `../../victim` could rewrite or drop files outside the store. Names can no longer
  leave `dataDir` (MAN-59).
- Field paths named `__proto__`, `constructor` or `prototype` can no longer reach
  `Object.prototype`; they are ordinary field names, as on mongod (MAN-60). `$jsonSchema`
  `required`/`properties`/`dependencies` and `$sortArray` read own fields only.
- A regex with nested unbounded quantifiers is refused before it is compiled, in `$regex`,
  `$regexMatch`, `$regexFind`, `$regexFindAll` and `$jsonSchema` `pattern`/`patternProperties`
  (error 51091, or 51111 for the operators), because such a pattern can block the event loop
  (MAN-60).

### Fixed

- Indexed queries returned fewer rows than a full scan after another client wrote to the same
  data folder, and for a regex filter value; index data is now tied to the on-disk state it was
  built from, and regexes are left to the matcher (MAN-51).
- Index lookups only narrow the candidates now and the matcher decides, which fixes a range on a
  non-leading compound field, a dropped top-level `$and`, `$gt` plus `$gte` bounds, cross-type
  ranges, multikey fields and natural order for `limit`/`skip`/`findOne` (MAN-54).
- `find` matches arrays, `null`, missing fields, embedded documents, `BSONRegExp` and strings as
  MongoDB does: range operators are type-bracketed and match an array when any element does,
  `$lt`/`$lte` no longer match `null` or a missing field, embedded documents compare in key
  order, and strings compare in UTF-8 code point order (MAN-64).
- One BSON order serves sort, index, the matcher and `$min`/`$max`: BinData, embedded documents
  field by field, and every numeric class (number, Int32, Double, Long, Decimal128) by exact
  value with NaN first (MAN-69).
- BSON values keep their type through storage and come back as the driver returns them
  (Decimal128, Long, Timestamp, regex, MinKey, MaxKey, NaN, Infinity, -0). `$group`, `distinct`
  and `$addToSet` no longer treat an ObjectId and its hex string, or a Date and its ISO string,
  as the same key. A regex literal reaches `$regexMatch` and `$regexFind` intact (MAN-68).
- An ObjectId from any copy of the `bson` package matches one from another copy (MAN-68).
- `findOneAndUpdate` applies `arrayFilters` and the positional `$` operator, as `updateOne`,
  `updateMany` and bulk updates do; all of them run one update core and one upsert builder
  (MAN-71). The positional `$` uses the query matcher (MAN-72).
- Every insert and upsert path refuses a duplicate `_id`; a GridFS file's row is committed before
  its bytes (MAN-75).
- Expression field paths (`'$a.b'`, `'$$var.a.b'`) through arrays and nested arrays return what
  the server returns; a missing `$group` key is `null`, `$push` and `$addToSet` skip a missing
  value, and `'$__proto__.a'` reads nothing (MAN-76).
- `$group`, window frames and `$project` share one accumulator engine. `$min`/`$max` compare
  arrays whole, `$$ROOT`/`$$CURRENT`/`$$NOW` work in accumulator arguments, `$stdDevPop` and
  `$stdDevSamp` count NaN and Infinity, and `$sum`, `$avg`, `$min`, `$max`, `$stdDevPop` and
  `$stdDevSamp` work as expression operators (MAN-77).
- `$densify` returns the originals and the generated grid, merged (MAN-78).
- Date handling matches the server (MAN-79): `$dateDiff` counts unit boundaries and honours
  `startOfWeek`; `$week` and `$isoWeek` return the server's numbers (and `%V`, `%U`,
  `$isoWeekYear` and `$dateToParts` with `iso8601` follow); `$toDate`, `$convert` and
  `$dateFromString` share one string-to-date parser that reads the server's grammar;
  `$dateAdd` and `$dateSubtract` clamp month, quarter and year steps (2024-01-31 plus one month
  is 2024-02-29, not 2 March).
- `$near`, `$nearSphere` and `$geoNear` measure the distance to the nearest point of any
  geometry (lines, polygons with holes, `Multi*`, `GeometryCollection`), not only points
  (MAN-80).
- One write lock per data file: `$merge`, `$out`, `rename`, `dropDatabase` and a second
  `MangoClient` on the same folder now take it, and `$out` replaces its target in one step so a
  reader never sees it empty (MAN-61).
- `countDocuments` honours `skip` and `limit` as mongod does, a bad `hint` is refused with code 2
  and the server's planner text on every method that takes one, and an unknown `bulkWrite`
  operation kind throws the driver's `MongoInvalidArgumentError` (MAN-74).
- An update filter the server rejects is reported bare by `updateOne` and `updateMany`, without a
  "Plan executor error" prefix (MAN-71).

### Changed

- **Every filter and expression is parsed at the command: MAN-47 is complete** (MAN-97, the
  closing piece). MAN-87 to MAN-96 moved the argument checks for filters, expression operators,
  accumulators, stages, nested pipelines and update pipelines out of the per-document evaluator and
  into one walk at the command; this change finishes and proves it. **Behaviour change:** input that
  used to succeed on an absent, empty or non-matching collection, because no document reached the
  invalid operator, now throws the server's error, whichever operator, stage or entry point it is in.
  Valid input behaves as before. `docs/COMPATIBILITY.md` no longer lists parse-time validation as a
  known difference (the MAN-48 optimizer-constant row stays). A test-only tripwire
  (`MANGODB_PARSE_TRIPWIRE=1`, set by `npm test`) now fails the suite if `matchesFilter` or
  `evaluateExpression` is given a filter or expression no command walk visited; production pays
  nothing. Still lazy, as before: a `createIndexes` `partialFilterExpression` is not parsed when the
  index is created (finding-cc7a0aa7).
- **A malformed filter is refused when the command is parsed, whatever the collection holds**
  (MAN-87, part of MAN-47). `find`, `findOne`, `countDocuments`, `distinct`, the delete, update,
  replace and `findOneAnd*` verbs, `bulkWrite`, `listCollections`, array filters, `$pull`
  conditions and `$elemMatch` projections walk the whole filter once, at the command, and raise the
  server's code, message and prefix for `{a: {$in: 1}}`, `{$and: []}`, a bad `$regex`, `$size`,
  `$type`, `$mod`, bit operator, `$jsonSchema` and the rest, on an absent or empty collection, on
  one with no matching document, in a branch of `$or` no document reaches and with an index. They
  used to raise only when a document reached the operator. Valid filters are untouched. Visible
  differences: a regex under `$gt`/`$gte`/`$lt`/`$lte`/`$ne`, a `$in` entry that is an operator
  document, a `$where`, `$sampleRate` or `$alwaysTrue` of the wrong type and an `$and`/`$or`/`$nor`
  entry that is not an object are now refused as on the server; `{$regex, $options}` inside
  `$elemMatch` is one test (it used to be two, and its `$options` alone was refused). See
  [Filters are parsed at the command](docs/COMPATIBILITY.md#filters-are-parsed-at-the-command).
- **Expressions are parsed at the command: `$expr`, `$project`, `$addFields`, `$set`** (MAN-88,
  part of MAN-47). An unknown operator, an undefined variable (`$$f` inside a `$map` that binds
  only `e`), a bad field path or variable name, an operator object with several keys, and the
  argument errors of `$cond`, `$ifNull`, `$switch`, `$let`, `$map`, `$filter` and `$reduce` are
  raised with the server's code, message and prefix on an absent, empty or non-matching
  collection and in an untaken branch, not only when a document reaches them. Visible
  differences: `$$DESCEND`, `$$PRUNE` and `$$KEEP` are undefined outside `$redact`, as on the
  server; `$map`, `$filter` and `$reduce` now refuse missing or unknown parameters and a bad `as`
  (they used to evaluate `undefined`); an update pipeline's `$set: {x: {$nope: 1}}` is refused
  before any document is matched. Other operators keep their per-document checks. See
  [Expressions are parsed at the command](docs/COMPATIBILITY.md#expressions-are-parsed-at-the-command).
- **Accumulators are parsed at the command** (MAN-94, part of MAN-47). In a top-level `$group`, an
  accumulator given an array (`{$sum: [1, 2]}`) is refused with 40237 ("The $sum accumulator is a
  unary operator"), an unknown one with 15952, `$count` with an argument other than `{}` with 14,
  and an error inside an accumulator's argument or the `_id` expression (an unknown operator, an
  undefined variable, a wrong argument count, a bad object-literal key) with the server's code and
  message, on an absent, empty or non-matching collection, in an untaken branch, in a `$facet` or
  `$unionWith` pipeline and before any earlier stage's documents are read. The fields are read in key
  order and the missing `_id` (15955) is raised after them, as on the server. The window functions
  of `$setWindowFields` (`$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`,
  `$stdDevPop`, `$stdDevSamp`) have their operand walked, and `$count` takes only `{}` (code 9);
  `$sum`, `$avg`, `$min`, `$max`, `$stdDevPop` and `$stdDevSamp` as expressions have their operands
  walked. Visible differences: `$group: {x: {$sum: [1, 2]}}` and `$group: {x: {$count: 1}}` used to be
  accepted; a `$bucket` or `$bucketAuto` `output` field that is not an accumulator object
  (`{x: 1}`) or has two operators is now refused (40234, 40238) where it was ignored. A
  `$group` inside a `$lookup` pipeline was still only checked when a document reached it (MAN-95
  parses it at the command). See
  [Expressions are parsed at the command](docs/COMPATIBILITY.md#expressions-are-parsed-at-the-command).
- **Every stage's arguments and every nested pipeline are parsed at the command** (MAN-95, part of
  MAN-47, the last piece). A bad filter in `$match` or in a `$lookup`, `$facet` or `$unionWith`
  pipeline, a bad `$sort`, `$replaceRoot`, `$sortByCount`, `$redact`, `$bucket`, `$bucketAuto`,
  `$densify`, `$fill`, `$setWindowFields`, `$graphLookup`, `$geoNear`, `$merge`, `$out`, `$unset`
  or `$documents` argument is raised with the server's code, message and stage prefix on an
  absent, empty or non-matching collection, and an empty outer input no longer hides an error in a
  nested pipeline. Each pipeline is prepared once however many documents run it. The envelope
  errors (40323, 40324, 40601, 40602, 73) stay first. A `$lookup` `let` name is in scope in the
  pipelines nested in its own, as on the server. Visible differences: arguments that used to be
  ignored are refused (an unknown `$bucketAuto` option, a `$fill` output with an unknown key, a
  `$count` field with a null byte). See
  [Expressions are parsed at the command](docs/COMPATIBILITY.md#expressions-are-parsed-at-the-command).
- **Update pipelines are parsed at the command, not by a dry run** (MAN-96, part of MAN-47).
  `updateOne`, `updateMany`, `findOneAndUpdate` and `bulkWrite` give an update pipeline the stage
  preparation `aggregate` makes, instead of running its stages on an empty input. The errors are
  the same ones the server gives, with the same shape: a malformed expression is a write error
  (`updateOne` no `codeName`, `findOneAndUpdate` one, an ordered `bulkWrite` one `writeErrors`
  entry), a malformed stage envelope stays a command error, and a pipeline error still beats a
  filter error. Visible difference: a `$project` specification's own errors (`{$project: {}}` 51272,
  mixing inclusion and exclusion 31253/31254) are now raised when `aggregate` parses the command,
  in stage order with every other parse error, instead of when the stage first runs; in a
  multi-stage `aggregate` an earlier stage's run-time error no longer comes before a later
  `$project`'s specification error. See
  [Pipeline-Style Updates](docs/COMPATIBILITY.md#pipeline-style-updates).
- **Type conversion, object and trigonometry operators are parsed at the command** (MAN-93, part
  of MAN-47). The wrong number of arguments to `$sin`, `$cos`, `$tan`, `$asin`, `$acos`, `$atan`,
  `$atan2`, `$sinh`, `$cosh`, `$tanh`, `$asinh`, `$acosh`, `$atanh`, `$degreesToRadians`,
  `$radiansToDegrees`, `$type`, `$isNumber` (16020) and `$toInt`, `$toDouble`, `$toBool`, `$toDate`,
  `$toDecimal`, `$toLong`, `$toObjectId` (50723), the argument of `$convert` (code 9: not an
  object, an unknown name, a missing `input` or `to`), of `$getField` (3041701-3041703) and of
  `$setField` (4161100-4161103, and the constant `field` 4161106-4161108) is raised with the
  server's code, message and prefix on an absent, empty or non-matching collection, in an untaken
  branch and in `$expr`; so is an error inside any operand of these and of `$mergeObjects`.
  Value-dependent errors (the type or range of a value, a value that does not convert, `$convert`'s
  `to`, a `$getField` field that is not a string) stay per document. Valid input that used to
  misbehave is now read as on the server: a list of one is the argument of a trigonometric
  operator, `$type` and `$isNumber` (they evaluated the list itself, so `{$type: ['$a']}` answered
  `array`), and the variables of an enclosing `$map`, `$let` or `$filter` reach those operators and
  `$atan2` (they dropped them). Visible differences: `{$getField: {field: 'a'}}` (no `input`) is
  refused (3041703), as on the server, where it used to read `$$CURRENT`; `$setField` reports a
  missing `value` (4161103) before a missing `input` (4161109), and a `field` that is an object or
  an array is 4161106 (it was 4161107). See
  [Expressions are parsed at the command](docs/COMPATIBILITY.md#expressions-are-parsed-at-the-command).
- **Date operators are parsed at the command** (MAN-92, part of MAN-47). The wrong argument to
  `$year`, `$month`, `$dayOfMonth`, `$hour`, `$minute`, `$second`, `$millisecond`, `$dayOfWeek`,
  `$dayOfYear`, `$week`, `$isoWeek`, `$isoWeekYear`, `$isoDayOfWeek` (40536 for a list that is not
  one long, 40539 for a missing `date`, 40535 for an unknown name), `$dateAdd`, `$dateSubtract`
  (5166400-5166402), `$dateDiff` (5166301-5166305), `$dateFromParts` (40516, 40489, 40525, 40518,
  40519), `$dateToParts` (40520, 40522, 40524), `$dateFromString` (40540-40542) and
  `$dateToString` (18534, 18628, 18629) is raised with the server's code, message and prefix on an
  absent, empty or non-matching collection, in an untaken branch and in `$expr`; so is an error
  inside any operand of these, `timezone` included. Value-dependent errors (the type of a date,
  `amount`, `unit` or a part, a format character) stay per document. Valid input that used to
  misbehave is now read as on the server: the extractors accept a list of one and `{date: ...}`
  (they used to read the list or the object as a value and fail), and `$dateToParts` evaluates
  `iso8601` (a field or expression; a non-boolean value is 40521, a null one answers null) where
  it used to read the expression itself as true. A `timezone` is still not honoured: it is parsed
  and ignored as before, and the extractors refuse it. See
  [Expressions are parsed at the command](docs/COMPATIBILITY.md#expressions-are-parsed-at-the-command).
- **Array, set and object-array operators are parsed at the command** (MAN-91, part of MAN-47).
  The wrong number of arguments to `$size`, `$first`, `$last`, `$isArray`, `$reverseArray`,
  `$arrayToObject`, `$objectToArray`, `$allElementsTrue`, `$anyElementTrue` (16020, exactly 1),
  `$arrayElemAt`, `$in`, `$setDifference`, `$setIsSubset` (16020, exactly 2), `$slice`, `$range`
  (28667, 2 to 3), `$indexOfArray` (28667, 2 to 4) and `$setEquals` (17045, at least 2), and a
  malformed argument to `$firstN`, `$lastN` (5787801), `$minN`, `$maxN` (5787900), both with
  5787901, 5787906, 5787907; `$zip` (34460-34467) and `$sortArray` (2942500-2942507, including a
  `sortBy` that is not 1, -1 or a document of 1/-1 fields), are raised with the server's code,
  message and prefix on an absent, empty or non-matching collection, in an untaken branch and in
  `$expr`; so is an error inside any operand of these and of `$concatArrays`, `$setUnion` and
  `$setIntersection`. Value-dependent errors (the type of an input, `n`, a `$range` step, an index)
  stay per document. Valid input that used to misbehave is now read as on the server: a
  one-element list is the argument (`{$size: ['$arr']}` used to count the list, `{$first:
  ['$arr']}` returned the array), a bare `$setUnion`/`$setIntersection` argument no longer fails,
  `$isArray` with a two-element list is refused (16020) instead of answering true, and a variable
  from an enclosing `$map`, `$let` or `$filter` reaches `$size`, `$first`, `$last`, `$isArray`,
  `$reverseArray`, `$arrayToObject`, `$objectToArray` and the other operands of the family that
  dropped it. The `$firstN` family prints a non-object specification as the server does
  (`[ "$a" ]`).
- **String and regex operators are parsed at the command** (MAN-90, part of MAN-47). The wrong
  number of arguments to `$toUpper`, `$toLower`, `$strLenCP`, `$strLenBytes` (16020, exactly 1),
  `$strcasecmp`, `$split` (16020, exactly 2), `$substrCP`, `$substrBytes` (16020, exactly 3),
  `$indexOfCP`, `$indexOfBytes` (28667, 2 to 4) and `$toString` (50723), and a malformed argument
  to `$trim`, `$ltrim`, `$rtrim` (not an object 50696, no `input` 50695, an unknown name 50694),
  `$regexMatch`, `$regexFind`, `$regexFindAll` (not an object 51103, no `input` 31022, no `regex`
  31023, an unknown name 31024) and `$replaceOne`, `$replaceAll` (not an object 51751, no `input`
  51749, `find` 51748 or `replacement` 51747, an unknown name 51750), are raised with the server's
  code, message and prefix on an absent, empty or non-matching collection, in an untaken branch
  and in `$expr`; so is an error inside any operand of these and of `$concat`. Value-dependent
  errors (the type of an input, a regex or option that is a field) stay per document. Valid input
  that used to fail or misbehave is now accepted as on the server: a one-element list
  (`{$toUpper: ['$a']}`), a bare `$concat` argument (it used to be read character by character),
  and a variable from an enclosing `$map`, `$let` or `$filter` in the operand of every operator
  above that dropped variables (`$toUpper`, `$toLower`, `$substrCP`, `$substrBytes`, `$strLenCP`,
  `$strLenBytes`, `$split`, `$trim` family, `$toString`, `$indexOfCP`, `$indexOfBytes`).
- **Arithmetic, comparison and boolean operators are parsed at the command** (MAN-89, part of
  MAN-47). The wrong number of arguments to `$abs`, `$ceil`, `$floor`, `$exp`, `$ln`, `$log10`,
  `$sqrt`, `$not` (16020, exactly 1), `$subtract`, `$divide`, `$mod`, `$pow`, `$log`, `$eq`,
  `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$cmp` (16020, exactly 2) and `$round`, `$trunc` (28667,
  1 or 2), and a `$rand` argument that is not an empty object or array (10065, 3040501), are
  raised with the server's code, message and prefix on an absent, empty or non-matching
  collection, in an untaken branch and in `$expr`; so is an error inside any operand of these and
  of `$add`, `$multiply`, `$and` and `$or`. Value-dependent errors (a zero divisor, `$ln` of a
  non-positive field, a non-numeric operand, `$round`'s precision) stay per document. Valid input
  that used to fail is now accepted as on the server: a one-element list (`{$abs: ['$a']}`), a
  bare argument to `$add`/`$multiply` (`{$add: '$a'}`), and a variable from an enclosing `$map`,
  `$let` or `$filter` in the operand of `$abs`, `$ceil`, `$floor`, `$exp`, `$ln`, `$log`, `$log10`,
  `$sqrt`, `$pow`, `$mod`, `$round` or `$trunc` (the handlers ignored variables there).
  `{$not: []}` is now an arity error, not `true`.
- **Inserts no longer rewrite the collection** (MAN-83, MAN-84, MAN-44). `insertOne`, `insertMany`,
  upserts and `$merge` inserts append one batch to the end of the file, fsync it and write a
  commit line; bytes written per insert no longer grow with the collection (100 against 5,000
  documents is the test's witness). `insertOne` and `insertMany` read no stored document.
  Update, replace and delete still rewrite the file with only the live documents, which is also
  the compaction, so the file holds no dead lines. A write that a crash cut short is ignored by
  reads and removed by the next write.
- **Key-state limits** (MAN-82, MAN-44). The first insert in a process streams the collection
  once to build the key state (about 2.5 s for an 81 MB, 500,000-document file on one
  development machine); later inserts are constant cost. At most 1,000,000 keys stay resident
  (roughly 90 MB for ObjectId keys), and a collection over that rebuilds from the file on every
  insert: correct, but a scan each time. See `docs/TROUBLESHOOTING.md`.
- `insertOne` and `insertMany` check `_id` and unique keys against resident key state (one set of
  keys per unique index and collection, valid only for the stamp of the files it was built from)
  instead of the stored documents, so a warm insert no longer rebuilds every key set. Errors,
  their order and partial-success rules are unchanged; at most 1,000,000 keys stay resident, least
  recently used first out, and an outside edit of the files rebuilds the state. No file-format
  change (MAN-82, the first step of MAN-44).
- `find()` cursors that are iterated (`for await`, `next`, `hasNext`, `forEach`, `stream`) on a
  plain scan read the file as they go and stop once `skip` + `limit` matches are found, and
  `findOne()` without a sort stops at the first match. `countDocuments`, `distinct`,
  `estimatedDocumentCount` and `stats()` no longer build the collection as an array. Sorted,
  indexed, `$text`, `$near` and `$natural: -1` queries still materialise. Changing
  `sort`/`limit`/`skip`/`hint` after reading has begun throws `MongoCursorInUseError` (MAN-21).
- `require('@jkershaw/mangodb')` works (the `exports` map gained a `default` condition)
  (MAN-51).
- A GitHub install (`github:JKershaw/mangodb#<ref>`) builds `dist/` on install, because
  `prepare` runs the build; registry installs ship built (MAN-51). The README says so (MAN-70).
- The `bson` dependency range is `^6.10.4 || ^7`. The suite runs against both, and an ObjectId
  from either copy matches (MAN-70).
- The CI MongoDB jobs run `mongo:8.3` (MAN-70). Behaviour is tracked against MongoDB 8.3.
- `mongodb-memory-server`, whose postinstall downloaded a 140 MB `mongod`, and the unused
  `eslint-plugin-prettier` are no longer dependencies. CI actions are pinned by commit SHA, with
  a weekly scheduled run (MAN-62).
- `docs/COMPATIBILITY.md` is the one support table and deviations register; the other docs link
  to it (MAN-67).

### Added

- A one-time process warning when a collection reaches 10,000 documents (MAN-45): `MangoDBWarning`,
  code `MANGODB_COLLECTION_SIZE`, once per collection file per process, pointing at `insertMany`.
  `new MangoClient(dir, { warnOnCollectionSize: false })` silences it. Count only: a few thousand
  very large documents do not trigger it. See "Deviations" in `docs/COMPATIBILITY.md`.
- Pipeline-style updates: `updateOne`, `updateMany`, `findOneAndUpdate` and bulk
  `updateOne`/`updateMany` accept an array of aggregation stages (MAN-73).
- `arrayFilters` and `hint` on `findOneAndUpdate` and bulk `updateOne`/`updateMany` (MAN-71).
- `$out` and `$merge` honour `db` (MAN-59).
- `$split`, `$replaceOne` and `$replaceAll` take a regular expression, and `$toString` and
  `$convert` to `string` write an object or an array as JSON, as MongoDB 8.3 does (MAN-70).
- `$replaceOne` with a string `find` takes the replacement literally: `$&`, `$1` and `$$` were
  expanded as JavaScript `replace` patterns (MAN-70).
- `UnsupportedOptionError` (MAN-74), `UnsafeRegexError` (MAN-60) and `MongoBulkWriteError` as an
  export of `errors.ts` (MAN-13).

## [0.2.0] - 2026-12-20

### Added

- `GridFSBucket` with on-disk file storage, and a `Binary` round-trip (MAN-46).

### Fixed

- Collection files are read as a stream, so large collections stay readable.
