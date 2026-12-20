# Errors

How MangoDB reports failures: `MongoServerError` and the server's codes, names and messages.

## Lessons

- **Probe a real server; never write an error message from memory.** Most of MangoDB's old messages were invented, and many server texts have quirks: missing spaces (`$indexOfArrayrequires`), typos (`mustall`), a leading space (` invalid flag in regex options`). Use a field path (`'$x'`), not a literal: the server constant-folds literals and changes the prefix (MAN-13).
- **The prefix belongs to the command or stage, not the operator.** Operators throw the bare inner message; `src/aggregation/stage-errors.ts` adds the executor or `Invalid $<stage>` prefix once, from `AggregationDbContext.namespace`. Throw parse-time errors with `expressionParseError` so they get the stage prefix, not the executor one (MAN-13).
- **Write paths lose the codeName.** For single-document writes the driver rethrows the write error, which has no `codeName`; `insertMany`/`bulkWrite` throw `MongoBulkWriteError`. Only command errors (find, findAndModify, createIndexes, rename) carry one. `asWriteError` in `src/collection.ts` reshapes errors to match (MAN-13).
- **Print values in errors with `src/bson-format.ts`.** The server prints BSON its own way (`{a: 1}` vs `{ a: 1 }` depending on the message, `%.16g` doubles with a trailing `.0`). Several formatters were added in parallel in MAN-13 (`bson-format.ts`, `formatValueForError` in operators/array.ts, `formatServerValue` in utils.ts, ones in stage-errors.ts) and still need merging.
- **When an inline throw replaces a typed error class, delete the class.** MAN-13 moved the `$geoNear` and geo-shape errors to inline `stageError`/`MongoServerError` throws and left seven classes in `src/geo/errors.ts` (plus bare-`Error` helpers in `geo/geometry.ts`) that nothing threw, each with older wording than the live path. An orphan class reads as the owner of its message and misleads the next audit; `tsc` will tell you when it is safe to drop (MAN-13 leftovers).
- **Codes are numeric literals at the throw site; `MONGO_ERROR_CODES` only names the ones the typed classes use.** `codeNameFor` derives the codeName from the number, so do not pass an explicit codeName unless the server's differs from `error_codes.yml` (MAN-13).
