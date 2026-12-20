# Storage

How MangoDB keeps data on disk: collection JSON files, value serialization, GridFS bytes.

## Lessons

- **A new value type needs every value path, not just the serializer.** Binary support (MAN-46, PR #57) touched serialize/deserialize, `cloneValue`, `isPlainObject`, `valuesEqual`, `compareValues`/`_getBSONTypeOrder` (all `src/document-utils.ts`) `getBSONTypeCode` (`src/query-matcher.ts`), the sort type order `getTypeOrder`/`compareScalarValues` (`src/utils.ts`), index keys and hashes (`src/index-manager.ts`, keyed through `transformValue`), and the documents `findOneAndUpdate`/`findOneAndReplace` return (cloned). Miss `cloneValue` or `isPlainObject` and the value is silently walked key by key into a plain object.
- **Detect bson types by `_bsontype`, not only `instanceof`.** Apps may pass values from the `mongodb` driver's bundled bson copy. `isBinaryValue` does this; ObjectId detection is still spelled several ways across the code (MAN-46).
- **Never put file bytes in a collection.** Each collection is one JSON file rewritten whole on every write. GridFS keeps rows in `<bucket>.files` and bytes as plain files in `<db>/<bucket>/` (MAN-46).
- **The collection enforces `_id` uniqueness** (as of MAN-13, PR #58: `checkUniqueConstraints` in `src/index-manager.ts` treats `_id_` as unique), so `insertOne`/`insertMany` of a duplicate `_id` raise 11000 themselves. The GridFS `_commit` `findOne` + `DuplicateKeyError` check in `src/gridfs.ts` is now redundant and can go (project finding-9964603e tracks it).
- **Pin driver behaviour against a real server before copying it.** The GridFS range rules and error messages came from running the driver against mongod, not from reading docs. Several are quirks: `start` without `end` fails, and `end: 0` means "to the end" (MAN-46).
- **Use `MangoCollection.indexFilePath`; don't derive the index file path from `filePath`.** `filePath.replace('.json', '.indexes.json')` replaces the first `.json` anywhere in the path, so a data folder such as `x.json/` breaks it. `drop`, `stats`, `rename` and the index stamp all read the one field (MAN-51 leftovers).
