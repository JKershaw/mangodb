# MangoDB

A file-based MongoDB drop-in replacement. See @README.md for overview.

## Commands

Every script in `package.json`, once:

- `npm test` - All tests against MangoDB. With `MONGODB_URI` set they run against that server instead (see Environment)
- `npm run test:mongodb` - Tests against real MongoDB: exports `.env.mongodb`, runs `test/cleanup-atlas.js`, then the suite with concurrency 8
- `npm run test:fuzz` - The fuzz tests only (`test/fuzz/**/*.fuzz.test.ts`), exporting `.env.mongodb` if present
- `npm run test:watch` - `npm test` in watch mode
- `npm run test:coverage` - `npm test` with a coverage report
- `npm run test:coverage:ci` - Coverage with the CI thresholds (85% lines, 80% branches, 85% functions); the `test-mangodb` job runs this
- `npm run test:types` - `tsd` type tests in `test/types/` (needs `npm run build` first; CI's `type-tests` job)
- `npm run typecheck` - `tsc` over `src/` and `test/` (the husky pre-commit hook runs it through `npm run precommit`)
- `npm run lint` - ESLint on `src/` and `test/`
- `npm run lint:fix` - ESLint with `--fix`
- `npm run format` - Prettier `--write` on `src/` and `test/`
- `npm run format:check` - Prettier `--check` (nothing in CI runs it)
- `npm run build` - `tsc -p tsconfig.build.json` into `dist/`
- `npm run clean` - Remove `dist/`
- `npm run prepare` - `husky && npm run build`; runs on `npm install` and on a git install
- `npm run prepublishOnly` - `clean`, `build`, `test` before a publish
- `npm run precommit` - `npm run typecheck`; what the husky hook calls

Test environment variables:

- `MONGODB_URI` - Run the dual-target tests against this server as well as MangoDB (CI uses `mongo:8.3`; MangoDB tracks 8.3)
- `FUZZ_RUNS` - Runs per fuzz property; default 100, CI uses 25. A real-MongoDB `npm test` takes over 5 minutes without it, so use `FUZZ_RUNS=25`
- `FUZZ_SEED` - Replay a fuzz failure; every run prints its seed
- `MANGODB_PARSE_TRIPWIRE` - `1` makes `matchesFilter` and `evaluateExpression` refuse a filter or expression no command walk visited (`src/parse-tripwire.ts`); every test script sets it, and it is off in production
- `INDEX_SCAN_SEED` - Seed of the generated index-vs-scan test (`test/integration/indexes/index-vs-scan.test.ts`)
- `CI=true` - The dual-target fuzz tests fail, instead of skipping, when there is no `MONGODB_URI`
- `FUZZ_ALLOW_SKIP=true` - Lets them skip under `CI=true`. Only the jobs that have no MongoDB set it (`test-mangodb`, `test-bson7`, and the release workflow); locally use `CI=true FUZZ_ALLOW_SKIP=true npm test` to run what CI's MangoDB job runs
- `EXPECT_BSON_MAJOR` - `6` or `7`: `test/unit/own-bson.test.ts` fails when MangoDB's own `bson` is another major. CI sets it (`test-mangodb` 6, `test-bson7` 7, which runs `npm install --no-save bson@^7.4.0` first); unset locally

## Environment

- `.env.mongodb` - Contains `MONGODB_URI` for running tests against real MongoDB (not committed)

## Development Workflow

- Create feature branches from `main` - never commit directly to main
- Run `npm test` before committing
- Run `npm run typecheck` and `npm run lint` to verify code quality
- Push branch and create PR for review
- Ensure CI passes before merging
- Mark Linear tasks as "Done" only after PR is merged to main

## Testing Requirements

- **Dual-target testing**: All tests must pass against both MangoDB and real MongoDB
- Write failing tests first (TDD)
- Test edge cases discovered in MongoDB behavior
- Use the test harness in `test/test-harness.ts` for client abstraction

## Code Style

- TypeScript strict mode
- Single quotes, trailing commas: Prettier is configured (`.prettierrc`) and `npm run format:check` exists, but CI does not run it, so run `npm run format` yourself
- Match MongoDB error messages and codes exactly
- No premature abstractions - keep it simple

## Architecture

- Start at `src/index.ts`: it is the list of what the package exports. `docs/areas/` holds per-area lessons from earlier work (read `docs/areas/README.md`; `docs/areas/areas.json` maps paths to an area, first match wins). Read the notes of the area you are in
- `src/collection.ts`, `src/db.ts`, `src/client.ts`, `src/cursor.ts` - The driver-shaped API; `collection.ts` holds the CRUD operations
- `src/query-matcher.ts`, `src/update-operators.ts`, `src/update-pipeline.ts` - Filter matching and updates; `src/aggregation/` is the pipeline, `src/geo/` the geospatial operators
- `src/options.ts` - `HONOURED_OPTIONS`: the one list of the options each method acts on; `docs/COMPATIBILITY.md` mirrors it and a test checks both
- `src/collection-file.ts` - The collection file format (NDJSON; reads a legacy JSON array too), its one reader and its writers (rewrite, in-place append); read its header and the storage notes before touching how a data file is written
- `src/key-state.ts` - Resident unique-key state that lets inserts check `_id` and unique keys without reading the collection; read its header and the storage notes before touching a write path
- `src/size-warning.ts` - The once-per-collection-file process warning at 10,000 documents, its `warnOnCollectionSize` client option and the threshold; `MangoCollection` only reports counts to it (`noteSize`)
- `src/gridfs.ts` - GridFSBucket (file rows in `<bucket>.files`, bytes in `dataDir/dbName/<bucket>/`)
- `src/bson-types.ts` - The one classifier for BSON values (`isObjectIdLike`, `isLeafValue`, ...), by `_bsontype` tag; nothing else may use `instanceof ObjectId`
- `src/document-utils.ts` - Value serialization (every BSON type as extended JSON), clone, compare
- `src/errors.ts`, `src/bson-format.ts` - Error classes and how values are printed in messages
- Data stored as NDJSON (a legacy JSON array is still read): `dataDir/dbName/collection.json`; names are validated and encoded, see `src/storage-paths.ts`

## MongoDB Compatibility

- Replicate MongoDB behavior exactly, including edge cases
- When unsure, write a test and run against real MongoDB
- Document any intentional deviation in `docs/COMPATIBILITY.md`, and nowhere else: it is the one support table and the one deviations register. Other docs link to it, and carry no coverage counts
- `test/unit/compatibility-options.test.ts` and `test/unit/compatibility-surface.test.ts` fail when that page disagrees with `src/options.ts` or with the public methods of the classes; update the page in the same change
