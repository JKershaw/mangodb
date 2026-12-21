# MangoDB

A file-based MongoDB drop-in replacement. See @README.md for overview.

## Commands

- `npm test` - Run tests against MangoDB
- `npm run test:mongodb` - Run tests against real MongoDB (reads from `.env.mongodb`)
- `npm run typecheck` - TypeScript type checking
- `npm run lint` - ESLint
- `npm run format` - Prettier formatting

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
- Single quotes, trailing commas (Prettier enforced)
- Match MongoDB error messages and codes exactly
- No premature abstractions - keep it simple

## Architecture

- `src/collection.ts` - Main CRUD operations
- `src/query-matcher.ts` - Query filter matching
- `src/update-operators.ts` - Update operations
- `src/aggregation/` - Aggregation pipeline
- `src/geo/` - Geospatial operations
- `src/gridfs.ts` - GridFSBucket (file rows in `<bucket>.files`, bytes in `dataDir/dbName/<bucket>/`)
- `src/bson-types.ts` - The one classifier for BSON values (`isObjectIdLike`, `isLeafValue`, ...), by `_bsontype` tag; nothing else may use `instanceof ObjectId`
- `src/document-utils.ts` - Value serialization (every BSON type as extended JSON), clone, compare
- Data stored as JSON: `dataDir/dbName/collection.json`; names are validated and encoded, see `src/storage-paths.ts`

## MongoDB Compatibility

- Replicate MongoDB behavior exactly, including edge cases
- When unsure, write a test and run against real MongoDB
- Document any intentional deviations (there should be almost none)
