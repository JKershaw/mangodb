# Test harness and CI

## Lessons

- **CI's MongoDB image must be pinned to a minor version.** `mongo:8` moved to 8.3, where `dropIndex` of a missing index stops erroring, and that broke main's suite with no code change. CI now uses `mongo:8.2`. Bump it on purpose, with the tests that change (MAN-46, PR #57).
- **Dual-target tests construct only the entry class per mode.** `createGridFSBucket` picks the driver's or MangoDB's class, and everything after construction is shared code. Do the same for any new top-level class.
- **A dual-target fuzz test that compared nothing must not pass.** With no `MONGODB_URI` the 26 dual-target tests are reported as skipped (`dualTargetTestOptions()` on each `it`), and under `CI=true` they fail instead, unless `FUZZ_ALLOW_SKIP=true`. Only the `test-mangodb` job sets that (it has no MongoDB by design). A new dual-target test takes the same options, or `runDualTargetFuzz` throws (MAN-62).
- **`compareResults` strips and sorts nothing.** `_id` is output (a `$group` key) and key order is part of a document, so both are compared. Inserts go through `insertIntoBoth`, which gives both sides the same `_id`s, taken from `bson`'s `ObjectId` (the copy MangoDB uses). The fuzz error check accepts only a numeric `code` (MAN-62).
- **Every fuzz run prints its seed** (`fuzz seed: <n> (replay: FUZZ_SEED=<n>)`); a CI failure is replayed with that seed. The weekly schedule in `ci.yml` runs only `test-mongodb` and `fuzz-tests` so drift in `mongo:8.2.x`, the driver or Node shows up on its own (MAN-62).
- **Actions are pinned by commit SHA with a version comment; `permissions: contents: read` is top-level.** `test/unit/ci-workflow.test.ts` fails on a tag-pinned `uses:`. Dependabot (npm, github-actions) proposes bumps and ignores `mongodb` semver-major until the driver-7/BSON decision (MAN-62).
- **Dual-target error comparison still accepts two code-less errors as equal** (`compareErrors`, MAN-62 left it). The numeric-code rule applies to the single-target checks only. Tighten it with a run against real MongoDB, since driver-side validation errors carry no `code`.
