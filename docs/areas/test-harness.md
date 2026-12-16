# Test harness and CI

## Lessons

- **CI's MongoDB image must be pinned to a minor version.** `mongo:8` moved to 8.3, where `dropIndex` of a missing index stops erroring, and that broke main's suite with no code change. CI now uses `mongo:8.2`. Bump it on purpose, with the tests that change (MAN-46, PR #57).
- **Dual-target tests construct only the entry class per mode.** `createGridFSBucket` picks the driver's or MangoDB's class, and everything after construction is shared code. Do the same for any new top-level class.
