# Docs

The README, `CLAUDE.md` and `docs/*.md`: what a user is told MangoDB does.

## Lessons

- **`docs/COMPATIBILITY.md` is the one support table and the one deviations register; every other doc links to it.** Nine files had each copied the same facts (supported operators, TTL, `$lookup`, error texts) and each drifted alone. A new difference gets one row under *Deviations* and, in other docs, a link, never a second spelling of the rule. No coverage counts anywhere: a count is a copy of a table (MAN-67).
- **`API surface` is generated, not written.** `test/unit/compatibility-surface.test.ts` computes the missing and MangoDB-only methods from the installed `mongodb` types and `src/`, and fails both ways. A driver upgrade that adds a method fails it until the method is listed, on purpose. Add a method to a MangoDB class: it must not be a driver method, or it goes in *MangoDB-only* (MAN-67).
- **Probe before you write a behaviour claim, on both targets.** The plan said `$geoNear` 40603 needs a geo index; mongod 8.2.4 and MangoDB both give it without one. Use a scratch script that prints MangoDB and mongod side by side (`mongod --dbpath <tmp> --port <p>`, `MONGODB_URI`); an unprobed claim is how the old docs drifted (MAN-67).
- **Compile a changed snippet under `tsc --strict` and run it on both targets.** `cond ? new MongoClient(u) : new MangoClient(d)` fails with TS2349 on `.db().collection()`; the one documented pattern casts to `MongoClient` (`docs/MIGRATION.md`, pinned by `test/types/switching.test-d.ts`). The cast also hides methods MangoDB lacks until run time (MAN-67).
- **A local checkout may lack the `bson7` devDependency, and the husky pre-commit then fails on `tsc`.** `npm install --no-save "bson7@npm:bson@^7.4.0"`; do not bypass the hook (MAN-67).
