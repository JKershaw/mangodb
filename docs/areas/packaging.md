# Packaging

What the published package and a GitHub install contain.

## Lessons

- **`dist/` is not committed; `prepare` builds it.** A `github:JKershaw/mangodb#<commit>` install runs `prepare` (with devDependencies) before packing, so `prepare` is `husky && npm run build`. Husky exits 0 when there is no `.git` (as in npm's git-dependency clone). Registry installs never run `prepare` (MAN-51).
- **A GitHub install builds the package, and three things hold that up: `prepare` runs `npm run build`, `exports["."].default` equals the `import` target, `files` lists `dist` and `CHANGELOG.md`.** Harbour installs MangoDB from `github:JKershaw/mangodb#<ref>`; the README says so under Installation. `test/unit/package-manifest.test.ts` fails the day one is tidied away. The `files` entry for a file that does not exist is silently dropped by npm, which is how CHANGELOG.md went missing from the package unnoticed (MAN-70, finding-5540cb15, finding-ee6525b6).
- **The `bson` range is `^6.10.4 || ^7`, and both are tested (MAN-70).** Every BSON predicate goes through `src/bson-types.ts` by `_bsontype`, so a value from either major, or from a second copy of the same major, is the same value. Widening or narrowing the range means changing `test-bson7` in `.github/workflows/ci.yml` with it. The driver 7 move (which is bson 7 for the dev driver too) is separate and still ignored in `.github/dependabot.yml`.
- **`CHANGELOG.md` is written by hand, newest first, with `## [Unreleased]` on top; whoever cuts a release renames it.** Review-report commits are not user-visible and are left out.
