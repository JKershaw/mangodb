# Packaging

What the published package and a GitHub install contain.

## Lessons

- **`dist/` is not committed; `prepare` builds it.** A `github:JKershaw/mangodb#<commit>` install runs `prepare` (with devDependencies) before packing, so `prepare` is `husky && npm run build`. Husky exits 0 when there is no `.git` (as in npm's git-dependency clone). Registry installs never run `prepare` (MAN-51).
