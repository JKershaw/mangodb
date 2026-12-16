# Area notes

Short notes for whoever next works in an area of the codebase: what bit the last builder, so the next one does not have to rediscover it.

- `areas.json` maps paths to an area slug. Entries are checked in order and **the first match wins**, so put specific paths before broad ones.
- `<slug>.md` holds that area's notes. Under `## Lessons`, each lesson is a short bullet: what to know, why, and its source (ticket or PR).
- Add a lesson when you learn something about the area that the code does not make obvious. Remove one when it stops being true.
