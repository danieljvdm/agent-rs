---
default: patch
---

# Make turns and SQLite commits cheaper

Measure each history entry once per run instead of on every turn, skip timer and cancellation registration for work that is ready at once, and stop rewriting SQLite indexes a commit does not change. Four tool rounds over a 1,024-entry conversation spend about 38% less engine time.
