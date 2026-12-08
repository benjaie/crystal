---
"graphile-build-pg": patch
---

Reduce exported schema size by sharing the plan factory for custom PostgreSQL
mutations. Each mutation retains its own resource and argument handling.
