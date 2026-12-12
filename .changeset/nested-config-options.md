---
"graphile": patch
---

`graphile config options` now includes descriptions and `@defaultValue` defaults
for documented properties up to two levels below each configuration option,
using their full property paths. Properties marked `@internal` are omitted from
the reference, including inline type signatures.

Use `--skip-module=<package>` to omit nested entries from a dependency and its
`@types` package. Repeat the flag to exclude more packages.
