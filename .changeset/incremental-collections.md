---
"grafast": minor
"@dataplan/pg": minor
"graphile-build-pg": patch
"grafserv": patch
"ruru-components": patch
"postgraphile": minor
---

Update experimental `@stream` and `@defer` delivery to use pending IDs,
incremental patches and completion notices. Update clients that expect the old
path-based payloads before enabling incremental delivery.

Gra*fast* can now execute streamed items in batches. PostgreSQL fetches pages
without holding a cursor open between payloads. Where an order cannot safely
resume, PostGraphile fetches the requested list in full. If a declared unique
key cannot identify every result, cursors now use positions in the ordered list.
Restart pagination if a cursor from an earlier release is rejected.

The value yielded by `connection()` is opaque. Select data through `.items()`,
`.nodes()`, `.edges()` or `.pageInfo()` instead of reading properties directly.

For custom incremental producers, replace `executeStream()` or `cloneStreams`
with a `MaterializableCollectionStep` that supplies `getFirstPage()` and a
continuation. Ordinary list steps can return arrays. Use `iterable()` to adapt
an iterable explicitly. The collection API and adapter are experimental.
Subscription event sources still use async iterables.
