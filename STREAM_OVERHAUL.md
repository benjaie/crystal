# Incremental execution in Gra*fast*

## Protocol target

Gra*fast* will replace its pre-June 2023 `@stream` and `@defer` protocol with
the [incremental delivery draft][incremental-spec]. This is a breaking change.
Output plans and their result types will be redesigned to emit the modern
protocol. Protocol tests will cover pending notices, incremental results and
completion notices, correlated by ID.

GraphQL.js v17 is the likely compatibility target for incremental delivery.
Compatibility with the existing `16.1.0-*` snapshot is not required.

[incremental-spec]: https://github.com/graphql/graphql-spec/pull/1110/changes

## Materializable collections

A step can yield a `MaterializableCollection` (GMC) directly from `execute()`
or fulfil its execution promise with one. A single GMC represents all the
logical collections for that invocation. For example, a posts step executed for
12 authors yields one GMC. A later invocation of the same step yields its own
GMC.

The producer constructs the GMC with `new MaterializableCollection({...})`.
The constructor sets the `$$materializableCollection` symbol so Gra*fast* can
recognise the result. The instance has two public methods:

- `pages()` opens a fresh reader at the beginning of the collection. Its
  `getNextPage(options)` can fetch posts for all 12 authors in one query.
  Each author's page occupies the same index as that author in the inputs.
- `getMeta(key)` reads one metadata key across the batch. For example,
  `getMeta("hasNextPage")` returns one boolean per author in that same order.

Gra*fast* already knows the batch size from `details.count` in `execute()`.
The GMC does not expose a separate count or per-entry status property.

Before opening a reader or requesting metadata, Gra*fast* calls the optional
`onPrepare` constructor callback synchronously. It reports how many readers
Gra*fast* could open and which metadata keys it could request for this GMC.
This includes consumers in deferred selections that can still execute. A
listed feature might never be requested. The producer can omit work for any
feature outside that set.

The callback has this signature in the constructor options:

```ts
type CollectionMetaKey<TMeta> = keyof TMeta & string;

onPrepare?(options: {
  readonly pageReaders: "none" | "one" | "many";
  readonly metaKeys: ReadonlySet<CollectionMetaKey<TMeta>>;
}): void;
```

`pageReaders` describes possible calls to `pages()` over the GMC's lifetime.
`"none"` guarantees zero calls, `"one"` permits at most one call, and
`"many"` means Gra*fast* could open more than one reader. A producer can use
`"many"` to decide whether caching would be worthwhile. When the executor
needs rows for the initial payload, it communicates how many through
`getNextPage({ sizeHint })`.

For example, if pages are ruled out and only `startCursor` is possible, the
producer can plan to fetch just the first row per parent if that key is
requested. If pages are possible and the metadata key set is empty, the
producer can omit cursor bookkeeping and lookahead used solely for page info.

The producer can capture the request's `AbortSignal` from
`ExecutionDetails.abortSignal` and pass it to the underlying data source.
Gra*fast* owns the GMC and invokes its optional `onDestroy?(): void` callback
exactly once. When the request is destroyed, Gra*fast* stops issuing reads and
calls `onDestroy` immediately, even if a page or metadata read is pending.
The GMC initiates cancellation and handles any asynchronous cleanup it starts
itself. Gra*fast* continues to observe every `getNextPage()` and `getMeta()`
promise it requested, discarding late results and handling rejections.

If `execute()` fulfils with a GMC after the request has ended, Gra*fast*
calls `onDestroy` immediately and skips `onPrepare` and all reads. This lets
the producer release resources it acquired during `execute()`.

```ts
// Inside the posts step's execute(details)
const authorIds = details.indexMap((i) => details.values[0].at(i));
const pages = new PostPages(authorIds, details.abortSignal);

return new MaterializableCollection<Post, PostMeta>({
  onPrepare: (options) => pages.configure(options),
  pages: () => pages.createReader(),
  getMeta: (key) => pages.readMeta(key),
  onDestroy: () => pages.cancel(),
});
```

## Ownership of page reads

Each owner calls `pages()` and advances its own reader. Each reader tracks its
position independently. The producer can fetch again for a new reader, replay
cached rows, or replay a prefix and resume fetching from the end of the
prefix. Metadata, `onPrepare` and `onDestroy` belong to the GMC. Readers
that refetch can observe changes to the source between traversals.

A reader can implement `close?(): void`. Its owner calls `close()` when it
finishes with that reader, including when it stops early. This lets the
producer release buffers for that traversal while other readers and metadata
consumers continue to use the GMC. The GMC retains its own `onDestroy` hook.

Gra*fast* combines stream demand for list selections that use the same list
step in the same delivery group. They share the list-item bucket for each
batch. If their active `initialCount` values are 1 and 2, both use 2. An
unstreamed selection, including one with `@stream(if: false)`, asks for the
whole list up front, so all selections in that group deliver the whole list.
Each selection retains its own output plan and response path.

For example, PostGraphile delivers both lists up front for
`nodes { id } edges @stream { cursor }`. This is equivalent to an infinite
initial count for `edges`. In a Gra*fast* schema where the two fields use
distinct list steps, each follows its own stream directive independently.
When a deferred selection and an upfront stream use the same list step, their
distinct list-item layers can open separate readers on the same GMC.

Composing nested `each()` item mappings is a stretch goal for the spike.
For example, when `nodes` is planned as
`each($connection.edges(), ($edge) => get($edge, "node"))`, the planner could
use one list-item layer and one reader for compatible `edges` and `nodes`
selections in the same delivery group.

If an ordinary step still depends directly on the GMC-producing step in the
finished plan, Gra*fast* materializes the collection before the dependent
step executes. For each present list the dependent receives `{ meta, items }`.
`result.items` contains the underlying row values in order. Producer metadata
lives under `result.meta`, so `"items"` is a valid metadata key and its value
is available as `result.meta.items`. List-item projections operate on the
rows in `result.items`. A caller that needs an array of projected values can
use `applyTransforms()` on the list as usual.

### Metadata steps

A plan-time metadata accessor creates an internal `__MetaStep` for a producer
and a key. A plan diagram can display it as `__Meta<"hasNextPage">`. The step
has an ordinary dependency on the producer. Its class identifies that use as
a metadata read, and its key identifies the value to obtain via `getMeta`.

Selections of the same key on the same producer deduplicate to one metadata
step. For example, two aliases of `endCursor` share one `__Meta<"endCursor">`
step, which calls `getMeta("endCursor")` once for that GMC. Both output plans
use the step's result, including a failure, at their respective response paths.

`getMeta(key)` can return `flagError(error)` at a parent's index to fail
that metadata read for that parent. For example, an `endCursor` result of
`[aliceCursor, flagError(bobError), null]` gives Alice her cursor, reports
Bob's error, and yields a null cursor for the third parent. If `getMeta(key)`
throws or its promise rejects, the read of that key fails for the whole batch.

When only metadata selections are active, Gra*fast* calls `onPrepare` with
`pageReaders: "none"` before the first metadata read. For example, it can
compute an end cursor while discarding intermediate rows. When rows and
metadata are both requested, metadata steps still read from the shared GMC.

For PostgreSQL connections, plan `startCursor` and `endCursor` as metadata
reads on the paginated producer. This replaces their current `first()` and
`last()` dependencies on the rows. A `PgSelectStep` that directly yields a
GMC could also serve list consumers without a separate `PgSelectRowsStep`.

### Metadata scheduling hints

The producing step can supply a plan-time hint for each metadata key:

```ts
type CollectionMetadataHint =
  | "immediate"
  | "firstItem"
  | "initialCount"
  | "complete";

// Optional method on the producing step
metaHint?(key: CollectionMetaKey<TMeta>): CollectionMetadataHint | undefined;
```

The hint describes when the read should become cheap. For `"firstItem"`, each
relevant list must have yielded an item or closed. An empty array on a
zero-size page leaves the list open, so another read is needed to learn its
first item. An empty array on a positive-size page closes the list and
satisfies the hint. The returned `size` determines which rule applies, even
when the executor passed `sizeHint: 0`.

`"initialCount"` refers to fetching the initial prefix and `"complete"` to
finishing the collection. Gra*fast* assumes `"complete"` when the method is
absent or returns `undefined` for a key. It can request metadata earlier when
delivery requires it. A metadata-only selection can therefore finish without
a page consumer.

## Page shape and exhaustion

Each `getNextPage(options)` result has the shape `{ size, items }`. The page
size (`size`) is the maximum number of items per parent in this read. The
producer chooses an integer size for each read. Gra*fast* accepts a returned
`size: 0` only in response to `sizeHint: 0`. It rejects a zero-size page for
any other hint, even when every list is empty.
The execution batch size
(`details.count`) is the number of parents, so `items.length === details.count`.
Each entry is a readonly array of items, `null`, or a flagged error. On the
first read, `null` at an index yields a null list and closes that index. An
array means the list exists. Gra*fast* marks an open list exhausted when its
length is less than `size`. Thus an empty array closes an open list on a
positive-size page and leaves it open on a zero-size page.

Once an array has established that a list exists, a later `null` closes the
list and preserves all items received so far. For example, if a presence check
returned `[]` at `size: 0` and the next read returns `null`, the final list is
`[]`. Only a `null` on the first read can yield a null list.

```ts
{
  size: 3,
  items: [
    [alicePost4, alicePost5],
    [bobPost4, bobPost5, bobPost6],
    EMPTY_ARRAY,
  ],
}
```

Alice's two posts are delivered and her collection is complete because
`2 < 3`. Bob's three posts are delivered and his collection stays open. If his
last post was `bobPost6`, an empty entry on the next positive-size read
establishes that he is done.

Gra*fast* remembers completion by reader and input index. The third parent
in the example finished on an earlier read. A producer can use `null` or a
shared frozen empty array for such entries. Gra*fast* ignores later values at a
completed index, including any extra rows, and preserves the original result.
Once all parents are complete for a reader, Gra*fast* stops advancing it.

## Collection and item errors

A producer can return `flagError(error)` at a parent's index in `items` to
report that the collection failed. That index is terminal. Other parents in
the same page can still supply items. A flagged error *inside* a parent's
array belongs to the individual item and occupies its list index. The GMC
reports failures against its execution inputs. Output plans and the
incremental execution machinery associate failures with GraphQL response
paths and pending IDs for each affected selection.

If `getNextPage()` throws or its promise rejects, every list that was open
when the read began fails with that error. Lists that had already closed
keep their results. Gra*fast* makes no further page reads on that reader.

Producers must still handle `getMeta(key)` after a page read fails. For
example, a deferred `startCursor` can use the first row from a successful
page even if a later page failed. If the failure leaves `endCursor` unknown
for some parents, return `flagError(error)` at those indices. If the entire
metadata read fails, throw or reject. Any pending metadata read must also
settle without waiting for Gra*fast* to request another page.

An ordinary consumer materializes the whole list before passing it to a
dependent step. If the collection fails halfway through, that consumer gets
the collection error. A streamed consumer can already have delivered items
when it learns of the failure. For a collection-level error, the error path
identifies the list. If delivery for that list is already pending, its
completion notice in `completed` carries the pending ID and `errors`. The
failed list result contributes no `items`. An item error that stays within a
nullable item can instead accompany the delivered `items` and retains its
indexed error path. See the response rules in the [draft][incremental-spec].

## Demand and the initial payload

The `sizeHint` option indicates how many additional rows Gra*fast* would like
per parent. All parents share one hint. With `sizeHint: null`, the producer
chooses any positive integer page size.
The producer can choose a smaller or larger `size`. Gra*fast* uses the
returned `size` to determine exhaustion.

When consuming the full collection, Gra*fast* can leave the size to the
producer. Producers should also accept numeric hints as large as
`Number.MAX_SAFE_INTEGER` or `Infinity` and can cap either at their usual
page size.

For `@stream(initialCount: 105)`, the first call can be
`getNextPage({ sizeHint: 105 })`.
If the producer chooses `size: 100` and returns 100 rows for a parent,
that collection stays open. Gra*fast* still needs five rows for its initial
payload, so the next call can use `{ sizeHint: 5 }`. If that read returns
another full 100, Gra*fast* uses five and buffers the other 95 for later
delivery. A parent with only 80 rows in the
first read is already complete and contributes all 80 to the initial payload.

With `@stream(initialCount: 0)`, Gra*fast* can call
`getNextPage({ sizeHint: 0 })` to establish which lists exist. A producer
that already knows this can answer synchronously without fetching any rows:

```ts
{ size: 0, items: [EMPTY_ARRAY, null, EMPTY_ARRAY] }
```

The initial payload contains two empty lists and one null list. The two
present lists stay open because their length equals the returned size (zero).
The null list is complete.

Upfront metadata can also influence the hint. For example, when the initial
payload needs a start cursor, Gra*fast* can hint at least one row even with
`initialCount: 0`. A present list still appears empty in the initial payload,
and the reader retains any fetched items for later delivery.
