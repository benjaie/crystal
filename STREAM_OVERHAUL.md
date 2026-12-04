# Incremental execution in Gra*fast*

This design specifies batch-wide collection reads for incremental execution. A
page carries `{ done, results }`. Each parent can contribute a different number
of rows to the same read.

## Protocol target

This spike implements `@stream` and `@defer` according to the [incremental
delivery draft (#1110)][incremental-spec]. GraphQL.js v17 is the reference for
wire compatibility. Test the payloads a client receives, including pending
notices, incremental results, errors and completion notices correlated by ID.
Allow the batch sizes and delivery orderings permitted by the draft. See the
[GraphQL.js v17 incremental execution examples][v17].

The new output plans and result types replace the pre-June 2023 protocol. The
spike permits breaking changes to execution APIs and drops compatibility with
the GraphQL.js v16 incremental implementation used by the existing `16.1.0-*`
snapshot. Compatibility work for existing callers can follow once the new
execution model has been exercised.

[incremental-spec]: https://github.com/graphql/graphql-spec/pull/1110/changes
[v17]:
  https://www.graphql-js.org/api-v17/execution/#experimentalexecuteincrementally

## Execution priorities

Gra*fast* executes incremental selections breadth-first in batches across
parents. A materializable collection lets the source supply a whole page of rows
for those parents in one operation. Keep synchronous reads and projections
synchronous. When a fetch needs I/O, one promise can cover the batch. A producer
supplies the required initial prefix for each parent, then chooses a convenient
page size on subsequent reads. The executor retains surplus rows. This avoids
allocating a promise or advancing an async iterator for each item. Legacy
iterables and async iterables returned for list execution are materialized up
front. A stream directive can still govern delivery of that list.

Gra*fast* owns scheduling, batching, reader lifetime and output. It is
data-source independent. PostgreSQL query construction, pagination and client
management belong in `@dataplan/pg`.

### Collection consumption modes

Gra*fast* chooses a consumption mode for the row uses of one GMC invocation. All
three modes share the same source-reader contract.

- **`materializeOnly`** drains the collection before the rows step completes.
  Dependent steps and list-item layers receive a complete array per present
  list.
- **`streamOnly`** fetches the initial prefix, if any. Client demand drives
  subsequent reads. Gra*fast* passes rows to the participating list-item buckets
  in batches. A deferred stream can lag by any number of rows. Its entire
  fetched prefix is available when it starts. Gra*fast* projects that prefix in
  batches and can release rows as the last consumer passes them.
- **`streamAndMaterialize`** fetches the initial prefix, if any. Once the
  current execution phase completes, Gra*fast* eagerly drains the same reader
  into an array per present list, even while the client is paused. Streamed
  consumers read from the growing arrays at their own delivery pace. The
  completed arrays supply the rows values in the deferred buckets, which can
  execute once their other dependencies are ready.

### PostgreSQL connection lifetime

`@dataplan/pg` replaces PostgreSQL server cursors for incremental delivery with
source-controlled page queries. A reader keeps its pagination state between
calls. Each page fetch finishes its database work and releases its client and
any transaction it acquired before waiting for another page, downstream
projection or client demand.

When `@dataplan/pg` cannot safely resume a query, for example because its
ordering is non-unique, the GMC materializes the requested lists internally. It
applies the query's pagination bounds. A reader can return all its rows in a
single page with `done: true`. Gra*fast* can execute those buffered rows in
several item buckets.

A slow or stalled consumer holding a database client between payloads can
exhaust the pool and deny service to other requests. To verify release, use a
one-client pool, pause delivery between pages, and run an unrelated query
through the pool. The query must be able to finish while delivery is paused.

## Spike acceptance criteria

- Migrate `PgSelectStep` to the plan-time GMC opt-in and exercise it through
  ordinary and incremental PostGraphile queries. Remove the superseded execution
  paths for per-item streams, stream distributors and PostgreSQL server cursors.
  GraphQL `@stream` is delivered through the new executor.
- Remove `maxMaterializedStreamRows` and its request-wide row accounting. Adding
  `@stream` to a list must preserve the number of rows it can return. Keep the
  100,001-row export in CI and compare its composed result with ordinary
  execution using the default configuration.
- Preserve the final composed GraphQL data and errors. All existing JSON5 files,
  including `*.errors.json5`, are fixed expectations. Some incremental fixtures
  store a sequence of legacy payloads. Compose that sequence in the test harness
  and compare it to the composed #1110 result. Assertions about individual
  payloads can change to check the new protocol.
- Allow local regeneration of SQL, plan diagrams, schema and module snapshots
  with the command below. A difference in result data or errors must fail the
  test. Check the final change set for added, modified or deleted JSON5 files,
  including snapshots created by a local test run.

```sh
UPDATE_SNAPSHOTS=sql,mermaid,graphql,mjs yarn test
```

For acceptance, run `yarn test` again with snapshot updates disabled, along with
`yarn typecheck:tests` and `yarn lint`. All checks run by pull request CI must
pass, including the build, PostgreSQL test matrix, PostGraphile export suites,
ESLint, Prettier, dependency and documentation checks. See the
[test workflow](.github/workflows/test.yml) and
[lint workflow](.github/workflows/lint.yml).

## Materializable collections

A step opts in to producing a `MaterializableCollection` (GMC) at plan time.
Every successful invocation of that step's `execute()` yields one GMC, directly
or through a promise. The same contract applies to streamed and unstreamed
executions. Ordinary steps keep their existing result contract. A single GMC
represents all the logical collections for that invocation. For example, a posts
step executed for 12 authors yields one GMC. A later invocation of the same step
yields its own GMC.

The producer constructs the GMC with `new MaterializableCollection({...})`. The
constructor sets the `$$materializableCollection` symbol so Gra*fast* can
recognise the result. Ordinary steps cannot depend directly on a GMC step.
Gra*fast* provides four internal step types for accessing its results:

- `__MetaStep` represents **one value per invocation**. The executor populates
  it from `gmc.meta` as soon as the producer yields the GMC. For example, all
  twelve authors can share the tuple indexes and codecs needed to decode an edge
  cursor. The value is available synchronously, even when the producer performed
  async work before yielding the GMC.
- `__DataStep` represents **one named value per collection**. At plan time,
  `$posts.getData("lastItem")` gives the caller a step. At execution time, the
  executor calls `gmc.getData("lastItem")` and populates that step with one
  result per author, aligned with the inputs. The producer can return those
  results directly or through a promise. An item such as `lastItem` and a
  pagination flag such as `hasNextPage` are both collection data.
- `__ItemStep` represents **one item at a position in a collection**. The
  executor populates it in the list-item bucket from the current batch of rows.
- `__RowsStep` represents **the rows for each parent**. At plan time,
  `$collection.items()` returns this step. The executor supplies the initial
  prefix for streamed list output and populates item buckets. Ordinary
  dependents receive complete lists in source order, including `[]` for an empty
  list and `null` for a null list.

Gra*fast* already knows the batch size from `details.count` in `execute()`. The
GMC does not expose a separate count or per-entry status property.

Before opening a reader or requesting keyed data, Gra*fast* calls the optional
`onPrepare` constructor callback synchronously. It reports whether Gra*fast*
could request pages and which data keys it could request for this GMC. This
includes consumers in deferred selections that can still execute. A listed
feature might never be requested. The producer can omit work for any feature
outside that set.

The callback has this signature in the constructor options:

```ts
type CollectionDataKey<TData> = keyof TData & string;

onPrepare?(options: {
  readonly pageReaders: "none" | "one";
  readonly dataKeys: ReadonlySet<CollectionDataKey<TData>>;
  readonly expectedPrefixLength: number | null;
}): void;
```

`pageReaders` describes possible calls to the producer's `pages()` over the
GMC's lifetime. `"none"` guarantees zero calls. `"one"` permits at most one,
including when several output positions consume rows. `expectedPrefixLength`
anticipates the per-list prefix needed in the current delivery group. A null
value means there is no specific prefix to prepare. The first `getNextPage` call
gives the actual requirement for that traversal in `requiredPrefixLength`.

For example, if pages are ruled out and only `startCursor` is possible, the
producer can plan to fetch just the first row per parent if that key is
requested. If pages are possible and the data key set is empty, the producer can
omit cursor bookkeeping and lookahead used solely for page info.

The producer can capture the request's `AbortSignal` from
`ExecutionDetails.abortSignal` and pass it to the underlying data source.
Gra*fast* owns the GMC and invokes its optional `onDestroy?(): void` callback
exactly once. When the request is destroyed, Gra*fast* stops issuing reads and
calls `onDestroy` immediately, even if a page or keyed data read is pending. The
GMC initiates cancellation and handles any asynchronous cleanup it starts
itself. Gra*fast* continues to observe every `getNextPage()` and `getData()`
promise it requested, discarding late results and handling rejections.

If `execute()` fulfils with a GMC after the request has ended, Gra*fast* calls
`onDestroy` immediately and skips `onPrepare` and all reads. This lets the
producer release resources it acquired during `execute()`.

```ts
// Inside the posts step's execute(details)
const authorIds = details.indexMap((i) => details.values[0].at(i));
const pages = new PostPages(authorIds, details.abortSignal);

return new MaterializableCollection({
  meta: pages.cursorDetails,
  onPrepare: (options) => pages.configure(options),
  pages: () => pages.createReader(),
  getData: (key) => pages.readData(key),
  onDestroy: () => pages.cancel(),
});
```

## Ownership of page reads

**Target invariant:** Gra*fast* calls `pages()` at most once per GMC instance
returned by a producer invocation. Row consumers are positions in a single
sequence per parent. The executor lazily opens the batch-wide source reader,
serializes its `getNextPage()` calls and shares each in-flight read. Opening
failure, exhaustion and closure are terminal. Metadata-only and skipped row
selections can finish with zero opens. Each new producer invocation, including
one in a new subscription event, owns its own GMC.

The operation plan identifies the target steps and layer plans. For each GMC
invocation the executor alone calls `pages()`, advances the reader and routes
rows to the corresponding bucket positions. Output plans project values from
those buckets. A target can become ready to receive more rows without ever
holding a reference to the source reader.

This is a design change. The current executor can still open a second source
reader for a streamed selection in a different delivery group.

- **Late or repeated consumers.** Track positions per consumer and original
  parent index. Reserve row zero while a reachable consumer could still start
  there, including one that can run in a later bucket. Filtered, duplicated or
  combined bucket entries still refer to their original producer invocation and
  index. Release a cached prefix once every consumer has passed it or been
  skipped and no future execution can need it. When a bucket is skipped or
  becomes unreachable for a parent, remove that target's claim immediately.
  Release rows retained solely for it and exclude it from subsequent pages.
  Other parents and other reachable uses of the same layer plan keep their own
  claims.
- **Different initial counts.** Only the first physical read can specify
  `requiredPrefixLength`. Serve a later stream from the cached prefix. If its
  initial count is larger, advance the same reader until each relevant parent
  has enough rows or has closed. A skewed source can reach that point on its
  last page. The earlier group's initial payload still uses its own demand.
- **Scheduling.** Two streams alone use `streamOnly`, including when one is
  deferred. If a late stream needs more rows, the executor uses the in-flight
  read or starts the next one, even if the earlier stream is waiting for child
  work. A full-list consumer uses the materialization rules below. Preserve each
  consumer's projection, response path and delivery group.
- **Errors and closure.** Cache list presence, terminal status and the row
  position of a source error for each parent. A late consumer sees the same
  ordered rows and terminal outcome. An error projecting an edge belongs to that
  projection. Ending one consumer releases its claim. Close the physical reader
  once on exhaustion, abandonment by all possible row consumers, or request
  termination. Observe an outstanding read on cancellation and dispose of a GMC
  arriving after termination without opening it.

For a trusted large export such as `nodes @stream` with deferred `pageInfo`,
there is only one row consumer. The keyed data selections need boundary rows or
flags and have no replay position at row zero. With bounded source pages, a
pageable order and bounded projection work, consumed rows can be released
throughout the export. Trust allows the application to admit this carefully
chosen operation beyond ordinary pagination limits. With a second stream that
lags by the entire export, the cache can contain the entire export. For a stable
source the composed data should agree with ordinary execution in both cases.

Gra*fast* combines stream demand for list selections that use the same list step
in the same delivery group. They share the list-item bucket for each batch. If
their active `initialCount` values are 1 and 2, both use 2. An unstreamed
selection, including one with `@stream(if: false)`, asks for the whole list up
front, so all selections in that group deliver the whole list. Each selection
retains its own output plan, response path and pending ID when streamed. Aliases
such as `ids: posts { id }` and `counts: posts { commentCount }` can share the
traversal when both stream. Both project the same item positions for a given
parent. For a subsequent batch, run each output plan when every step it depends
on has completed in the relevant bucket, including steps it reads in child
buckets. Publish the resulting patch. IDs can then reach the client while the
step producing counts is still executing. For the spike, finish evaluating the
current batch's rows before evaluating the next batch on this traversal. This
bounds retention even if the client pulls again immediately. Publish ready
outputs independently of separately announced nested defers. Allow up to two
parent batches with outstanding descendant work. Once both are occupied, the
stream waits for one to finish before requesting its next batch. Client
backpressure also applies before each stream batch. A sibling full-list read can
continue fetching into the cache during either wait. An ordinary nested list
still executes in the bucket sized for all its rows.

Prioritise latency of the initial payload. A subsequent stream batch can publish
IDs and announce their nested defers while a sibling counts projection is still
running. Starting those defers after both projections finish is acceptable.
Starting them as soon as their own inputs are ready is a stretch goal for the
step-completion work, provided it keeps batching and lifetime tracking simple.

Use the executor's step-completion point, when it has written the step's results
and flags for that bucket. Track which of those completions an output plan
requires, just as execution respects dependencies between steps. See
[result storage and phase execution](grafast/grafast/src/engine/executeBucket.ts).

For example, PostGraphile delivers both lists up front for
`nodes { id } edges @stream { cursor }`. This is equivalent to an infinite
initial count for `edges` at the GraphQL level. The rows step uses ordinary
full-list consumption in this case. In a Gra*fast* schema where the two fields
use distinct list steps, each follows its own stream directive independently.

Composing nested `each()` item mappings is a stretch goal for the spike. For
example, when `nodes` is planned as
`each($connection.edges(), ($edge) => get($edge, "node"))`, the planner could
use one list-item layer and one reader for compatible `edges` and `nodes`
selections in the same delivery group.

### Rows steps and delivery groups

A plan resolver can explicitly request the rows in the parent layer:

```ts
const $rows = $posts.items();
return lambda($rows, summarizePosts);
```

In the proposed plan, each delivery group keeps the `__RowsStep` it needs.
Compatible uses in that group can share one rows step. Each rows step depends
directly on the GMC producer. The planner groups rows steps that can share a
traversal of the same producer invocation. If only metadata or keyed data is
requested, no reader is needed.

- For a streamed list, the executor supplies the prefix needed for initial
  output and populates `__ItemStep` with individual rows in each successive
  list-item bucket. This also applies to a streamed list inside a defer.
- For a whole-list target, the executor retains the rows in source order and
  supplies a complete array per present list to the target's `__RowsStep`. A
  deferred bucket can run once these arrays and its other dependencies are
  ready. Compatible targets can share the arrays.

With one list-item layer and `@stream(if: $enabled)`, the runtime condition
determines which of these values the executor supplies.

For `edges @stream(initialCount: 2) { cursor } ... @defer { nodes { id } }`, the
executor can supply the two initial edges as soon as they are ready. It then
drains the traversal with `targetItemCount: Infinity` once the current phase
completes. Each parent has a stream delivery offset into its growing array.
Edges consume cached rows in bounded batches. A stream that catches up can join
an in-flight page read and resume as soon as that page arrives. A later source
failure leaves already fetched rows available for stream delivery before the
terminal error. Gra*fast* reports `pageReaders: "one"` for this pair. Memory for
the raw rows grows with the requested list, including any columns fetched for
`edges`. Its projected objects and child buckets can be released normally.

The planner considers the rows steps of one producer at a time. Each invocation
of that producer yields its own GMC. A nested field with its own producer
therefore manages its own traversal, even when both fields read the same table.
For rows steps of the same producer, the planner checks the layer plans between
the producer and each rows step. A rows step reached through a streamed
list-item layer can run again for each batch, so each such use can need a new
delivery position at row zero on the same source traversal. When only full-list
consumers share a traversal, the executor can satisfy them all from one
materialization.

### Collection data

Selections of the same key on the same producer deduplicate to one data step.
For example, two aliases of `endCursor` share one `__Data<"endCursor">` step in
the plan. The executor calls `gmc.getData("endCursor")` once for that
invocation. Both output plans use the result, including a failure, at their
respective response paths.

`getData(key)` can return `flagError(error)` at a parent's index to fail that
data read for that parent. For example, an `endCursor` result of
`[aliceCursor, flagError(bobError), null]` gives Alice her cursor, reports Bob's
error, and yields a null cursor for the third parent. If `getData(key)` throws
or its promise rejects, the read of that key fails for the whole batch.

When only keyed data is requested, Gra*fast* calls `onPrepare` with
`pageReaders: "none"` before the first data read. For example, the producer can
compute an end cursor while discarding intermediate rows.

For PostgreSQL connections, plan `startCursor` and `endCursor` as keyed data
reads on the paginated producer. An individual edge cursor uses its item tuple
alongside the producer's cursor descriptor. That descriptor can be supplied via
`gmc.meta` alongside the query-building details that `PgSelectStep` currently
stores in its `m` record.

### Scheduling keyed data reads

The producing step can supply a plan-time hint for each data key:

```ts
type CollectionDataHint =
  | "immediate"
  | "firstItem"
  | "initialCount"
  | "complete";

// Optional method on the producing step
dataHint?(key: CollectionDataKey<TData>): CollectionDataHint | undefined;
```

The hint describes when the read should become cheap. For `"firstItem"`, each
relevant list must have yielded an item or closed. An open entry with no items
leaves that parent's first item unknown. On a presence read, an empty array on a
final page establishes an empty list.

`"initialCount"` refers to fetching the initial prefix and `"complete"` to
finishing the collection. Gra*fast* assumes `"complete"` when the method is
absent or returns `undefined` for a key. If an item projection needs a data key,
the executor can request it before running that projection. If only deferred
`pageInfo` needs `lastItem`, Gra*fast* can schedule that deferred bucket after
the neighbouring streamed list has finished fetching. This lets the traversal
supply the last rows. Only defer the call while the stream can advance
independently. Once called, the producer must answer or reject the data read
independently of future page requests.

### GMC lifetime

The operation plan identifies every position that can use a producer's GMC.
During normal execution, Gra*fast* destroys each instance once every such
position has finished using it or has been skipped for that invocation. A stream
target remains live while it can receive more items. A keyed data read is
finished once its value or error is stored. Downstream steps can then consume
those results independently.

For example, the deferred `nodes` target is known before its bucket exists. If
edge projection ends early, the executor can continue the same traversal for
`nodes`. If `nodes` becomes unreachable first, the executor can drop the
full-list array and keep only rows still needed for edge delivery. If both
branches are skipped, the executor releases the collection. Request teardown
still calls `onDestroy` immediately, including during a pending read.

The proposed owner is the bucket in which the producer ran. Use the [distributor
lifetime logic at `eb6e56d5a`][distributor-plan] as a model. The planner
recorded the possible consumers along each layer-plan path. The executor
released unused positions during [bucket creation][distributor-skips]. The
distributor tracked a separate lifetime per input item. Adapt that accounting to
one GMC per execution batch. Finishing or skipping one parent's rows leaves the
GMC live while another parent can still use it.

[distributor-plan]:
  https://github.com/graphile/crystal/blob/eb6e56d5a79367dcfbdeb4b02ae78311cce86bc3/grafast/grafast/src/engine/OperationPlan.ts#L5153-L5206
[distributor-skips]:
  https://github.com/graphile/crystal/blob/eb6e56d5a79367dcfbdeb4b02ae78311cce86bc3/grafast/grafast/src/engine/LayerPlan.ts#L1052-L1122

## Page shape and exhaustion

One call to `getNextPage(options)` returns one batch-aligned page. The contract
keeps one completion flag per page and carries each parent's rows directly.

```ts
type CollectionPageEntry<TItem> =
  | readonly ExecutionResultValue<TItem>[]
  | null
  | FlaggedValue<Error>;

interface CollectionPage<TItem> {
  readonly done: boolean;
  readonly results: readonly CollectionPageEntry<TItem>[];
}

interface CollectionPages<TItem> {
  getNextPage(options: {
    /** First read only. Minimum items per list, or null for no prefix. */
    readonly requiredPrefixLength: number | null;
    /** Target across all lists. Infinity means a consumer needs the complete lists now. */
    readonly targetItemCount: number | null;
  }): PromiseOrDirect<CollectionPage<TItem>>;
  close?(): void;
}
```

`results.length === details.count`. Each index refers to the same input across
all reads of a traversal. For each open parent:

- An array contributes its items in order. On an ordinary tail read, `[]` means
  that parent contributed nothing this time. On the first read with a positive
  `requiredPrefixLength`, an array shorter than that minimum completes the list.
- A first-read `null` yields a null GraphQL list and closes it. On a later read,
  `null` closes that parent's list and preserves all its items.
- `flagError(error)` closes that parent's list with a collection-level error.

After processing the entries, `page.done === true` closes all remaining lists,
including those with final rows on this page. A producer that only knows when
the entire traversal is exhausted can supply arrays throughout. A producer that
knows one parent is finished can return `null` at that index on the next read.
Gra*fast* can complete the corresponding pending stream once its buffered items
have been delivered, even while other parents are still streaming. If the parent
contributes its last rows on a non-final tail page, the earliest explicit
completion for that parent is the following read.

For example, after an initial presence read that established two present lists
and a third null list:

```ts
const firstTailPage = { done: false, results: [[alice1, alice2], [], null] };
const secondTailPage = { done: false, results: [null, [bob1], null] };
const finalPage = { done: true, results: [null, [bob2], null] };
```

Bob stays open through his empty array. Alice can complete on the second tail
page while Bob still has more to come. Bob receives his last post and completes
on the final page. Ignore later entries for a closed parent. Once every parent
has closed, drain any buffered items without another source read, even if the
last page had `done: false`.

**Progress rule.** Except for the initial presence read
(`requiredPrefixLength: 0`), each page must contribute at least one item to a
previously open list or leave every list closed. Closing only Alice with `null`
while returning an empty array for a still-open Bob is insufficient. The
producer carries those results forward and continues reading until it also has a
row to return or all lists have ended. A flagged error at a parent index closes
that list. A flagged item inside an array occupies an item position.
`done: true` can end the traversal with an empty page.

## Collection and item errors

A producer can return `flagError(error)` at a parent's index in `results` to
report that the collection failed. That index is terminal. Other parents in the
same page can still supply items. A flagged error _inside_ a parent's result
array belongs to the individual item and occupies its list index. The GMC
reports failures against its execution inputs. Output plans and the incremental
execution machinery associate failures with GraphQL response paths and pending
IDs for each affected selection.

If `getNextPage()` throws or its promise rejects, every list that was open when
the read began fails with that error. Lists that had already closed keep their
results. Gra*fast* makes no further page reads on that reader.

Producers must still handle `getData(key)` after a page read fails. For example,
a deferred `startCursor` can use the first row from a successful page even if a
later page failed. If the failure leaves `endCursor` unknown for some parents,
return `flagError(error)` at those indices. If the entire data read fails, throw
or reject. The data read must yield its values or report its error without
waiting for Gra*fast* to request another page.

An unstreamed list is materialized before delivery. If the collection fails
halfway through, the list gets the collection error. A streamed consumer can
already have delivered items when it learns of the failure. For a
collection-level error, the error path identifies the list. If delivery for that
list is already pending, its completion notice in `completed` carries the
pending ID and `errors`. The failed list result contributes no `items`. An item
error that stays within a nullable item can instead accompany the delivered
`items` and retains its indexed error path. See the response rules in the
[draft][incremental-spec].

## Demand and the initial payload

GraphQL `@stream(initialCount: …)` controls how many items to deliver per list
up front. Shared streamed selections use the largest applicable count. Gra*fast*
passes two independent options to `getNextPage`.

**`requiredPrefixLength` is a requirement for each list.** Only the first read
of a traversal can receive a non-null value. For streamed output, use
`Math.max(initialCount, needsFirstItem ? 1 : 0)`, where `needsFirstItem` means
the executor wants this read to satisfy a first-item dependency.

- A positive finite integer requires that many items from every list that has
  them, in one GMC page. A shorter array contains the entire list and closes
  that index. An array of exactly the requested length can stay open. Buffer any
  rows beyond the GraphQL delivery count.
- Zero requests presence. The producer can return an empty array for a present
  list, `null` for a null list, or rows to buffer.
- `null` requests no prefix. This is valid on the first read and required on
  every subsequent read. The producer chooses which lists contribute rows,
  preserving order within each list. The page-wide progress rule applies.

**`targetItemCount` is a preference for the total across all lists.** With
`null`, the producer chooses its own page size. A finite target such as 100 asks
for roughly 100 items in total on this read. The source can return fewer or
more. For example, with `requiredPrefixLength: 3` and 50 lists that each have at
least three items, the first page must contain at least 150 items even if
`targetItemCount` is 100.

`targetItemCount: Infinity` means that steps depending on the complete lists
need all remaining rows before they can execute. For an ordinary full-list
consumer, pass `{ requiredPrefixLength: null, targetItemCount: Infinity }` from
the first read and request each subsequent page as soon as the previous read
completes, until all lists close. PostgreSQL can return the whole result in one
statement. A chunked source can use its usual pages throughout. If only keyed
data is needed, Gra*fast* can call `getData` without opening a reader.

With `@stream(initialCount: 0)` and an upfront `firstItem` dependency, Gra*fast*
can request `{ requiredPrefixLength: 1, targetItemCount: null }`. The initial
payload still delivers zero items per present list. The buffered first rows
remain available for subsequent delivery.

With a delivery count and fetch minimum of two, a valid first page is
`{ done: false, results: [[alice1, alice2, alice3], [bob1]] }`. Deliver Alice's
first two posts and buffer her third. Bob's one-item prefix completes his list.

The source can choose an initial query that retrieves the prefix directly for
each parent, then use a globally ordered query for the tail. Any extra rows
returned for a parent remain buffered for delivery.

### Sizing item buckets

Fetch size belongs to the source. Gra*fast* can use the remaining capacity of an
item bucket as its `targetItemCount` when requesting a page. To populate a
streamed item bucket, walk the ready parent entries in batch-index order. Take
as many buffered items from each as will fit, preserving list order. With a
target of 1,000 and 750 posts ready for each of two people, the first bucket
takes 750 from the first person and 250 from the second. The next bucket starts
with the second person's remaining 500. Aliases sharing an item bucket count its
rows once.

Apply this preference to ready rows. Skip empty entries and drain buffered rows
before pulling another page. This can finish `people[0].posts` earlier, while
`people[1].posts` can run immediately when it is the only list with ready rows.
A short available page can be projected without waiting for another source read.
A parent with a large buffered list can occupy several successive buckets before
a later parent gets a turn.

Track consumption and output indexes per parent. Feed each slice into batched
execution and retain any surplus for later pulls. This limits concurrent
projection work. Initial buffering still depends on the source page size and on
how the producer obtains the initial prefixes. The number 1,000 is a starting
point for experiments. Apply the target only to subsequent batches of streamed
items. Execute all rows due in the initial payload together, even when their
total exceeds the target. Materialize an unstreamed list in full before
executing its item steps. For example, a stream batch of 1,000 posts with 20
ordinary comments per post produces one child bucket of 20,000 comments. A
nested list with its own active stream gets its own target for its tail.

## Implementation decisions for review

### Collection planning and lifetime

Start with the [producer API](grafast/grafast/src/materializableCollection.ts),
[selection steps](grafast/grafast/src/steps/collection.ts) and
[ownership during execution](grafast/grafast/src/engine/CollectionExecution.ts).

- A step can opt in through a `CollectionPlan` member. `CollectionStep` supplies
  that member and the accessors for new producers. Keeping the plan helper
  usable independently lets an existing producer retain its base class, for
  example the shared PostgreSQL statement base.
- A page and a keyed data result align with the inputs that actually reached the
  producer's `execute()`. The executor can filter out parents with failed
  dependencies before calling it. Each surviving bucket entry carries its index
  into that invocation. Copying a dependency into a descendant bucket preserves
  the index, including when a parent occurs more than once.
- The reader retains surplus and tracks the next item index independently for
  each parent. The producer can assemble the first page across several
  underlying reads without allocating a promise per row. Forward a source array
  when it fits the bucket and no further append is needed.
- Each batch retains its newly created GMCs during projection. Once the output
  plans have identified the actual pending work, the executor transfers
  ownership using the producer IDs copied into each pending layer. A reader
  survives the batch while the stream owns it or the GMC holds it for a deferred
  full-list consumer. This accounts for omitted branches without counting
  individual rows.
- An embedding application can pass `abortSignal` to `grafast` or `execute`
  while the initial response is pending. A collection yielded after cancellation
  goes directly to destruction. Returning the result iterator also cancels the
  request. A closed reader drops its reference to the producer's traversal.
- Connection objects use the producer's prepared meta as a dependency so that
  invalid pagination arguments can reach the connection field. Edge planning
  still refers to the connection to build cursors. An initial attempt kept that
  reference as an ordinary ancestor reference. A real connection query exposed
  the mistake: the edge item and the connection now depend on sibling selections
  of the same producer. The edge now uses a planning reference and reads the
  actual rows through its rows step.
- A delivery step also needs planning-time deduplication. Creating a wrapper per
  concrete GraphQL type divided one polymorphic item layer into five and broke
  nested list output. Matching wrappers now merge their demands before the item
  layers are planned.

### Incremental execution and wire results

The [page reader](grafast/grafast/src/engine/CollectionReader.ts) supplies rows
to the [incremental publisher](grafast/grafast/src/prepare.ts).

- After the initial prefix, the executor slices ready items to the bucket target
  and publishes each output when the steps it depends on have completed. A later
  source page must not delay a ready slice.
- Only a streamed item bucket with multiple output projections tracks step
  completion. Its output plans cache the step IDs they read by layer, including
  descendant buckets and the values needed to announce nested work. A bucket
  reports copied inputs on entry and reports each executed step after writing
  its results and flags. Disjoint projections can publish in either order.
- A slow-consumer experiment used three pages of 1,000 rows and held each item's
  deferred field open. Pausing before the first pull started zero tail rows. A
  one-batch limit retained 1,000 outstanding deferred rows. Two batches let the
  second batch of parents through and retained 2,000. The third waited for a
  batch to finish. The spike uses two batches.
- Dispatching the children of each deferred parent separately let two parents
  advance a shared list reader concurrently. Deferred projection now gathers the
  child delivery work for the whole batch before dispatching it.
- A batch of deferred projections can publish all its ready results in one
  envelope. Positions belonging to the same deferred fragment share its ID.
- Subsequent payloads carry ordinary data objects even when the initial output
  plan serializes directly to JSON. This lets a batch combine data, item errors,
  new pending notices and completions in one envelope.
- Pending IDs count as complete when the publisher sends their completion
  notices. A projection can finish an ID and then wait for another layer before
  it publishes that batch. Another branch can publish during that wait.
- A comparison against GraphQL.js 17.1 exposed a case the composed snapshots
  missed. If an initial selection yielded `rows { x }` and a deferred fragment
  selected `rows { y }`, the first implementation sent the entire list twice.
  Moving the whole selection to the common layer fixed duplication but made
  deferred children block the initial payload. We discarded that approach.
- Plan each shared response key once and carry its subfield selections with
  their original defer scopes. For `posts { id }` and a root-level deferred
  `posts { commentCount }`, the list and IDs execute up front. One deferred
  bucket computes counts for the posts. Its output plans contribute patches with
  `subPath: ["posts", i]` to one pending ID at the root. Synchronous steps can
  also be expensive, so the optimiser keeps them inside that ragged defer
  boundary. Applying the same restriction to every defer prevented existing
  PostgreSQL plans from sharing inputs and added SQL queries. Limit the new
  restriction to directives with overlapping fields and their stream tails.
- Sibling deferred fragments can share the work that produces a list or object.
  The first successful fragment that needs it publishes its shape once. Each
  fragment collects its contributions across paths before publishing. A non-null
  error completes that fragment with errors and discards its partial data. A
  directive inside a list item has a distinct ID per parent.
- Later streamed items include subfields inherited from a defer outside the
  list. When those selections differ from the initial prefix, plan a separate
  list-item layer for the stream continuation. Both layers read the same list
  delivery. Defers declared inside an item still run independently.
- Collect selections on each concrete object type before assigning fields to
  defer layers. Flattening abstract-type fragments first erased their
  directives. Deferred layers that run independently also need distinct planning
  paths so polymorphic planning does not combine buckets from separate
  executions.
- Stream count validation belongs to each field's output plan. When two aliases
  share rows, a negative count on one produces an error at that alias and its
  sibling can still use the shared rows.
- Check directive argument types during planning even when document validation
  was skipped. A non-Boolean `if` or a non-Int `initialCount` on a directive the
  planner uses is a planning error. Either field-level or operation-level
  reporting is acceptable for such an invalid request. A nullable variable with
  a non-null directive argument needs an explicit null check. Register it with
  the root layer's tracked variables so a cached plan also checks that condition
  on the next execution.
- A wire comparison with GraphQL.js exposed an error-path bug that error counts
  could not detect. When scalar serialization threw while projecting a streamed
  item, the executor reported the operation root. It now reports the field and
  absolute list index. For a nullable item the error accompanies the items
  patch. For a non-null item it accompanies the stream's completion notice.
- The spike uses the installed GraphQL.js for schema construction and document
  validation. Its fallback directive declarations use the draft's non-null
  arguments and defaults. The wire comparison uses GraphQL.js 17.1 separately.
  Moving the repository's validator to v17 and adopting its additional document
  validation rules remains a compatibility decision.

### PostgreSQL pagination

The [PostgreSQL producer](grafast/dataplan-pg/src/steps/pgSelect.ts) owns the
SQL and the choice of pagination strategy.

- The first PostgreSQL implementation paged with limits and increasing offsets.
  The local PostgreSQL backend aborted during a deep page read in the
  100,001-row export. The server log identified the statement but did not
  establish the cause. Forward traversal now resumes from each parent's last
  ordering tuple using the same comparison as an `after` cursor, including null
  ordering. This avoids rescanning the prefix as the export grows. The original
  offset applies once. Each traversal keeps its own tuples. Reverse slicing
  materializes inside the GMC.
- Trust the declared uniqueness of a forward order, including a custom order.
  Reuse ordinary cursor pagination's null-aware comparisons. When the order is
  still non-unique, or pagination is backward, materialize the requested lists
  inside the GMC. The first spike additionally checked for a declared database
  key. The built-in order declaration that motivated that check needs its own
  fix (see [Out of scope tasks](#out-of-scope-tasks)).
- On `main`, a positive stream count already uses a batched query limited per
  identifier group, followed by a separate cursor query for the remainder. The
  GMC can use a per-parent prefix query followed by independent, resumable
  statements for the tail. With a zero count, PostgreSQL can establish list
  presence without a prefix query. [Initial and remainder queries on
  main][main-prefix]
- The earlier PostgreSQL design opened a reader with its own ordering keys for
  each traversal. A deferred full read used to make an active stream slice that
  full result at the number of rows already delivered. An insertion before the
  boundary could then deliver the last row twice. A stream now continues from
  the ordering tuple of its last row even if another traversal has read the
  entire list. Ordinary synchronous selections share their materialized rows.
  Bypassing that reuse for every reader repeated `count(*)` for aliases in a
  single payload. The planner already records which rows selections cross a
  delivery boundary. PostgreSQL uses that information to preserve ordinary query
  batching. Inlined rows and mutation results also replay their existing values.
- The single PostgreSQL traversal owns the keyed data for the invocation. Track
  each requested boundary in an array aligned with its parent inputs. Keep
  unknown positions distinct from known empty or null lists and from per-parent
  failures. Replaying cached rows for another consumer preserves the ordering
  keys and boundary data of this traversal.
- `PgSelectStep` hints `"firstItem"` for the data behind `startCursor`. Record
  each parent's first row when it arrives. A tail page with no rows for that
  parent leaves an unknown position open. Complete the array once every position
  has a first row, a known null, or an error. Completion of the fetch
  establishes any remaining empty positions. If `getData("firstItem")` is
  requested earlier, query for the first visible row of the unresolved parents
  in one batch, applying each list's bounds and ordering. Keep already known
  results and share the in-flight data read. This probe leaves the page
  traversal at its existing position.
- An upfront `firstItem` step can execute in the producer's bucket before the
  nullable connection's rows step opens a reader. Waiting on an in-flight page
  alone missed this case and issued the one-row SQL twice. The producer saves
  the probe's rows and continuation keys so the first reader can reuse them when
  it requests the same prefix. GraphQL can still deliver zero rows initially.
- Give `onPrepare` the approved `expectedPrefixLength: number | null` for the
  producer's current delivery group. Keep `requiredPrefixLength` on the first
  read of each traversal. Compute the expectation from the same runtime stream
  settings and upfront first-item demand as the rows step. Deferred full-list
  demand does not enlarge the streamed prefix. A numeric expectation allows
  either the first page read or an upfront `getData("firstItem")` to start one
  shared prefix fetch. Check both field orders with delivery counts of zero and
  five, including the number of SQL reads and the rows in the initial payload.
- The first page honours a required prefix greater than the usual 100 rows per
  PostgreSQL page. Continuations resume after the last ordering tuple. Clearing
  only the numeric offset left its step dependency active and reapplied the
  original offset on each page. The continuation now omits both.
- For `lastItem`, which supplies `endCursor`, remember the most recent row per
  parent as the traversal advances. Its last row becomes authoritative when that
  list ends. The batch-wide result is ready when all lists have ended. An
  earlier `getData("lastItem")` drives the owning fetch to completion within the
  requested pagination bounds. Coordinate it with any in-flight page read and
  buffer the remaining rows needed by page consumers so they can still deliver
  them exactly once. With `pageReaders: "none"`, keep only the required boundary
  data while fetching. An upfront `endCursor` can therefore make the initial
  payload wait for the full fetch. The GMC owns the rows it buffers for this
  read and can impose its own limits. Gra*fast* can account for rows it retains
  after hand-off. It cannot enforce a limit on memory inside a producer.
- Ordinary connections share the full fetch between rows and keyed data.
  Independent reads for page flags such as `hasNextPage` remain possible.
- The initial object-payload plan for set-returning mutation functions still
  depended directly on the PostgreSQL producer. The mutation integration suite
  caught this even for queries whose result field used a rows step. The payload
  now selects rows, and its plan-time helpers can still reach the producing
  statement to apply arguments and read the client mutation ID.
- The PostgreSQL adaptor lets an already-submitted SQL statement finish on its
  client. A page checks cancellation before submitting work and again before
  processing the rows, and observes any per-parent rejections. Safely cancelling
  an individual server-side statement on a shared client would require a
  query-scoped cancellation API in the adaptor. Delivery never holds that client
  between statements.
- The PostgreSQL exported-example runner also had an independent comparison of
  raw legacy patches. It now uses the shared response composer, checks errors
  and uses a temporary database for each exported schema run.

### Out of scope tasks

- Consider a general limit on rows that Gra*fast* materializes, applicable to
  both ordinary and streamed execution. A GMC owns its internal buffers.
- Explore a single globally limited PostgreSQL tail query for multiple parents
  when there is no per-list `first`, `last` or `offset`. For example,
  `where author_id = any($1) order by date, id limit 1000` can return rows
  unevenly across authors. Exclude each parent's own initial prefix, then resume
  subsequent pages using an order unique across the combined result. The spike
  keeps the per-parent keyset queries.
- Fix built-in attribute orders on composite keys in a separate PR. On upstream
  `main`, for a key `(tenant_id, id)`, ordering by `tenant_id` alone can call
  `setOrderIsUnique()` because the plugin compares only the first attribute.
  PgSelect then skips adding tie-breakers. Cover ascending and descending
  attribute orders and ensure a genuinely unique single-column order still
  qualifies. This also affects ordinary cursor pagination. [Attribute-order
  declaration on main][main-attribute-order] · [Tie-breaker on
  main][main-tie-breaker]
- Propagate the request's `AbortSignal` to cancel an already-submitted
  PostgreSQL statement. The adaptor needs to target that statement safely on a
  shared client. The spike stops subsequent reads, observes pending promises and
  releases the client when the current database work finishes.

[main-prefix]:
  https://github.com/graphile/crystal/blob/058455965ac0301a373ff01c093f22d8511b628e/grafast/dataplan-pg/src/steps/pgSelect.ts#L3562-L3589
[main-attribute-order]:
  https://github.com/graphile/crystal/blob/058455965ac0301a373ff01c093f22d8511b628e/graphile-build/graphile-build-pg/src/plugins/PgOrderAllAttributesPlugin.ts#L108-L110
[main-tie-breaker]:
  https://github.com/graphile/crystal/blob/058455965ac0301a373ff01c093f22d8511b628e/grafast/dataplan-pg/src/steps/pgSelect.ts#L2447

### Verification

For the revision, verify that a positive finite `requiredPrefixLength` is
satisfied for every open list in one GMC read, including short terminal lists,
nulls, errors and buffered surplus. Verify a short prefix closes only that
parent, a later `null` completes an established list while its sibling is still
streaming, and the final page's rows are delivered before completion. An empty
non-presence page that closes only one of two open parents violates the progress
rule. Check both a terminal empty page and a valid presence read. Exercise a
prefix whose required total exceeds the aggregate target. For unstreamed lists,
use a source that takes several pages to satisfy `targetItemCount: Infinity` and
verify that a step depending on the complete lists executes only after the final
read. Use a test GMC for a skewed tail with distinct per-parent prefixes. Check
that bucket filling takes the earlier parent's buffered rows first, skips
parents without ready rows, and resumes at the correct position when a list
spans buckets. With a slow counts step, verify that IDs publish when the steps
they depend on have completed and that the next slice waits for the current
batch's row execution to complete.

Give one parent its first row on the final page and another none at all. Check
that a deferred `firstItem` read can use those results. For PostgreSQL, exercise
a zero-count presence read and a deferred `startCursor`. Verify that the
traversal supplies the requested cursors, including the null cursor for an empty
parent, without an extra boundary query. Also exercise a one-row prefix read for
an upfront `startCursor` with GraphQL `initialCount: 0`. Check that the initial
payload contains the cursors and empty lists, then delivers the buffered first
rows exactly once without refetching them. Request `firstItem` before every
parent's first row is known and verify one probe for the missing parents.
Request `lastItem` before completion and verify that the remaining fetch
supplies the final cursor for each parent and preserves the tail for delivery.

For the single-open invariant, use a producer that counts and rejects a second
open. Exercise streams in separate delivery groups, including a late consumer
starting after source exhaustion, repeated uses of the same GMC, and an opening
failure. Compare composed data with ordinary execution on a stable fixture. For
the trusted-export shape, consume and discard patches and measure the high-water
mark of retained raw rows as export size grows. The existing 100,001-row test
composes the response and checks paging and data equality; it does not measure
this bound.

Verification of the revised page contract included the following cases.

- Ten operations were compared with GraphQL.js 17.1.0. Initial data, pending
  paths and labels, composed data, error paths and errors on completion matched
  for zero and positive prefixes, disabled streams, shared aliases, overlapping
  selections, nested streams and defers, and nullable and non-null item errors.
- A gated counts step returned either a batch promise or a promise per child.
  IDs for the first 1,000 posts reached the client while counts were pending,
  including through a child list. The next post ran after counts completed.
- PostgreSQL served a 105-row prefix and resumed a 215-row page with an offset
  of three. A separate reader observed a newly inserted row while the original
  reader retained its boundary. An urgent `lastItem` read finished the original
  page. Its stream delivered the buffered tail without issuing another query.
- Closing the primary reader while a page query and an urgent `lastItem` read
  wait for the only PostgreSQL client preserves the known first row. Releasing
  the client lets the query finish. The unknown final row and page flag still
  carry the closure error.

The local CI checks ran with Node.js 22.

- `yarn test` and the additional PostGraphile GraphQL.js operation exports
  passed on PostgreSQL 12, 14 and 18. The 100,001-row export matched ordinary
  execution with default settings on each version. A one-client pool served an
  unrelated query while delivery was paused.
- The immutable install, build, test type checks, lint, dependency and
  documentation checks passed. The post-test checks also exercised the websites,
  HTTP examples and exported PostgreSQL schemas.
- The allowed snapshot update changed two SQL fixtures to remove the old
  overflow limit. The suites also passed with snapshot updates disabled. All
  JSON5 data and error fixtures are unchanged.

The preceding spike also compared 300 combinations of overlapping fields and
nested defers against GraphQL.js 17.1.0. Initial data, initial pending labels
and paths, and composed data matched. A 130,000-post run delivered each count at
its item path with one completion.

To run the large export locally from a built checkout with the test database
template, run the command in its test name.

```sh
POSTGRAPHILE_STREAM_LARGE=1 yarn workspace postgraphile test:jest --runInBand streaming/connection -t 100,001
```

## Rejected approaches

### Inferring exhaustion from a shared page size

The `{ size, items }` design supplied one row array per parent and a common
maximum length. An array shorter than `size` marked that parent complete. The
rule fails when a source limits the whole fetch. A query for 1,000 posts can
return all 1,000 for Alice and none for Bob, although Bob has posts later in the
ordering. Treating Bob's empty array as terminal would drop those posts.

The accompanying `sizeHint` was advisory even for the initial payload. A
producer could keep returning Alice's rows while the executor waited for Bob's
prefix, retaining surplus on every read. This motivated the per-list minimum on
the first streamed read.
