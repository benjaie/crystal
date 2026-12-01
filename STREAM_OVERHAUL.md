# Incremental execution in Gra*fast*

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
chooses a convenient page size on each read, and the executor retains rows in
excess of the current delivery demand. This avoids allocating a promise or
advancing an async iterator for each item. Legacy iterables and async iterables
returned for list execution are materialized up front. A stream directive can
still govern delivery of that list.

Share one `pages()` call when compatible projections such as `edges` and `nodes`
can use the same list-item batch. Independent delivery groups can open
independent readers on the same collection. In particular, deferred `nodes` can
materialize later while streamed `edges` delivers its prefix.

Gra*fast* owns scheduling, batching, reader lifetime and output. It is
data-source independent. PostgreSQL query construction, pagination and client
management belong in `@dataplan/pg`.

### PostgreSQL connection lifetime

`@dataplan/pg` replaces PostgreSQL server cursors for incremental delivery with
source-controlled page queries. A reader keeps its pagination state between
calls. Each page fetch finishes its database work and releases its client and
any transaction it acquired before waiting for another page, downstream
projection or client demand.

When `@dataplan/pg` cannot safely resume a query, for example because its
ordering is non-unique, the GMC materializes the requested lists internally. It
applies the query's pagination bounds. Each reader can return all rows in one
`{ size: Infinity, items }` page. Gra*fast* uses its usual exhaustion rule.

A slow or stalled consumer holding a database client between payloads can
exhaust the pool and deny service to other requests. To verify release, use a
one-client pool, pause delivery between pages, and run an unrelated query
through the pool. The query must be able to finish while delivery is paused.

## Spike acceptance criteria

- Migrate `PgSelectStep` to the plan-time GMC opt-in and exercise it through
  ordinary and incremental PostGraphile queries. Remove the superseded execution
  paths for per-item streams, stream distributors and PostgreSQL server cursors.
  GraphQL `@stream` is delivered through the new executor.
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
  `$collection.items()` returns this step. The proposed execution rule lets it
  supply a page reader to a single streamed list-item layer. Ordinary dependents
  receive complete lists in source order, including `[]` for an empty list and
  `null` for a null list.

Gra*fast* already knows the batch size from `details.count` in `execute()`. The
GMC does not expose a separate count or per-entry status property.

Before opening a reader or requesting keyed data, Gra*fast* calls the optional
`onPrepare` constructor callback synchronously. It reports how many readers
Gra*fast* could open and which data keys it could request for this GMC. This
includes consumers in deferred selections that can still execute. A listed
feature might never be requested. The producer can omit work for any feature
outside that set.

The callback has this signature in the constructor options:

```ts
type CollectionDataKey<TData> = keyof TData & string;

onPrepare?(options: {
  readonly pageReaders: "none" | "one" | "many";
  readonly dataKeys: ReadonlySet<CollectionDataKey<TData>>;
}): void;
```

`pageReaders` describes possible calls to `pages()` over the GMC's lifetime.
`"none"` guarantees zero calls, `"one"` permits at most one call, and `"many"`
means Gra*fast* could open more than one reader. A producer can use `"many"` to
decide whether caching would be worthwhile. When the executor needs rows for the
initial payload, it communicates how many through `getNextPage({ sizeHint })`.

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

Each owner calls `pages()` and advances its own reader. Within a traversal,
Gra*fast* fetches and executes items batch-wide. Every parent with an open list
advances through the same range of item positions in each batch. If two users
both have more posts after their fifth, they advance to the next range together.
A user with only five posts is finished and contributes no items to later
batches. The same rule applies when executing stored rows.

Separate readers can advance independently. The producer can fetch again for a
new reader, replay cached rows, or replay a prefix and resume fetching from the
end of the prefix. Keyed data, `onPrepare` and `onDestroy` belong to the GMC.
Readers that refetch can observe changes to the source between traversals.

A reader can implement `close?(): void`. Its owner calls `close()` when it
finishes with that reader, including when it stops early. This lets the producer
release buffers for that traversal while other readers and data consumers
continue to use the GMC. The GMC retains its own `onDestroy` hook.

Gra*fast* combines stream demand for list selections that use the same list step
in the same delivery group. They share the list-item bucket for each batch. If
their active `initialCount` values are 1 and 2, both use 2. An unstreamed
selection, including one with `@stream(if: false)`, asks for the whole list up
front, so all selections in that group deliver the whole list. Each selection
retains its own output plan, response path and pending ID when streamed. Aliases
such as `ids: posts { id }` and `counts: posts { commentCount }` can share the
traversal when both stream. They project the same range of positions per batch.
The shared bucket finishes executing before its output plans run, so a slow
count can delay delivery of IDs in that batch. A schema can use separate list
steps when independent progress matters.

For example, PostGraphile delivers both lists up front for
`nodes { id } edges @stream { cursor }`. This is equivalent to an infinite
initial count for `edges`. In a Gra*fast* schema where the two fields use
distinct list steps, each follows its own stream directive independently.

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
directly on the GMC producer and calls `gmc.pages()` when its group executes. If
only metadata or keyed data is requested, no reader is needed.

- If the sole consumer of that rows step is an actively streamed list-item
  layer, the rows step hands it the reader. The layer uses that reader over
  successive item batches. Each page stays aligned with the producer batch.
- Otherwise, the rows step drains and closes its reader. All of its consumers
  share the resulting lists. This includes ordinary dependents such as the
  lambda above and list-item layers doing synchronous output. A streamed layer
  that shares those arrays can still deliver incrementally.

With one list-item layer and `@stream(if: $enabled)`, the same plan can hand off
the reader when the condition is true and materialize when it is false. This
choice is local to the rows step.

For `edges @stream(initialCount: 2) { cursor } ... @defer { nodes { id } }`, the
initial group's rows step supplies the edge layer with a reader. It can deliver
two edges as soon as they are ready. The deferred group's rows step opens a
second reader at the beginning and materializes the rows for `nodes` when the
defer runs. Synchronous output of the deferred list requires all its rows. The
initial payload has no dependency on that read. Gra*fast* passes
`pageReaders: "many"` to `onPrepare` for this GMC.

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
relevant list must have yielded an item or closed. An empty array on a zero-size
page leaves the list open, so another read is needed to learn its first item. An
empty array on a positive-size page closes the list and satisfies the hint. The
returned `size` determines which rule applies, even when the executor passed
`sizeHint: 0`.

`"initialCount"` refers to fetching the initial prefix and `"complete"` to
finishing the collection. Gra*fast* assumes `"complete"` when the method is
absent or returns `undefined` for a key. If an item projection needs a data key,
the executor can request it before running that projection. A deferred consumer
can wait until the read becomes cheap. The producer must be able to answer or
reject a data read independently of future page requests.

### GMC lifetime

The operation plan identifies every position that can use a producer's GMC.
During normal execution, Gra*fast* destroys each instance once every such
position has finished using it or has been skipped for that invocation. A rows
step that hands off a reader remains in use until the stream finishes with the
reader. A keyed data read is finished once its value or error is stored.
Downstream steps can then consume those results independently.

For example, the deferred `nodes` position is known even before its bucket
exists. Closing the `edges` reader leaves that position outstanding. If the
defer runs, its rows step drains and closes its reader. If its branch is
skipped, the executor accounts for the position without opening a reader.
Request teardown still calls `onDestroy` immediately, including during a pending
read.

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

Each `getNextPage(options)` result has the shape `{ size, items }`. The page
size (`size`) is the maximum number of items per parent in this read. The
producer chooses a non-negative integer or `Infinity` for each read. Gra*fast*
accepts a returned `size: 0` only in response to `sizeHint: 0`. It rejects a
zero-size page for any other hint, even when every list is empty. The execution
batch size (`details.count`) is the number of parents, so
`items.length === details.count`. Each entry is a readonly array of items,
`null`, or a flagged error. On the first read, `null` at an index yields a null
list and closes that index. An array means the list exists. Gra*fast* marks an
open list exhausted when its length is less than `size`. Thus an empty array
closes an open list on a positive-size page and leaves it open on a zero-size
page.

With `size: Infinity`, the page contains every remaining item for each open
list. Every array has finite length, so the same comparison closes every list
and the reader needs no further fetch. Streamed output can still deliver the
initial prefix and retain the surplus for later payloads.

Once an array has established that a list exists, a later `null` closes the list
and preserves all items received so far. For example, if a presence check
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

Alice's two posts are delivered and her collection is complete because `2 < 3`.
Bob's three posts are delivered and his collection stays open. If his last post
was `bobPost6`, an empty entry on the next positive-size read establishes that
he is done.

Gra*fast* remembers completion by reader and input index. The third parent in
the example finished on an earlier read. A producer can use `null` or a shared
frozen empty array for such entries. Gra*fast* ignores later values at a
completed index, including any extra rows, and preserves the original result.
Once all parents are complete for a reader, Gra*fast* stops advancing it.

## Collection and item errors

A producer can return `flagError(error)` at a parent's index in `items` to
report that the collection failed. That index is terminal. Other parents in the
same page can still supply items. A flagged error _inside_ a parent's array
belongs to the individual item and occupies its list index. The GMC reports
failures against its execution inputs. Output plans and the incremental
execution machinery associate failures with GraphQL response paths and pending
IDs for each affected selection.

If `getNextPage()` throws or its promise rejects, every list that was open when
the read began fails with that error. Lists that had already closed keep their
results. Gra*fast* makes no further page reads on that reader.

Producers must still handle `getData(key)` after a page read fails. For example,
a deferred `startCursor` can use the first row from a successful page even if a
later page failed. If the failure leaves `endCursor` unknown for some parents,
return `flagError(error)` at those indices. If the entire data read fails, throw
or reject. Any pending data read must also settle without waiting for Gra*fast*
to request another page.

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

The `sizeHint` option indicates how many additional rows Gra*fast* would like
per parent. All parents share one hint. With `sizeHint: null`, the producer
chooses a positive integer page size or returns a complete page with
`size: Infinity`. The producer can choose a smaller or larger `size`. Gra*fast*
uses the returned `size` to determine exhaustion.

For a stream tail, Gra*fast* first delivers any buffered surplus. For each
subsequent read it passes `sizeHint: null` and projects the page the producer
returns. Gra*fast* supplies a numeric hint when it has a specific demand, such
as an initial prefix or `Infinity` when it needs the complete list. Producers
can cap numeric hints at their usual page size.

For `@stream(initialCount: 105)`, the first call can be
`getNextPage({ sizeHint: 105 })`. If the producer chooses `size: 100` and
returns 100 rows for a parent, that collection stays open. Gra*fast* still needs
five rows for its initial payload, so the next call can use `{ sizeHint: 5 }`.
If that read returns another full 100, Gra*fast* uses five and buffers the other
95 for later delivery. A parent with only 80 rows in the first read is already
complete and contributes all 80 to the initial payload.

With `@stream(initialCount: 0)`, Gra*fast* can call
`getNextPage({ sizeHint: 0 })` to establish which lists exist. A producer that
already knows this can answer synchronously without fetching any rows:

```ts
{ size: 0, items: [EMPTY_ARRAY, null, EMPTY_ARRAY] }
```

The initial payload contains two empty lists and one null list. The two present
lists stay open because their length equals the returned size (zero). The null
list is complete.

Upfront keyed data can also influence the hint. For example, when the initial
payload needs a start cursor, Gra*fast* can hint at least one row even with
`initialCount: 0`. A present list still appears empty in the initial payload,
and the reader retains any fetched items for later delivery.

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
- The reader keeps one source page and an offset shared by the active parents. A
  prefix can span several synchronous reads without allocating promises. A
  terminal page can supply both the initial prefix and a subsequent batch.
- Empty page entries can share a frozen array. A traversal forwards a source
  array when it fits the delivery batch and no further read will append to it. A
  prefix assembled across reads owns the array it appends to.
- Each batch retains its newly created GMCs during projection. Once the output
  plans have identified the actual pending work, the executor transfers
  ownership using the producer IDs copied into each pending layer. A reader
  survives the batch only when an output position claimed it. This accounts for
  omitted branches without counting individual rows.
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

- After the initial prefix, a ready GMC page is projected in one batch. The
  producer chooses how much work to take on across its active parents.
  Already-materialized arrays use batches of up to 100 items per parent. A slow
  following page must not hold back the ready batch. Keyed reads can wait for an
  already-running page read that satisfies their scheduling hint. If no such
  read exists, the producer answers the request independently. Waiting for
  future consumer demand could deadlock.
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
- The PostgreSQL connection planner's unique-order flag alone is insufficient
  for resuming independent statements. For example, the first column of a
  composite primary key can be marked unique by a field's order plan. Rows tied
  at the end of a page would disappear on the next comparison. The GMC checks
  that the SQL order covers every column of a declared primary key or non-null
  unique key. Other orders materialize, including nullable unique constraints
  whose null semantics the resource metadata cannot establish. Repeated reads of
  the same continuation size reuse their compiled SQL with fresh key values.
- Each PostgreSQL `pages()` call starts at the beginning with its own ordering
  keys. A deferred full read used to make an active stream slice that full
  result at the number of rows already delivered. An insertion before the
  boundary could then deliver the last row twice. A stream now continues from
  the ordering tuple of its last row even if another traversal has read the
  entire list. Ordinary synchronous selections share their materialized rows.
  Bypassing that reuse for every reader repeated `count(*)` for aliases in a
  single payload. The planner already records which rows selections cross a
  delivery boundary. PostgreSQL uses that information to preserve ordinary
  query batching. Inlined rows and mutation results also replay their existing
  values.
- The first PostgreSQL traversal owns `firstItem`, `lastItem` and the page
  flags. Upfront keyed reads can still use independent boundary probes. If the
  first traversal fails or closes early, subsequent keyed reads yield errors for
  unfinished parents, even if another traversal succeeds. Completed parents and
  values already delivered keep their results.
- Ordinary connections initially ran independent boundary probes alongside the
  full rows query. Existing query-count assertions caught the redundant
  statements. For ordinary execution, rows and keyed data now share the same
  materialization promise.
- An early implementation read all rows to answer an upfront `endCursor`. The
  zero-row fallback budget test exposed that cost. PostgreSQL can select the
  last visible row independently when the reader has yet to reach it.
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

### Questions for follow-up

1. Which additional PostgreSQL orders justify a resumable implementation?
   Reverse traversal, explicitly guaranteed custom orders and unique indexes
   with `nulls not distinct` could each avoid materialization given sufficient
   ordering metadata.
2. Should a GraphQL.js v17 upgrade supply the draft's document validation rules
   for every entry point? The spike targets its wire format and preserves the
   repository's existing GraphQL.js dependency.

### Verification

- `yarn test` and the PostGraphile GraphQL.js operation exports passed on
  PostgreSQL 12, 14 and 18 with Node.js 22. This includes the schema and
  typeDefs export suites.
- On all three versions, a 100,001-row stream matched ordinary execution with a
  zero fallback budget. Unrelated SQL completed while delivery was paused on a
  one-client pool.
- `yarn --immutable`, `yarn build`, `yarn typecheck:tests`, `yarn lint`,
  `yarn doccheck` and the dependency check passed.
- The website builds, HTTP example smoke tests and exported example queries
  passed. The PostgreSQL example schema exports ran on all three versions.
- Ran with `UPDATE_SNAPSHOTS=sql,mermaid,graphql,mjs` and with updates disabled.
  The branch has no added, changed or deleted JSON5 files, including error
  snapshots.
- Compared six successful operations and four error cases against GraphQL.js
  17.1. Checked composed values, paths, error placement and completion.
- Compared 300 combinations of overlapping fields and nested defers against
  GraphQL.js 17.1.0. Initial data, initial pending labels and paths, and
  composed data matched. A gated count step checked execution timing and
  batching. A 130,000-post run delivered each count at its item path with one
  completion.

To run the large export locally from a built checkout with the test database
template, run the command in its test name.

```sh
POSTGRAPHILE_STREAM_LARGE=1 yarn workspace postgraphile test:jest --runInBand streaming/connection -t 100,001
```
