# Incremental execution in Gra*fast*

A **Gra*fast* materializable collection (GMC)** is described by the spec
returned by a collection-producing step. One invocation of `execute(details)`
yields one GMC, synchronously or through a promise. It represents one logical
list per execution input. A posts step running for twelve authors yields one GMC
with twelve lists. Another invocation of that step yields its own GMC.

The executor gives this return value special handling. The **operation plan**
identifies which selections need items, keyed data or metadata, the layer plans
in which they are needed, and the execution phases in which they can become
ready. At execution time, Gra*fast* applies the request's directive arguments,
tracks the corresponding bucket positions, and decides when to read `gmc.meta`,
call `gmc.getData(key)`, or request a page. It populates each target with the
value that target expects. Output plans project those values at their GraphQL
paths.

**Gra*fast* calls `getFirstPage()` at most once per GMC.** Only the executor
advances the traversal, by calling the continuation supplied by the last page.
The executor serializes reads and pushes each batch to all ready item targets,
preserving item order within each parent. Metadata-only and skipped selections
can complete without a page read. The producer controls how it fetches pages. It
does not need to know GraphQL paths or bucket lifetimes.

## Glossary

- **Execution batch** — the inputs to one invocation of a step's `execute()`.
  For a GMC producer, each input position identifies a **parent** with its own
  logical list. `details.count` counts those positions.
- **Page** — the result of `getFirstPage()` or a page continuation. Its
  `results` array has one entry per parent, in the original input order.
- **Entry** — one parent's contribution to one page, `page.results[i]`. An entry
  can be an array of items, `null`, or a flagged error.
- **Item** — one element of a parent's list. In an array-valued entry,
  `page.results[i][j]` is the item at offset `j` within that page's
  contribution. Items can be scalars, objects or other values.
- **Row** — an **Item** that specifically refers to a database row. Use
  sparingly.
- **Prefix** — the initial sequence of items from one parent's list. For the
  first fetch, take the greatest `initialCount` across all reachable streams
  sharing the GMC, including deferred streams. Request at least that many items
  per list, or the whole list if it is shorter. Raise a zero minimum to 1 if any
  reachable key is scheduled for `afterFirstPage`. A stream can publish fewer
  items than Gra*fast* fetched.
- **Item bucket** — the runtime bucket in which Gra*fast* executes a batch of
  list items. It can contain items from several parents. A single source page
  can supply several item buckets.
- **`BucketInputs`** — the inputs a delayed child needs from a single execution
  of its parent layer. It holds the selected execution values with their flags,
  polymorphic paths and position mapping. The child gets its own ordinary
  `Bucket` with execution state and child buckets when it runs.

For example, suppose a step fetches pet names for Alice and Bob. A page with
`results: [["Milo", "Otis"], []]` has **two entries** because the step ran for
two parents. Alice's entry contributes **two items**. Bob's entry contributes
**zero items** on this page.

## Collection consumption modes

Gra*fast* chooses the mode from the reachable **item consumers** of the GMC and
reports it to the producer in `onPrepare`. Keyed data such as `endCursor` has
its own scheduling rules.

- **`noPages`** applies when no reachable consumer needs items. Gra*fast* can
  read metadata and request keyed data, and guarantees zero calls to
  `getFirstPage()`.
- **`materializeOnly`** applies when the active phase needs a whole list or an
  ordinary step depends directly on the producer. Drain the source before
  running those dependents. List selections receive the complete array for each
  parent, or its null or error. A streamed field can still project and deliver
  the items in batches.
- **`streamOnly`** applies when all item consumers stream and can receive items
  together from the start. Fetch the initial prefix, then advance under
  request-wide backpressure. Once a batch finishes, its items can be released.
  Several output plans can share this mode when they consume the same item
  batches. With a bounded initial prefix, source pages and in-flight work,
  retained items stay bounded as the export grows.
- **`streamWithReplay`** applies when all item consumers stream and a target can
  start later than its siblings. When a delayed target becomes ready, Gra*fast*
  pushes the entire retained prefix to it once. Every subsequent batch goes to
  all active targets together. Once the last reachable target has received the
  prefix or been skipped, Gra*fast* releases the replay cache and distributes
  further batches as in `streamOnly`. The request scheduler advances the single
  traversal under the same backpressure. If a target starts after source
  exhaustion, peak retention can equal `streamAndMaterialize`.
- **`streamAndMaterialize`** applies when items stream in one phase and a later
  phase needs the whole list. Fetch the initial prefix. Once that phase
  completes, eagerly drain the same traversal independently of client pulls.
  Streams consume from the growing arrays. Completed arrays supply the list
  values for the deferred buckets, which can run once their other dependencies
  are ready.

For fields selecting items from the **same producer invocation**:

- `nodes { id } edges @stream { cursor }` needs the full list in the initial
  delivery group for `nodes`, so the GMC uses `materializeOnly`. Both selections
  share the materialized items. The initial payload includes all node IDs and,
  with the default `initialCount: 0`, an empty `edges` list. The streamed edge
  layer projects cursors from the array in later batches. With
  `edges @stream(if: false)`, all edges are due in the initial payload.
- `edges @stream(initialCount: 2) { cursor } ... @defer { nodes { id } }` uses
  `streamAndMaterialize`. The initial payload can deliver two edges. Once that
  phase completes, Gra*fast* can fetch and project all the nodes while the
  client is paused. Edge projection continues in bounded batches from the same
  items. The deferred bucket can hold the completed list.
- If those deferred `nodes` **also stream**, the mode is `streamWithReplay`.
  While only `edges` is active, its nested work must finish before each
  subsequent GMC read. When `nodes` starts, it immediately begins executing the
  entire retained prefix from index zero in bounded batches. Its `initialCount`
  governs delivery. From that point, each new GMC read waits for **both**
  streams to finish executing the items already fetched, including all nested
  streams and defers spawned by those items.
- `nodes @stream { id } ... @defer { pageInfo { endCursor } }` uses
  `streamOnly`. Only the nodes consume items. Deferred page info can use the
  boundary data obtained as the traversal finishes.

A nested field with a different producer invocation has its own GMC. Sharing
depends on producer identity and the original batch position, even when GraphQL
fields have the same name or two producers read the same table.

## Producer and consumer interfaces

A producer extends `MaterializableCollectionStep` to declare that it yields a
GMC. At plan time, `$producer.get(key)` creates or reuses the data selection
step for that key. Gra*fast* calls `gmc.getData(key)` when execution needs the
selected value. `$producer.getMeta()` takes no arguments and selects the whole
synchronous `gmc.meta` object. `$producer.items()` selects the items.

Subclasses can override either accessor. To build on the underlying data or
metadata, an override calls `super.get(key)` or `super.getMeta()` and uses the
returned step as its dependency. When Gra*fast* finalizes the operation plan, it
records which selections and layer plans can consume that producer. At execution
time the executor uses that information and the request's directive values to
prepare the GMC.

The producer implements `execute(details)` with return type
`PromiseOrDirect<MaterializableCollectionSpec<TItem, TData, TMeta>>`. Every
successful call yields one spec for the whole execution batch. The executor
knows the producer's step type, so it passes the returned or fulfilled spec
directly to its internal `new MaterializableCollection(spec)` constructor. This
handoff requires no brand or preliminary shape check on the spec.

If the producer cannot create a collection, `execute()` throws or its promise
rejects. A top-level `flagError(error)` is outside its return contract. For a
failure specific to one parent, return a spec whose page or keyed-data result
contains `flagError(error)` at that parent's index.

The step belongs to the reusable operation plan. The spec's methods close over
this invocation's inputs, pagination state and `details.abortSignal`. For
example, inside a posts step:

```ts
const authorIds = details.indexMap((i) => details.values[0].at(i));
const posts = new PostPages(authorIds, details.abortSignal);

return {
  meta: posts.cursorDetails,
  onPrepare: (options) => posts.configure(options),
  getFirstPage: (options) => posts.getFirstPage(options),
  getData: (key) => posts.readData(key),
  onDestroy: () => posts.dispose(),
};
```

The runtime contract, with `PromiseOrDirect<T>` denoting a synchronous or
asynchronous result, is:

```ts
type CollectionDataKey<TData> = keyof TData & string;
type CollectionDataPhase = "any" | "afterFirstPage" | "afterComplete";

type CollectionMode =
  | "noPages"
  | "materializeOnly"
  | "streamOnly"
  | "streamWithReplay"
  | "streamAndMaterialize";

interface CollectionPreparation<TData> {
  readonly mode: CollectionMode;
  readonly dataKeys: ReadonlyMap<CollectionDataKey<TData>, CollectionDataPhase>;
  /** Ceiling for the first page's requiredPrefixLength. */
  readonly maxPrefixLength: number;
}

interface MaterializableCollectionSpec<TItem, TData, TMeta> {
  readonly meta?: TMeta;
  onPrepare?(options: CollectionPreparation<TData>): void;
  getFirstPage(options: {
    readonly requiredPrefixLength: number;
    readonly targetItemCount: number | null;
  }): PromiseOrDirect<CollectionPage<TItem>>;
  getData?<TKey extends CollectionDataKey<TData>>(
    key: TKey,
  ): PromiseOrDirect<readonly ExecutionResultValue<TData[TKey]>[]>;
  onClose?(): void;
  onDestroy?(): void;
}
```

Only `getFirstPage()` is required. If the spec omits `meta`,
`$producer.getMeta()` yields `undefined`. If it omits `getData`,
`$producer.get(key)` yields `undefined` for every parent and every requested
key.

Before any page or keyed-data request, Gra*fast* calls the optional `onPrepare`
synchronously. It describes what **could** be requested, including reachable
deferred selections. With `mode: "noPages"`, Gra*fast* will never call
`getFirstPage()` on this GMC. Each of the other modes permits at most one call,
shared by all item consumers. If those consumers are skipped, the traversal can
remain unstarted only if no required keyed-data read needs a page milestone.
`dataKeys` maps each reachable key to the earliest phase at which Gra*fast* can
call `getData(key)` on this GMC. An absent key will never be requested. A
present key might be skipped or requested later. Use `dataKeys.size` and
`dataKeys.has(key)` for bookkeeping, and `dataKeys.get(key)` when the timing
affects how the producer can serve the key.

When the operation plan fixes the directive branches, Gra*fast* should compute
each producer's read-only `dataKeys` map at plan finalization and reuse it for
every execution of that plan. The producer supplies its hints at plan time and
receives the resulting schedule only through the GMC's `onPrepare` at execution
time. If directive `if:` conditions are evaluated at execution time in future,
Gra*fast* can choose the map for that execution using the same interface.

`onPrepare` receives `maxPrefixLength` as a ceiling covering the reachable
streams sharing this GMC, including deferred streams, and any per-list minimum
needed by their scheduled keyed-data reads. `getFirstPage()` can request that
prefix or a smaller one, never a larger one. For example, if a deferred stream
needs five items and an upfront stream needs two, the ceiling is five. If the
deferred stream becomes unreachable before the first read, Gra*fast* can request
two. Both lengths are non-negative integers. A zero ceiling means the first
read, if made, requests list presence with no minimum number of items. In
`noPages` mode the ceiling is zero and no first read occurs.

The mode covers the whole invocation, including possible later buckets.
Gra*fast* reports `streamOnly` only if it can establish that no reachable target
needs unbounded item replay. This decision is made before the first read and
holds for the GMC's lifetime. For example, in `streamWithReplay`, Gra*fast*
keeps a prefix for a deferred stream that could still start. If its parent
resolves to null, that stream will never start. Gra*fast* can release any items
held solely for it and stop saving new items for it. The mode reported to the
producer remains `streamWithReplay`.

A producer can use the map to decide whether to accept an unbounded export. For
example, suppose its only expensive key is `lastItem`: the producer tracks the
last item during paging, but an early read would force it to materialize. Given
application limits on page size, projection and prefix:

```ts
function onPrepare({
  mode,
  dataKeys,
  maxPrefixLength,
}: CollectionPreparation<ExportData>): void {
  if (reasonableBounds(limit)) return;
  const lastItemPhase = dataKeys.get("lastItem");
  if (
    mode !== "streamOnly" ||
    !reasonableBounds(maxPrefixLength) ||
    (lastItemPhase !== undefined && lastItemPhase !== "afterComplete")
  ) {
    throw new Error("Use a smaller pagination limit for this selection.");
  }
}
```

If `onPrepare` throws, preparation fails before any page or keyed-data read. The
call still counts for the
[lifecycle guarantees](#graceful-close-and-destruction). The mode describes item
retention by Gra*fast*. The producer controls buffering inside its own page and
data reads.

An ordinary step uses the same `execute()` and `optimize()` inputs whether its
list field is streamed or unstreamed. Gra*fast* supplies the delivery demand to
the GMC during preparation and page reads. At plan time,
`isCurrentFieldStreamed()` identifies a streamed field so that a source can
preserve independent paging when it chooses whether to inline. A subscription
event source is a separate role assigned to the step returned by the
subscription plan resolver. If optimisation replaces that step, the replacement
inherits the role.

### What a step receives

Only the executor can access the GMC and its continuations. Ordinary steps must
use plan-time helpers to select items, metadata or keyed data. Four internal
steps represent the values the executor supplies:

- `__MetaStep` supplies the synchronous `gmc.meta` as soon as the producer
  yields the GMC. The whole invocation shares this value. An item step can use
  it immediately, for example to interpret tuple indexes.
- `__DataStep` supplies one value or error per parent for a particular key. For
  example, `$posts.get("lastItem")` represents the last post of each author's
  list.
- `__RowsStep` represents the per-parent list selected by `$posts.items()`. Its
  dependents tell the planner where complete lists are needed and where items
  can stream. An ordinary dependent receives the complete list in source order,
  including `[]` for a present empty list or `null` for a null list. Streamed
  output receives the prefix appropriate to its delivery group.
- `__ItemStep` represents one individual item at each position in a list-item
  bucket. A bucket can contain items from many parents.

The producer is opaque. A step can depend on it directly but must not rely on
the shape or contents of its execution value. For example,
`object({ result: $posts })` lets a payload plan retrieve the original producer
with `$payload.get("result")`. If a direct dependency survives optimisation,
Gra*fast* materializes the collection in full, even when another field streams
its items. A plan-time reference alone does not require materialization.

After optimisation, route surviving direct dependencies through the producer's
list selection before finalising the plan. This lets the executor share the
completed lists with other selections. A page error fails the list and reaches
its dependents. Putting that error on the producer would also fail independent
keyed data that the producer can still supply.

To read the list, use `lambda($posts.items(), summarizePosts)`. Its callback
receives the complete list for the corresponding author. Selecting only
`$posts.get("lastItem")` creates a keyed-data dependency and can use `noPages`
mode. Each producer step memoizes one `__MetaStep` and one `__DataStep` per
selected key. On a cache miss, the producer creates the selection inside
`this.withMyLayerPlan(() => ...)`. The selection therefore starts in the
producer's layer plan even when a deferred field is the first caller. Repeated
calls to the same accessor on that producer return the same step immediately,
including across aliases and delivery groups.

A connection's execution value is opaque too. Select nodes with
`$connection.items()` or `$connection.nodes()`, edges with `$connection.edges()`
and pagination information with `$connection.pageInfo()`. A native connection
can deliver each selection independently. Reading `items` or pagination flags
directly from the connection value is unsupported.

Choose hoisting and pushdown rules for `__DataStep`, `__MetaStep` and
`__RowsStep` during implementation. A selector's placement and the phase in
which Gra*fast* populates it are separate decisions. Keeping a selection
alongside its producer gives the executor a straightforward place to write its
values and flags. If the producer hoists, try keeping its selectors with it and
verify when each selected value is populated. `withMyLayerPlan()` establishes
only the initial placement. Use the implementation and tests to decide which
selectors can move independently, including whether pushdown helps a deferred
consumer. For any other placement, establish how each destination receives the
value for the correct producer invocation and input position, including when a
deferred bucket does not yet exist. For example, if a deferred `endCursor` is
the only use of `lastItem` and its advertised phase is `afterComplete`, moving
its selector must preserve that floor. Calling `getData("lastItem")` in the
initial phase could force the producer to fetch the entire collection before
delivering the prefix. A producer and its keyed selection can hoist together
when sibling `streamBranch` layers both need that key at the same time. For
example, an author ID used directly by 1 branch and as input to a score in the
other can use a single batched data read. The score can still run in its own
branch. Record the movement rules chosen for each selector and the cases that
justify them.

Two distinct producer steps can each have created selections before
`OperationPlan` deduplicates the producers. Once both sets of selections depend
on the surviving producer, their `__MetaStep`s must deduplicate too. Their
`__DataStep`s deduplicate when their keys match. Subsequent accessor calls on
the surviving producer reuse the surviving selections.

A keyed selection has the same step ID in every delivery group. When only
deferred consumers use the key, their buckets populate that ID from the shared
GMC read. A descendant can copy the result from an ancestor that already needs
it. Include output-plan and bucket inputs when finding the consumers. Hoisting a
synchronous calculation of `endCursor` across its defer would also bring forward
its `lastItem` read, so keep that calculation behind the boundary.

When `optimize()` replaces a `MaterializableCollectionStep`, its replacement
must also be a `MaterializableCollectionStep`. Check this before rewiring
dependents. The replacement must supply the items, keyed data and metadata
selected from the original producer. Finalize it against the rewired dependents
so the executor knows which buckets and positions to populate.

At execution time, the executor shares each key's in-flight result, completed
values and failures per GMC. Output plans attach any error to their own response
paths.

Downstream steps receive ordinary list values. A step that consumes a whole list
gets an array (or `null` for a null list). A step that consumes a list item gets
the item itself. Descendant buckets copy these values just as they would for any
other list.

Ordinary list steps yield arrays. Preserve their synchronous fast path. With or
without `@stream`, settle any promises in the array before the step completes.
In `executeBucket`, fully collect legacy synchronous and asynchronous iterable
objects into arrays when the plan consumes the value as a list. A generic
`connection($source)` consumes its source as a list even when no output plan
selects that source directly. Apply pagination to the resulting array.
Connections backed by a GMC or a handler with native pagination can limit the
fetch at the source.

Confine this deprecated fallback to list positions. An iterable in an object
position keeps its identity and properties. An explicit iterable adapter takes
ownership of its raw input. Subscription event sources retain their iterator
lifecycle. When multiple ordinary list consumers share a single-use source,
including `first()` and `last()`, give each the complete list. Keep iterables
out of ordinary step list result types and warn on first legacy use per step
instance. Migrate callers to arrays or to a GMC for incremental fetching. A
streamed list-item layer can project and deliver an array in batches.

A connection handler that supplies promise-valued page flags can finish its
items, `hasNextPage` and `hasPreviousPage` independently. Each selected flag
waits in its own delivery group. Observe rejections when the handler yields its
result so an unrequested or deferred flag can fail without an unhandled
rejection.

`IterableStep` is a public `MaterializableCollectionStep`. The plan helper
`iterable($source)` takes a step that yields an array, a synchronous or async
iterable object, or a null list for each parent. The adapter depends on those
raw values so it can take ownership of the iterators before list completion. Its
`execute()` yields one GMC spec for the batch. For example, it can supply
Alice's array and Carol's null on the first page, then resume Bob's async
iterator on later pages. A plan resolver can select the adapted list directly:

```ts
const $posts = iterable($postSource);
return $posts.items();
```

If several parents supply the same single-use iterator in a batch, read it once
and give those parents the same items. Compare the iterators returned by the
sources. A reusable iterable can return a distinct iterator for each parent.

For the first streamed page, pull only the required prefix from each iterator.
Use the greatest `initialCount` across shared streams. At 0, establish presence
without calling `next()`. Never pull an extra item to check for exhaustion. A
request for the complete list still drains the source.

For each subsequent streamed page, aim for the item target across the batch.
Allow 100 ms from the start of the read. Once that time elapses, return as soon
as any iterator has supplied an item, finished or failed. Other iterators can
contribute `[]`. Carry pending reads and promised items into the next page in
order. On destruction, clear the timer, release buffered values, discard late
results and observe late rejections.

If `next()` fails after supplying items on a subsequent page, deliver those
items first and report the source failure on the following page. Failure during
a required prefix or an ordinary full read fails that list.

At the adapter boundary, complete promise-valued items from arrays and both
iterator protocols. Observe each promise as soon as its item is obtained,
including while a later `next()` is pending. Preserve item order. For example, a
synchronous generator yielding a fulfilled promise for 42, a rejection and 43
for a `[Int]` field yields `[42, null, 43]` with an error at index 1. Preserve
absolute item indexes across page boundaries. An exception or rejection from
`next()` itself is a source failure. Native GMC pages supply settled items or
flagged errors.

On abandonment, `IterableStep` calls the optional `return()` method of each
still-open source iterator exactly once. An iterator that has already returned
`done: true` needs no cleanup call. Close every open iterator even if another
throws during cleanup. The GMC lifecycle hooks are synchronous, so the adapter
must observe rejections from asynchronous `return()` calls itself.

An async generator queues `return()` behind a pending `next()`. If the request
aborts during that read, Gra*fast* ends delivery without waiting for either
call, discards late items and observes late rejections. A source that needs to
interrupt I/O must pass the request's abort signal to that operation.

In GraphQL.js resolver emulation, `GraphQLResolverStep` calls the resolver and
the planner applies `iterable($source)` at every list position in the declared
GraphQL type, with or without `@stream`. For `[[Post]]`, this adapts both the
outer list and each inner list. An unstreamed list consumes the whole collection
when its delivery group runs. A streamed list can consume a prefix and resume on
later pages. Output plans handle item completion, null propagation and error
paths. A subscription consumes its event source until it reports completion. On
early termination, forward the client error to the iterator's `throw()` if
available, otherwise call its optional `return()`. Close the source at most
once, including when an event read is pending. Lists within each event use the
same completion rules as query fields.

## Page contract

```ts
type CollectionPageEntry<TItem> =
  | readonly ExecutionResultValue<TItem>[]
  | null
  | FlaggedValue<Error>;

interface CollectionPage<TItem> {
  readonly results: readonly CollectionPageEntry<TItem>[];
  readonly next:
    | false
    | ((
        this: void,
        options: { readonly targetItemCount: number | null },
      ) => PromiseOrDirect<CollectionPage<TItem>>);
}
```

Gra*fast* stores the continuation separately from the page and calls it as
`next(options)`. The continuation must work without a receiver. Once Gra*fast*
has distributed the results, it can release the page and any results that
consumers no longer need. Producers should capture only the state needed to
fetch the next page.

Gra*fast* calls each returned page's `next` **at most once**. The producer can
reuse the same function on successive pages. A skipped or cancelled traversal
can leave a continuation unused. After a call throws or rejects, that
continuation is spent. Synchronous reads stay synchronous; one promise can cover
an asynchronous page for the entire batch. A GMC producer must resolve all items
before returning or fulfilling the page. Promises within a page's item arrays
are unsupported. `results.length === details.count` on every read. The same
index always refers to the same parent. Different parents can contribute
different numbers of items.

For any producer, if the first page has `next: false`, each array in `results`
is a complete list. Gra*fast* can use it by reference even if the page arrived
asynchronously. When a whole list spans pages, append its items in order to an
executor-owned array. Streamed projections still execute in bounded batches.

An `isSyncAndSafe` producer must return that terminal first page synchronously,
even for a zero-length prefix request.

### Fetch demand and delivery demand

`requiredPrefixLength` applies **per list**, on the **first source read only**.
Use the value on that call to decide whether a list returned a short prefix. For
example, with a ceiling of five and a request for two, a list that returns two
items can stay open.

- A positive integer requires that many items for every list that has them, in
  one GMC page. A shorter array contains the entire list and closes that index.
  An array of exactly the requested length can stay open. The producer can use
  several underlying operations to assemble this page.
- Zero requests presence. Each parent contributes an array for a present list,
  `null` for a null list, or a flagged error. The array can contain any number
  of items. An empty array on a non-final page leaves that present list open.
- Infinity is not used to indicate that `@stream` is not in use. Instead, rely
  on `targetItemCount: Infinity`

Subsequent reads take only `targetItemCount`.

For **delivery**, compatible streams in the same delivery group use the largest
applicable GraphQL `initialCount` in that group. A sibling that needs the whole
list causes materialization while each active stream keeps its delivery count.
For the **first source read of a streamed GMC**, take the maximum of those
counts across all reachable streams on the same GMC, including streams in later
delivery groups. Use the directive values for this request. First schedule the
delivery groups and assign each key its earliest phase across its consumers. Use
the phases advertised in the `dataKeys` map passed to `onPrepare` to derive the
source prefix. `afterFirstPage` contributes 1 to the maximum, while `any` and
`afterComplete` each contribute 0. This calculation affects the source request
only. Each stream keeps its delivery count. A deferred whole-list selection
still drains in its own phase. A stream on a different GMC contributes to that
GMC's own first read.

For example, consider `nodes @stream(initialCount: 0) { id }` alongside
`... @defer { pageInfo { startCursor endCursor } }`. The deferred group waits
for source completion for `endCursor`, so it can read `startCursor` then too. If
these are the only consumers, advertise `afterComplete` for both keys and set
both `maxPrefixLength` and `requiredPrefixLength` to 0. The producer can
distribute items unevenly across pages without fetching a first item for every
parent up front. A separate group that needs `startCursor` after the first page
still requires a prefix of at least 1.

This gives the producer an opportunity to fetch a prefix per parent before
switching to tail pages of any distribution. Otherwise, even a deferred prefix
of two could require reading the entire tail to discover that a parent has only
1 item. The cost of hoisting is that the first payload can wait for a larger
source read. Each group still projects only the items due in that group.

For example, suppose both aliases below select the same GMC and `someSlowField`
is independent of its items:

```graphql
{
  edges @stream {
    cursor
  }
  ... @defer {
    foo: edges @stream(initialCount: 2) {
      cursor
    }
    someSlowField
  }
}
```

Here `onPrepare` receives `maxPrefixLength: 2` and the first source read
requests `requiredPrefixLength: 2`. A parent with 1 edge yields that edge and is
complete. A parent with more supplies at least two. For a present list the
initial payload can still contain `edges: []`. Once the defer can run, it can
project the `foo` prefix from those items and start `someSlowField`
independently. The deferred fragment publishes the prefix with `someSlowField`.
While that field is pending, `edges` can continue delivering under client
demand. As soon as the `foo` target can receive items, the executor gives it
everything fetched so far, including any items beyond its two-item delivery
prefix. New batches go to both active targets together. Once its list is
published, `foo` can deliver from index two, even if `edges` has already
finished. This is `streamWithReplay`.

`targetItemCount` is a **preference across the batch**. Null, the usual stream
request, leaves page sizing to the producer. Gra*fast* can set a finite target
to ask for roughly as many items as it can execute in the next batch. This helps
limit the memory used to buffer items awaiting execution. A producer can return
a larger or smaller page. The per-list minimum still takes precedence. Infinity
means dependent steps need all remaining items before they can run. For a full
read with no per-list item minimum, start with
`{ requiredPrefixLength: 0, targetItemCount: Infinity }` then pass
`{ targetItemCount: Infinity }` to each continuation until completion.

### Presence, progress and exhaustion

An array contributes items in order. Except for a short required prefix, an
empty array leaves that parent open on a non-final page. A first-read `null`
establishes a null list and closes it. A later `null` ends a present list and
preserves its items. A flagged error at a parent index ends that list with a
collection error. Ignore all subsequent entries for an already closed index.

After accepting a page's entries, `next: false` closes every remaining list.
Each read must add at least 1 item to an open list or close at least 1 open
list. A page can therefore close Alice's list while returning an empty array for
Bob's still-open list. Repeating that page would make no progress because
Alice's list is already closed. The initial zero-prefix presence read is exempt.
Once every list is closed, deliver any buffered items without another fetch.

For example, following a presence read that established two present lists and a
third null list:

```ts
const firstTailPage = {
  results: [[alice1, alice2], [], null],
  next: () => ({
    results: [null, [bob1], null],
    next: () => ({ results: [null, [bob2], null], next: false as const }),
  }),
};
```

Alice can complete after her buffered items are delivered. Bob contributes
nothing on the first tail page and receives both his posts before completion.
The third list stays null.

## Scheduling, retention and lifetime

The executor owns the batch-wide GMC returned by a producer invocation. The
operation plan identifies every position that can use it, including buckets that
do not exist yet. The executor tracks which targets for each original parent are
waiting to start, which can receive items, and which have finished or been
skipped. Multiple targets can refer to the same copy of the raw items.

If the only remaining work is a streamed list-item layer, retain the GMC and the
parent inputs needed to build successive item buckets. Once those values, flags
and parent positions have been handed to the stream, the producer's bucket can
be released while paging continues. A page continuation can retain the `batch`
function and `abortSignal` from `ExecutionDetails`. Capturing the entire
`ExecutionDetails` object also retains its bucket.

A reachable `__DataStep` scheduled for `afterFirstPage` or `afterComplete` still
needs a place in its owning bucket to receive its result. Reaching that phase
makes the read eligible. Keep the destination until the executor writes the
values and flags and hands them to the consumers that need them, or until the
selection is skipped. Unrelated entries can be released as their own uses
finish.

- In `streamWithReplay`, keep each parent's prefix while a reachable target
  still awaits its handoff, including a future bucket for the same layer plan.
  If 100 items have arrived when the last target starts with `initialCount: 2`,
  push all 100 to it and drop the executor's replay reference immediately. The
  target can use two for its initial output and project the other 98 in batches.
  This work can still hold references to the items. Item 101 goes to every
  active target once, including if its page was in flight at handoff.
- When execution establishes that a target has finished or is unreachable for a
  parent, release that claim immediately. Drop items retained solely for it and
  exclude it from future distribution. If a whole-list target becomes redundant,
  remaining streams need only their still-reachable items. Other parents and
  uses of the same layer plan keep their claims.
- Only a GMC prepared as `streamOnly` is eligible for an unbounded export.
  Assess this from the execution plan. The same GraphQL document can use
  separate GMCs for nested fields or reuse the enclosing field's GMC, which
  requires replay. The document alone cannot establish a memory bound.
  Eligibility is decided before fetching. A delayed target in `streamWithReplay`
  can require the full result to be retained before handoff. A trusted export
  with 1 streamed list and deferred boundary data has no second item consumer.
  With bounded source pages and bounded projection work, the executor can
  release consumed items throughout a multi-gigabyte export. Two streams
  separated by the entire export can require that much replay storage. Normal
  operations remain subject to application pagination limits. Adding `@stream`
  introduces no special item limit.

### Graceful close and destruction

These guarantees apply to every spec Gra*fast* receives, even after the request
has terminated:

1. If supplied, `onDestroy()` is called exactly once.
2. If supplied, `onPrepare(options)` is called at most once and must return
   successfully before Gra*fast* first calls either `getFirstPage()` or
   `getData(key)`.
3. If supplied, `onClose()` is called exactly once if and only if Gra*fast*
   invoked `onPrepare`. Entering `onPrepare` counts even if it throws. A spec
   that omits `onPrepare` can serve reads and is destroyed without a close call.
4. Once Gra*fast* calls `onClose()`, the only call it can still make is
   `onDestroy()`, if supplied. This rules out further calls to `getData()`,
   `getFirstPage()` and any page's `next()`, including a continuation returned
   by a read that finishes after close.
5. Destruction is terminal. Any `onClose` call precedes `onDestroy`. Once
   destruction begins, Gra*fast* makes no further calls to the spec or its page
   continuations. This also holds when `onDestroy` is absent.

Gra*fast* stops issuing calls once every possible use of the GMC has either made
its last request or been skipped. Exhausting the pages alone is insufficient
while a deferred selection could still request keyed data.

- **Normal completion.** When due, `onClose()` tells the producer it will
  receive no further page or data calls. Any results already requested must
  still be allowed to finish. For example, if `getData("firstItem")` is
  outstanding, preserve its query and client. Once Gra*fast* has received or
  handled the rejection of every outstanding result, it calls the optional
  synchronous `onDestroy()` exactly once. If nothing is pending, destruction can
  follow close immediately. The same ordering applies when the spec omits
  `onClose`.
- **Abandonment.** When the request aborts, delivery ends early, or the GMC has
  no remaining consumers for pending or future work, Gra*fast* calls any
  outstanding `onClose()` due under rule 3, then invokes `onDestroy()` if
  supplied, even if a read is pending. The two callbacks can run in the same
  tick. An exception from `onClose` must still allow destruction to run.
  Gra*fast* observes late rejections and discards late results, including any
  returned continuation. A spec received after request termination goes directly
  to destruction without preparation.
- **Producer-owned work.** `onClose()` signals the start of graceful shutdown.
  Its void return supplies no asynchronous completion signal. Gra*fast* can
  track the promises returned to it. The producer owns any additional cleanup,
  including passing `details.abortSignal` to its data source and cancelling or
  finishing in-flight I/O safely on destruction. A database client still
  executing a query can be released when it is safe to reuse or discard it.
  Materialized results can outlive the GMC.

### When to request keyed data

A producer can give a plan-time scheduling hint for each key. For example,
`dataHint("openingBalance")` can return `"firstItem"` when the first item makes
`getData("openingBalance")` cheap.

```ts
type CollectionDataHint = "immediate" | "firstItem" | "complete";

dataHint?(key: CollectionDataKey<TData>): CollectionDataHint | undefined;
```

`immediate` means cheap on receipt of the GMC. `firstItem` means the read
becomes cheap once every relevant list has supplied its first item or reached a
terminal outcome. `complete`, the default, means cheap after fetching finishes.

The producer's hint recommends when a call will be cheap. The phase returned to
the producer in `onPrepare` is a guarantee. For `any`, the call can occur any
time after preparation, including before `getFirstPage()`. For `afterFirstPage`,
the key becomes eligible as soon as Gra*fast* receives the first page, including
when `getFirstPage()` fulfils asynchronously. For `afterComplete`, wait until
the traversal has ended and no further page can be requested. Neither milestone
requires waiting for client delivery.

First schedule each delivery group's use of the keys. A deferred group waiting
for completion to read `endCursor` can wait until then for its `startCursor`
too. Then take the earliest scheduled use of each key across all groups on the
same GMC and advertise that floor in `onPrepare`.

For example, alongside `nodes @stream`, the selections
`pageInfo { startCursor } ... @defer { pageInfo { alias: startCursor } }` share
the `firstItem` key. The upfront selection schedules it for `afterFirstPage`, so
the first read requests a prefix of at least 1 per list. Both selections use the
result of the same `getData("firstItem")` call. Adding `endCursor` to the
deferred group can delay delivery of the alias while the upfront `startCursor`
remains eligible after the first page.

Similarly, an upfront alias of `endCursor` can require an `any` floor for
`lastItem`. If a cheap separate query is available, the producer can use it to
answer the upfront read.

The scheduler must honour the advertised floor for the GMC's lifetime. For
example, suppose edge projection fails halfway through the stream but a sibling
deferred `endCursor` still needs `lastItem` with an `afterComplete` floor.
Gra*fast* must finish paginating before calling `getData("lastItem")`. The
keyed-data read now drives the traversal. Start it if necessary, or continue
from the outstanding page or continuation. Discard items as they arrive if no
item target needs them. In that case pass `targetItemCount: null` on
continuations so the producer can keep using its usual page size. An infinity
hint could make a producer fetch the entire remaining collection at once for a
key that needs only the final item. A source failure during the drain follows
the usual collection error rules.

Listing a key in `onPrepare` does not itself require a drain. If its selection
is skipped too, or the request is aborted, the executor can abandon the
traversal. Advertise `any` for keys in `noPages` mode, and choose an earlier
floor during preparation if reaching the milestone would depend on the keyed
result itself.

Once called, `getData(key)` must answer or reject without waiting for a future
executor action. It can fetch ahead, buffer items for page delivery or make a
separate data query. Cross-page consistency is best effort and producer-defined.
Consumers replaying an item see the same item the executor originally received.

### Client backpressure and scheduling

After the initial payload, the client pulls from a single result iterator for
the whole operation. A call to `next()` asks for the next publishable payload
from any stream or defer. If results are already queued, return them promptly in
a legal envelope. If none are ready, let independent runnable branches advance
concurrently within the request's capacity. The first publishable result
satisfies the pull. Other work already in flight can finish and enqueue its
results for later pulls. Preserve list order and announce pending work before
publishing results that refer to it.

Schedule work by branch of the execution tree. For example, suppose a list-item
bucket contains 100 posts and each post selects `... @defer { commentCount }`.
Those posts occupy 100 positions in the same parent bucket. As a starting
policy, put the ready positions for that defer layer into a single child bucket
so its steps can compute the counts in a batch. If more positions in that parent
bucket become ready for the same defer layer, let the running batch finish
before starting the next. Independent branches can use available capacity while
the count lookup waits on I/O. The useful degree of sibling concurrency needs
measurement.

Bound work in flight and completed results awaiting delivery across the request.
Leave room for work already admitted to enqueue its results. Resume admitting
work as the client frees capacity, even with other results queued.

Start with a capacity of 4 per result iterator. Count each executing defer
bucket, each streamed batch and each queued payload towards that capacity. Wait
for collection milestones or active replay peers before taking a slot. Release
the slot after publishing the batch's own contributions so descendants can use
it. This bounds independent page reads and sibling I/O while preserving batching
across positions of the same layer. Work already admitted can publish several
branch results before its slot becomes available again.

Starting a deferred whole-list read reserves execution capacity but needs no
room in the payload queue. It fetches into the shared reader. The deferred
bucket reserves room for its result when it starts projection. A full queue can
delay that projection while the collection continues fetching.

Data dependencies determine when a bucket **can** run. Gra*fast* can also
schedule it for a cheaper time. For example, a deferred `pageInfo` bucket can
have all its inputs, yet calling `getData("lastItem")` now could force the
producer to fetch and retain the whole collection. With an `afterComplete`
floor, wake that bucket when the sibling GMC finishes fetching or terminates. It
occupies no execution slot while waiting. Its other fields also wait. Once the
terminal page arrives, the defer can publish even if the last streamed item is
still awaiting projection. A defer that can open a reader or start a full-list
read of that GMC must remain runnable. If the bucket itself is needed to reach
that milestone, account for the earlier call when assigning the key's floor
before preparation. Once the bucket's output is ready, enqueue it alongside
stream results. The `streamAndMaterialize` source still drains eagerly for its
whole-list target even while the client is paused. The scheduler can bound how
far stream projection and publication run ahead of delivery independently of
that fetch.

### Item buckets and nested work

Gra*fast* executes list items breadth-first across parents. Execute all items
due in the initial payload together. For a subsequent streamed item bucket,
target 1,000 ready items in total. In parent-index order take as many buffered
items as fit, skipping parents without ready items. With 750 ready for each of
two parents, the first bucket takes 750 and 250. The next can start with the
second parent's remaining 500. A ready slice can run immediately. Compatible
aliases share these item positions.

The target applies to streamed tails. An ordinary nested list executes all its
items together: 1,000 streamed posts each with 20 ordinary comments yield a
20,000-item comments bucket. A nested streamed list gets its own tail target.

The executor applies the target when it populates a streamed list-item bucket,
including from a fully materialized array. For example, in
`nodes { id } edges @stream { cursor node { expensiveField } }`, the nodes layer
executes across all 10,000 items for the initial payload. With the default
initial count, edge-only work begins with the first tail batch. Only that
batch's items reach the cursor and `expensiveField` steps, so delivering the
first edges can precede executing those steps for later batches.

In `nodes { id } edges { ... @defer { cursor node { expensiveField } } }`, the
edges list is unstreamed. All 10,000 edge positions belong in the initial
payload. Their deferred fields can execute together in a child bucket across the
ready positions, subject to the request's scheduling and backpressure.

An output plan runs synchronously and recursively. Its execution phase must
provide everything it will visit, including ordinary list-item buckets, the
applicable polymorphic branches, and the inputs for announcing nested work. The
phase can publish its output while a nested defer or stream tail is still
pending. When streams share item positions but need independent publication, use
a shared `listItem` layer with a `streamBranch` child for each independently
scheduled stream. A `streamBranch` (`LayerPlanReasonStreamBranch`) preserves its
parent's item positions and contains the steps for its stream. Run its output
plan when that branch's same-phase subtree completes. This requires no per-step
checks of output readiness. A single projection can run directly on the item
layer.

Plan the list field in its enclosing layer, where its parent inputs are
available. Record `@stream` delivery demand on the list field's output plan. The
`listItem` layer introduces `__ItemStep`. Start planning each independently
scheduled stream's item selection in its own `streamBranch`, using that shared
item step. For example, in `a: posts @stream { author { id } }`, plan `posts` in
the enclosing layer and start planning `author { id }` in the branch when `a`
shares its item layer with another stream. Hoisting through a `streamBranch`
preserves the item's identity because the branch and its parent have the same
item positions. For example, if both aliases select the same author lookup for a
post, the lookups can hoist into `listItem`, deduplicate and execute once per
item batch. A lookup that depends on the post must stay at or below the layer
that introduces it. The branches keep their own output plans and pending IDs
when their lookup steps deduplicate.

Push work used by only 1 branch back into that branch wherever its dependencies
allow. Include uses by output plans and descendant layers when determining
placement. Preserve side-effect ordering, type conditions and defer timing. In
particular, work used only by a delayed branch must not start early just because
its inputs are available. Test placement with an author lookup used by both
aliases and a score calculated from that author in only the delayed alias. The
lookup should execute once per item batch. Reading the author ID should be able
to finish while the score is pending. The same test should hold when the score
is reached through an ordinary child list. Also check a branch-exclusive
asynchronous lookup whose inputs are unary, such as the unit used to display the
score. Moving it above the streamed list could delay the initial payload even
with an empty prefix. A `streamBranch` preserves the positions of its parent, so
pushing that lookup into the branch preserves its unary execution.

Finish the nested execution spawned by a streamed item batch before admitting
the next batch for that stream. This includes nested streams and defers,
recursively, even when the next items are already in a materialized array. The
initial prefix counts as a batch: publish it immediately, then finish the work
its items scheduled before starting the tail. A nested stream finishes its own
prefix and tail under the same rule. For `streamOnly` and `streamWithReplay`,
check all active targets before invoking the current page's `next`. Each must
finish execution for all items it has received, including replayed items and
their descendants. If a target starts during an in-flight read, distribute the
returned page once to every active target and apply the check before starting
another read. A large page can feed several item buckets. A ready patch can be
published immediately. Execution is complete once the work has finished or been
skipped and its results have been handed to the publisher.

If a nested stream reads the very GMC its ancestor is streaming, use
`streamWithReplay`. The ancestor still waits for its nested execution to finish.
Suspend its participation in the page barrier so that the nested stream can
request the next shared page under client backpressure. Other active targets
still participate. When the nested streams finish, the ancestor catches up from
replay. Each source continuation runs at most once, even if the nested stream
reaches the end before its ancestor resumes.

The same rule applies across GMCs if the active waits form a cycle. For example,
each streamed team lists the directory's people and each streamed person lists
the directory's teams. If the plan shares both directory GMCs, a team can be
waiting for people while a person waits for teams. Suspend the target whose wait
would close that cycle. Both GMCs continue their original traversals. An
unrelated slow branch still participates in its usual barrier.

The scope of this rule is the active item subtree. An unrelated stream can
advance while an item's deferred field waits on I/O. A sibling `pageInfo`
scheduled for source completion, or a delayed replay target awaiting its
handoff, can still start later. Neither holds the current page open. For
`streamAndMaterialize`, the whole-list target drives its eager fetch while
stream projection remains bounded. Initial payload latency takes priority over
starting nested work.

## GraphQL planning and delivery

The wire contract is the [incremental delivery draft (#1110)][incremental-spec],
with [GraphQL.js v17][v17] as the reference. The initial result carries the
available data and announces pending work. Subsequent results correlate data,
items, errors and completions with pending IDs. Independent branches can publish
in any order permitted by the draft. For a stable source, composing the result
of a successful operation must yield the data obtained by removing its `@stream`
and `@defer` directives.

Plan each shared response key once and preserve the delivery scope of its
subfields. For example:

```graphql
{
  posts {
    id
  }
  ... @defer(label: "counts") {
    posts {
      commentCount
    }
  }
}
```

Fetch the posts and project their IDs up front. A deferred bucket computes the
counts across those posts. Its output plans contribute at
`subPath: ["posts", i]` under the same root pending ID. The posts and their IDs
are delivered once. Steps needed only to compute `commentCount` run in the
deferred bucket, even if they are synchronous. The initial payload needs only
the posts and their IDs. Unrelated defers can still share common input steps.

Collect selections per concrete object type before assigning them to defer
layers. Merge compatible stream demands before planning list-item layers. If 2
independently scheduled defer groups select fields on the same abstract type,
keep their polymorphic work in separate buckets so each group can run when its
own inputs are ready.

Adding `@stream` to both occurrences of `posts` above would fail the draft's
`HasNoOverlappingStreams` validation rule, even with distinct labels. To stream
both selections, give the deferred field its own response key:

```graphql
{
  posts @stream(label: "ids", initialCount: 1) {
    id
  }
  ... @defer(label: "counts") {
    countsByPost: posts @stream(label: "countItems", initialCount: 1) {
      commentCount
    }
  }
}
```

With 2 posts, the initial payload supplies `posts[0].id`. Its `pending` entries
announce `ids` at `["posts"]` and `counts` at the root (`[]`). The payload
delivering `counts` supplies `countsByPost[0].commentCount`, announces
`countItems` at `["countsByPost"]` with a fresh pending ID, and completes
`counts`. Each stream appends subsequent items to its own list and completes
under its own ID.

For this example, the GMC feeds a single list-item layer. Its `__ItemStep`
supplies both `streamBranch` children. Work common to the projections can run
there once per batch when its inputs and execution timing permit. Keep work
needed only for `countsByPost`, including `commentCount`, in its child so it
cannot delay `posts`. Each active child can publish when its own phase
completes, even while its sibling is running.

The item layer supplies the parent positions for the `countsByPost` branch. The
defer controls when that branch can start for each parent. Record this
scheduling dependency in the plan. The branch can begin as soon as its defer
runs and supplies the inputs it needs. Its prefix is itself part of the deferred
payload. Waiting for that payload to be published would deadlock.

Before the defer starts, run the shared layer and the `posts` child. Each
execution of `listItem` produces a separate bucket. While that bucket is live,
append a `BucketInputs` entry to the delayed `streamBranch`'s queue. Use the
branch's planned copy list and map each saved position to its parent list and
absolute item index. Identify the parent by its position before the delivery
groups diverge. A unary GMC can supply the same list to several parents whose
other inputs differ. Each parent therefore needs its own replay position. Either
delivery group can encounter an item first, including when the deferred prefix
is larger. Share the in-flight calculation in that case. A saved input that
refers to a nested GMC keeps it alive until the branch takes ownership or the
target is skipped. Keep the item mapping with the execution values for its
source batch. Retain unary values by reference. If the branch takes the entire
batch in order, it can reuse both the position mapping and the required batch
execution values. When copying selected positions, assign each destination index
once. In the same pass, use that index for the mapping, polymorphic path and
every copied value and flag. Preserve the original parent and absolute item
index even when the destination indexes change. Only the mapping needed by the
delayed branch survives the handoff. When a parent skips the branch, release
both the computed inputs and the source items held for replay at that position.
This includes items fetched before the skip. Keep the other parents' entries
when modifying a cached page, and leave producer-owned arrays intact.

For example, if 3 listItem buckets (all for the same listItem layer plan) finish
before the defer starts, the delayed branch has 3 `BucketInputs` entries. At
activation, process them in order. For each entry, add the defer's inputs by
parent position and populate an ordinary branch bucket for execution. Install
the saved execution values directly when the positions still match. If
activation skips or remaps positions, apply the same copy rule to the saved
mapping and values. Each batch can be released separately. Its output plan
assembles the requested prefix for each list, even if that prefix spans batches.
Transfer the backlog at activation and bound its execution as for live items.
Release each batch as its uses finish, or drop the inputs for a skipped target.
This preserves shared work across replay without constructing a parent bucket
spanning all 3 batches. Once caught up, both children consume each new shared
batch. If a source page feeds several execution batches, each active branch
finishes its nested work before the next shared batch starts. A branch already
waiting for the next source page has finished its share of the current page.
Branches catching up from shorter prefixes can therefore finish their remaining
batches. Only then can the GMC advance.

If `countsByPost` instead selects the unstreamed list, the mode is
`streamAndMaterialize`. Use a streamed list-item layer for `posts` and an
ordinary list-item layer inside the defer for `countsByPost`. The latter takes
its positions from the completed arrays. The GMC traversal still runs once.

A defer declared inside an item selection has a distinct pending ID per parent,
including later streamed items.

Sibling deferred fragments can share a list or object. The first successful
fragment that needs its shape publishes it once. Gather each fragment's
contributions across paths. If the output plan's error policy propagates an
error to the fragment boundary, discard that fragment's partial output and
complete its ID with errors. Announce nested pending work relative to its
parent. Several ready results can share an envelope. Subsequent payloads carry
ordinary data objects even when the initial payload is directly serialized to
JSON. Count an ID as completed when its completion notice is published. Send the
final `hasNext: false` once all pending work is accounted for.

### Failures and validation

- A failure of `getFirstPage()` is terminal for the GMC's item targets. If a
  page read throws or rejects, every list open at the start of that read fails.
  Previously closed lists keep their results. A `flagError(error)` at a single
  parent index affects that list alone. Retain the error's position for late
  consumers.
- A whole-list target receives a collection error if fetching its list fails. A
  stream can deliver previously fetched items before reaching the same failure.
  A collection failure on a pending stream produces a `completed` entry with its
  ID and `errors`, and contributes no `items` for the failure. Attribute the
  error to the list's response path.
- Execution preserves an item error at its absolute list index and continues
  executing sibling items and fields. Only the output plan interprets GraphQL
  result nullability. Under the baseline `onError: "NULL"` policy, a null at a
  non-null response position yields a null and an error at that path. Sibling
  results remain available for delivery. Execution does no cancellation on
  account of a non-null violation.
- The output plan attributes item and scalar serialization errors to their
  response paths. An item delivered as null can carry its error in the same
  items patch. If the applicable output policy propagates an error to a pending
  stream's boundary, the publisher reports it on that stream's completion.
- A data-key result can carry a flagged error per parent. If `getData` throws or
  rejects, all parents for that key receive the error. Data requests can still
  arrive after a page failure. Return known boundaries and errors for boundaries
  that can no longer be obtained.
- Validate the types of directive arguments used in planning and execution,
  including when document validation is skipped. An invalid `if` or
  `initialCount` type is a planning error. Enforce non-null arguments and
  recheck applicable variable constraints when reusing a plan. Attribute a
  negative stream count to its own selection so a valid alias can continue.

### Grafserv error masking

Mask every error at the Grafserv boundary, including ordinary and initial
`errors`, patch errors and pending-ID completion errors. Preserve paths, IDs and
intentionally public information from the configured masker. Use copy-on-write
for payloads, entry arrays and entries containing errors. Keep error-free
results and unaffected subtrees reusable by other consumers.

A failure escaping a result iterator must reach the transport as a masked
failure. Cover synchronous throws and rejections from `next()`, `return()` and
`throw()`, and mask any payloads those methods return. A subscription source
failing after startup is a distinct protocol decision. Preserve the subscription
executor's error channel and mask it at the transport boundary. [GraphQL
proposal #1127][source-errors] would report such a source failure in a final
errors payload. A transport disconnect can end delivery without a final GraphQL
payload.

## PostgreSQL collections

`PgStmtBaseStep` inherits from `MaterializableCollectionStep`, so both
`PgSelectStep` and `PgUnionAllStep` yield a GMC for ordinary and incremental
execution. PostgreSQL item selections retain their type-specific planning
behaviour. At plan time, `$pgSelect.setMeta(key, value)` sets an initial value
and `$pgSelect.getMetaRaw(key)` reads it directly. At execution time, the query
builder starts with a shallow copy of the plan-time metadata.
`queryBuilder.setMeta(key, value)` can add or override a key in that copy, and
`queryBuilder.getMetaRaw(key)` reads its current value. `$pgSelect.getMeta(key)`
returns a step at plan time that yields the final value for that execution. The
keyed helper uses `super.getMeta()` to select the whole synchronous GMC metadata
object, then looks up the key in the query-builder namespace. For example, with
the internal namespace named `m`, the following paths can coexist:

```ts
gmc.meta.m.cursorDetails; // Caller value, including any query-builder override
gmc.meta.cursorDetails; // PostgreSQL descriptor requested by cursorForItem()
```

The property name `m` is internal to `@dataplan/pg`.

`PgUnionAllStep` supplies a GMC that materializes the requested union page for
each parent. It executes the batched query once, applies each parent's
pagination bounds and ordering, and shares the result between page and
keyed-data reads. Its first GMC page is terminal (`next: false`) with 1 entry
per input. Cursor construction, page flags and per-parent errors retain their
connection semantics. Gra*fast* can execute and deliver streamed items in
bounded batches once the query returns. The requested pages must fit in memory.
The same GMC interface also permits a producer to fetch the union in successive
SQL queries.

`PgSelectStep` can also fetch incrementally from PostgreSQL. `@dataplan/pg` owns
the SQL, pagination strategy and client lifetime. Each page fetch releases its
client or transaction after its database work. A paused consumer can leave a
stream open while another request uses the only client in the pool.

### Choosing a continuation order

A forward keyset needs a total order within each parent's result. During
introspection, `PgTablesPlugin` derives `PgResourceUnique` entries from primary
and unique constraints on attributes. A partial unique index guarantees
uniqueness only among rows satisfying its predicate. Exclude such indexes from
resource-wide uniqueness wherever index metadata is used.

Use `PgResourceUnique.isIdentifier` to indicate that the key identifies a row
even when comparing nulls as equal. A primary key qualifies. So does a unique
with a column-level non-null guarantee on every key attribute, or a unique whose
backing index has `pg_index.indnullsnotdistinct` on PostgreSQL 15+. Compute this
property when gathering the resource so order plugins and the query builder use
the same decision. A nullable identifier still needs null-aware cursor
comparisons.

Codec attribute `notNull` combines column and domain declarations. PostgreSQL
permits a stored null in a column of a non-null domain when the inserted value
already has the domain type, for example from an empty scalar subquery. A
default unique can then contain duplicate nulls. Require a column-level
guarantee or nulls not distinct when inferring an identifier for this case. See
the
[PostgreSQL domain notes](https://www.postgresql.org/docs/current/sql-createdomain.html#SQL-CREATEDOMAIN-NOTES).

`getIdentifierUnique(resource)` memoizes the preferred key from
`resource.uniques`. A primary key takes precedence, then an explicit identifier,
then an inferred identifier. The non-strict lookup can also return the first
other unique to preserve a default ordering. That fallback alone cannot justify
keyset pagination. A plugin can set `isIdentifier` explicitly. Applications must
ensure that keys declared through smart tags hold, including for nulls, and that
inherited keys hold across all tables included in the query.

For orders inferred from database metadata, including built-in order plugins
that call `setOrderIsUnique()`, use these rules:

1. Find resource uniques whose **entire key** occurs as unmodified ordering
   attributes with compatible comparison semantics. A transformation of an
   attribute does not establish ordering by the underlying attribute.
2. Keep the order if any matching key is an identifier. A nullable composite
   unique with default semantics can admit repeated tuples even when only 1
   component is null.
3. Otherwise append the missing attributes of the primary key, in key order.
   With no primary key, choose a deterministic identifier and append its missing
   attributes. Keep the requested ordering first.
4. If no key establishes a total order over the **actual result**, materialize
   the requested page inside the GMC. Check the scope of a constraint when a
   query replaces the resource's FROM expression or multiplies rows in a join. A
   reconstructed single resource row preserves its identifiers. Built-in order
   plugins call `setOrderIsUnique("resource")` for a guarantee derived from that
   resource. A custom plan calling `setOrderIsUnique()` explicitly guarantees
   uniqueness across its final result.

Distinguish the internal SQL resume tuple from the public GraphQL cursor.
Streamed and ordinary requests with the same ordering must emit and accept the
same cursors, including any tie-breaker needed to identify the boundary. The
[versioning policy](./postgraphile/website/postgraphile/versioning-policy.md#exception-pagination-cursors)
allows even patch releases to invalidate previously issued cursors. Validate
against the current ordering and digest.

When a declared unique cannot identify rows and the result must materialize,
positional cursors refer to the ordinal in the ordered result. Ordering among
tied rows across requests remains best effort. Resources with no declared unique
retain their existing public cursor rules.

### Fetching a page

Fetch the required prefix for each parent and resume from its last ordering
tuple. Use the null-aware comparisons of ordinary `after` cursor pagination,
including for custom orders. Apply the original offset once. Honour a required
prefix larger than the usual source page size. Apply each parent's pagination
bounds and fetch a lookahead row when needed for `hasNextPage`; exclude it from
visible items. A zero-prefix read can establish presence without fetching rows.
When `targetItemCount` is null, the first SQL page targets 10,000 rows across
the execution batch and later pages target 50,000. Tests can override these
targets with `DATAPLAN_PG_FIRST_PAGE_ROWS` and
`DATAPLAN_PG_CONTINUATION_PAGE_ROWS`. The independent streamed item bucket
target can be overridden with `GRAFAST_STREAM_BATCH_TARGET`. A finite target
supplies the requested batch total. For continuation reads, divide that total by
the batch size and round up to obtain the per-parent limit. With `Infinity`,
fetch all remaining rows within each parent's pagination bounds, omitting the
SQL page limit when there is no remaining bound. A presence-only read leaves the
first SQL page outstanding.

Combine the connection bounds and the SQL read size in the ordered select for
each parent. The first item read starts at the user-requested offset. Later
reads seek past the saved ordering tuple. Omit the offset clause when the
resulting offset is zero.

For example, suppose each author streams `posts(first: 3)` and needs
`hasNextPage` in the initial payload. A batched probe can answer the flag for
each author before the item traversal reaches the boundary. Inside the lateral
subquery for each author, apply that connection's filters, order and cursor
bounds. Use a limit of 1 and a single offset equal to the user offset plus 3.
With a user offset of zero, a fourth post for Alice gives Alice `true`. If Bob
has exactly 3 posts, the probe returns no row for Bob and his flag is `false`.
The enclosing query collects the matches across authors. The probe can scan the
first 3 posts per author in PostgreSQL and leaves each traversal's position
untouched. Reuse a known lookahead when available.

Ordinary reads must avoid continuation-only wrappers, duplicate ordering
selections and work to encode resume keys.

For a non-unique order, backward pagination or another shape that cannot safely
resume, materialize the requested lists **inside the GMC** and return a final
page with `next: false`. Gra*fast* can still distribute that page in bounded
item batches. Mutations execute once. Inlined and mutation rows can supply their
materialized values to every target.

When a child select is inlined as a join or subquery, the parent statement
fetches the child rows. `PgInlineCollectionStep` extends
`MaterializableCollectionStep` and wraps those already-fetched values. Its spec
exposes the child's cursor and group metadata, derives keyed data such as page
flags from each parent's child result, and returns the child lists in a single
terminal page aligned to the child execution batch. For example,
`{ results: [null, [], [child]], next: false }` represents a null list, an empty
list and a singleton list in a single synchronous read. This wrapper can opt
into `isSyncAndSafe` so its plan diagram shows that only the parent does the
database work. Use this strategy only where materializing the child in the
parent query is acceptable.

The connection can depend on synchronous meta so pagination errors reach the
connection field. Edge projections can use the cursor descriptor in that meta
alongside their item tuples. Named collection data supplies page info:

- `firstItem` supplies the first visible row. `PgCursorStep` uses that row and
  the cursor descriptor to build `startCursor`. The key has the `firstItem`
  hint. Track the first row per parent, distinguishing unknown, empty, null and
  failed lists. Either the first page request or an upfront data request can
  initiate the prefix fetch using `maxPrefixLength`. Reuse an in-flight or
  completed read that satisfies the actual prefix. Retain any surplus visible
  rows for delivery and extend a smaller prefix from the saved key when needed.
  Resume after the last visible row delivered or buffered. A lookahead used
  solely to establish a page flag never becomes the resume boundary. If a data
  read needs first rows still unknown, fetch them for the unresolved parents in
  a single bounded query.
- `lastItem` supplies the last visible row. `PgCursorStep` uses that row and the
  cursor descriptor to build `endCursor`. The key has the `complete` hint. Keep
  the most recent visible row per parent. It becomes authoritative when that
  list ends. An urgent data request can finish the bounded collection before the
  initial response. Coordinate with any in-flight read and buffer rows still
  needed for page delivery. With `mode: "noPages"`, the producer can discard
  intermediate rows.
- Page flags can use the traversal's lookahead or an independent query. Share
  completed boundary values, in-flight reads and errors across aliases.
  Replaying rows preserves their boundary data even if later database statements
  observe concurrent changes.

Check the abort signal before submitting work and after a database read. Observe
late failures and release the client when that statement finishes. Gra*fast*
manages the rows it retains; the producer owns its internal buffers.

## Release compatibility and performance

Target an upgrade within PostGraphile's current major version. Review public
runtime exports, step and connection helpers, plugin hooks, subscription
handlers and exported schemas against upstream `next`. Run representative
existing plans, handlers and exported schemas through ordinary entry points.
Document unavoidable runtime changes with a migration. Changes to the
experimental incremental protocol are permitted. PostGraphile's versioning
policy also permits TypeScript changes in patch releases. Preserve existing
signatures wherever possible.

The collection producer API, including its types, `IterableStep` and
`iterable()`, is experimental and can change as we refine it. The selection
steps and `SinglePageCollection` are internal.

Use these migration paths for the experimental APIs:

- Custom incremental list producers extend `MaterializableCollectionStep` and
  return a spec from `execute()`. Move the first fetch to `getFirstPage()` and
  return a continuation for later fetches. This replaces the per-entry stream
  option, `cloneStreams` and the PostgreSQL `executeStream()` cursor API.
  Gra*fast* owns sharing, backpressure and disposal. Remove distributor tuning
  settings from the preset.
- Plan resolvers that only need to detect a streamed field can use
  `isCurrentFieldStreamed()`. A custom connection handler can implement
  `setMightStream()` to influence planning. The GMC receives the delivery mode
  and prefix ceiling through `onPrepare()`.
- Ordinary steps can yield arrays. Existing list and connection positions
  collect legacy iterables, with a deprecation warning. Use `iterable($source)`
  for an explicit adapter. Subscription event sources keep their async iterable
  interface. Existing PostgreSQL plans can select rows through `.items()` and
  caller metadata through `.getMeta(key)`.
- Incremental transport consumers must handle pending IDs, incremental entries
  and completions. Ordinary GraphQL responses retain their data and errors
  format. Regenerate exported schemas to capture inferred SQL identifier
  guarantees where relevant.

Review ordinary query plans and SQL snapshots against `next`. Justify additional
steps, execution phases, allocations, selected columns, SQL wrappers and
statements by the correctness requirement or shared GMC operation they serve.
For an ordinary operation, a terminal collection can project its rows and keyed
data from a single materialized batch. Meta is available before a lazy read
starts. Reuse the batch for every projection, including concurrent requests for
rows and data. An inlined SQL collection can supply the batch directly. Only a
source with no lifecycle hooks and the built-in terminal page and data methods
can bypass reader registration. Keep the full execution path for incremental
operations, subscriptions and sources with custom lifecycle work.

Queue mandatory ordinary PostgreSQL reads together. An ordinary rows selection
under a native connection whose sole dependency is the producer's synchronous
meta can join its siblings in the producer's phase. A deferred or conditional
selection must still be able to skip its read. Remove incidental changes.
Distinguish reordered independent statements and renumbered aliases from added
database work.

Benchmark ordinary operations against `main` before shipping. Record both commit
IDs, runtime and database versions, fixture size, concurrency and sample
dispersion. Use the same queries and data for cold planning, warmed cached
execution and ordinary request throughput. Count SQL statements and measure
allocation volume and post-GC retained heap separately. Include flat lists,
nested connections and a connection selecting only page info. Investigate
ordinary-path regressions before release. See the
[ordinary query benchmark](./postgraphile/postgraphile/__tests__/streaming/README.md#ordinary-query-benchmark).

## Acceptance criteria

- Honour the configured validation rules. When planning without validation,
  reject `@stream` on a selected root mutation or subscription field before
  execution, including `@stream(if: false)`. Ignore skipped fields. Collect root
  mutation fields eagerly even when a fragment around either or both fields has
  `@defer`. Test nested incremental delivery within subscription events
  independently of validation.
- Execute a mutation with two top-level fields. In the first field's payload,
  stream a list and gate a nested defer on its last item. Record entry into the
  second field's first execution step. Keep pulling results and verify that the
  second field has not started while the defer is pending, even after the first
  field's initial payload and final list item are available. Release the gate
  and assert that all incremental work for the first field completes before the
  second field starts. The operation's initial payload includes the upfront
  selections of both fields. Collect the fields after applying `@skip` and
  `@include` and merging repeated response keys. Include each earlier field in
  full in the initial payload. Its item and deferred selections run as ordinary
  work, and its output plan captures the field value and its errors before the
  next mutation can change the data. Once the field has been projected, its
  execution bucket can be released while the next field runs. A GMC supplying an
  earlier list receives `materializeOnly` during preparation. Selections inside
  the final field retain their delivery behaviour. This keeps the initial result
  in response-key order and avoids queueing patches before they can be
  published.
- For the subscription executor, queue 2 events on the same subscription. Stream
  a list from the first event and hold a nested defer open on its final item.
  With the second event available and the client still pulling, verify that its
  first execution step has not run. Release the defer and check that all
  incremental work for the first event completes before execution begins for the
  second event.
- Exercise GMC selections through at least two nested abstract types. Mix
  concrete types at both levels in the same result and give each parent
  distinguishable items and keyed data. Run the same operation with a producer
  step shared across concrete types, then with a separate producer step per
  type. Stream the items and defer a keyed-data selection. Check that every item
  and keyed value reaches its original parent and response path as buckets split
  and combine. Consumers of the same GMC invocation must share its traversal;
  separate invocations must keep their items and data isolated. Compare the
  composed result with ordinary execution in both configurations.
- Compare valid operations with GraphQL.js v17 under matching output error
  policies. Match pending work by path and label, then track its ID through
  patches and completion. Cover overlapping unstreamed selections and a defer
  contributing at several paths. Compare composed data and errors while
  permitting valid differences in batching and publication order.
- Under `onError: "NULL"`, return null at a non-null field inside a streamed
  item. Check its error path and absolute item index, and verify that sibling
  fields and later items execute and can publish. Separately, reject a page
  continuation: each affected pending stream completes with errors and no items
  for that failure. A keyed-data read can still return a known boundary.
- Exercise the labelled `posts` and `countsByPost` example above. Check that the
  deferred fragment introduces the nested stream in the payload containing its
  prefix. Match pending IDs by label and path, then verify that each stream
  appends and completes under its own ID. For a batch after replay, hold the
  `commentCount` step open and verify that the IDs for that batch can publish
  from the same source read. In a multi-parent variant, delay activation of the
  deferred `streamBranch` across several `listItem` buckets with uneven
  contributions from different parents. Use a value computed in the shared layer
  and an input supplied by the defer. Replay the `BucketInputs` in order.
  Include a parent skipped at activation and check that the surviving values,
  flags and polymorphic paths still map to the correct parent and absolute item
  index. The branch must reuse the shared computation and execute its own steps
  only once per retained item. Include an ordinary list of abstract items in the
  upfront projection and verify its concrete fields are ready when it publishes.
  With the v17 validation rules enabled, removing the field alias must cause a
  validation error before execution.
- Exercise an ordinary list step yielding an array with a pending item promise,
  with and without `@stream`. Both executions must finish the array before the
  initial payload, including with `initialCount: 0`. Exercise legacy synchronous
  and async iterables as list fields and as inputs to a generic connection.
  Verify full materialization, shared consumption and a deprecation warning on
  first use per step. An iterable object in an object position keeps its
  identity.
- Exercise both an explicit `iterable($source)` and an emulated list resolver
  returning the same kind of gated async generator. With
  `@stream(initialCount: 1)`, verify that the first item is delivered while the
  second is gated. Without streaming, verify that completion waits for both. Mix
  arrays, synchronous iterables, async iterables and null lists across parents
  in the same batch. Exercise an iterator failure for a parent while another
  parent's list succeeds.
- Abort with a source `next()` still pending. Verify that delivery ends before
  releasing the read, then exercise both a late item and a late rejection. Check
  that every open iterator with a `return()` method receives exactly 1 call,
  even if another iterator's cleanup throws or rejects. An exhausted iterator
  receives no call, and every cleanup rejection is observed.
- For an emulated `[[Int]]` field without `@stream`, return a synchronous
  iterable whose entries are async iterables. Verify that both list levels use
  the adapter and the response contains the complete nested arrays in order.
- Use a producer that fails on a second `getFirstPage()` call, a concurrent page
  read or repeat use of a page's continuation. Return the same function on
  successive pages to check that each page can advance once. Use a regular
  function for the continuation that fails if it receives the page as its
  receiver. Exercise all five modes, including zero page reads for `noPages`.
  Cover skipped items, shared aliases, deferred streams starting after
  exhaustion, repeated bucket uses, and runtime directive conditions. Gate reads
  and projections to check initial latency, backpressure, early publication and
  independent full-list fetching.
- Gate a stream read and an independent defer. With 1 client pull pending,
  release either gate and verify its result is delivered while the other stays
  blocked. Let the second finish between pulls and check that the next pull can
  return its queued result immediately. Pause pulls to check that incremental
  execution stays within the request's execution and output queue limits.
- For both `streamOnly` and `streamWithReplay`, gate a defer inside a nested
  stream. Check that an unrelated stream can publish while the gate is closed
  and that the parent GMC receives no further page request. Release the gate and
  check that the parent can resume under client demand. Include a source page
  large enough to feed multiple item buckets.
- Share a fully materialized source between ordinary nodes and streamed edges.
  With a zero initial count, check that the initial payload has every node and
  no edges. Record which items reach an edge-only step. Verify that the first
  edge patch can publish while a nested defer in that batch is gated, and no
  item from the next batch reaches the step until the gate opens. Compare with
  an unstreamed edges list whose edge fields are all deferred.
- Defer `pageInfo { endCursor }` beside streamed items. Give `lastItem` the
  `complete` hint and verify its advertised floor is `afterComplete`. Hold the
  final item projection open after source completion. The deferred bucket can
  read `lastItem` and publish while that projection is still pending.
- For `streamAndMaterialize`, stream edges and defer unstreamed nodes. Check
  that the initial payload needs only the prefix. Pause client pulls after that
  payload and verify the deferred whole-list target drives the same traversal to
  completion. Resume pulls and check both projections against ordinary
  execution. Edge-only steps must still execute in bounded batches.
- Stream nodes with a zero initial count and defer `startCursor` and `endCursor`
  together. Check that both keys have an `afterComplete` floor, both prefix
  lengths are 0 and neither read starts before source completion. Repeat with a
  separately deferred `startCursor` alias eligible after the first page. Check
  for a prefix of 1 and an `afterFirstPage` floor for its shared key, while
  `endCursor` still waits for completion.
- Select an upfront `startCursor` alongside streamed nodes and a deferred
  `startCursor` alias. Gate the tail page and verify the initial payload
  contains the cursor. Both selections must share a single `firstItem` read
  scheduled for `afterFirstPage`.
- End the only item stream early while a sibling still needs an `afterComplete`
  key. Check that Gra*fast* drains the same traversal without projecting
  discarded items and calls `getData` only after the final page. Repeat with the
  key skipped too and check that no further page is requested when no other
  consumer needs items or keyed data.
- Gate a slow field beside a deferred stream with an initial count of two. Give
  the upfront alias an initial count of zero. Check that preparation advertises
  `maxPrefixLength: 2` and the first read requests `requiredPrefixLength: 2`
  while both streams are reachable. The upfront lists are initially empty.
  Include a parent with 1 item and a parent with a long tail. The defer must
  have its prefix available before any tail read. Let the upfront stream finish
  while the slow field is pending. Check that the deferred payload includes its
  prefix and the slow field and its stream delivers each remaining item once. In
  a separate run, skip the deferred target after preparation but before the
  first read. A smaller required prefix is valid and the advertised mode stays
  the same.
- Check the mode received by `onPrepare` for lockstep aliases, an independently
  deferred stream, a deferred whole list and a data-only selection. Have a
  large-export producer accept only `streamOnly`. Verify it rejects replay or
  materialization before fetching and is destroyed once.
- For the same `streamOnly` export, check the advertised floor for a deferred
  `endCursor`, an upfront `endCursor`, and both aliases together. An export
  producer requiring `afterComplete` for `lastItem` can reject an earlier floor
  in `onPrepare`, before any page or data read. Check a data-only operation
  separately. Expect `noPages`, a zero prefix ceiling, an `any` floor for every
  reachable key and no call to `getFirstPage()`. For a deferred key with an
  `afterFirstPage` floor and a stream with `initialCount: 0`, check that the
  first read requests 1 item per list, the key waits while that read is pending,
  and no continuation is needed to make it eligible.
- Exercise a spec that supplies only `getFirstPage()`. Check that items are
  delivered and that metadata and requested keyed data yield `undefined` for
  every parent.
- Start the last delayed target while a page read is pending. Verify that it
  receives the entire retained prefix once and the executor drops its replay
  reference before the target finishes projection. Complete the pending read and
  check that each active target receives the new items once in order. Gate a
  nested defer on a replayed item and another on the original stream. Under
  continued client demand, release either gate first and verify that the GMC
  receives its next read only after both gates have opened and the nested work
  has completed.
- Check uneven pages, prefixes larger than the item-bucket target, surplus
  items, null and empty lists, early closure, per-parent errors, rejected reads,
  and the progress rule. Closing an open list counts as progress even when a
  sibling stays open and contributes no items. Repeating the closure alone fails
  the progress check. Allow a zero-prefix first read to report presence alone.
  Verify late consumers see the same sequence and terminal outcome.
- Exercise urgent and deferred PostgreSQL cursor reads with zero and positive
  initial counts. For a producer-level check, prepare the same prefix demand and
  permit `getData("firstItem")` at `any`. Call it before the first page read and
  repeat in the opposite order. Either call can start the prefix fetch and both
  can use its rows. At the GraphQL boundary, swap the order of the nodes and
  page-info selections and check that `PgCursorStep` builds the same cursor from
  the row and descriptor.
- With the last keyed-data read pending, check that graceful close preserves its
  result and that destruction follows either fulfilment or rejection. Repeat
  with an abort during close: destruction happens once before the read settles,
  and a late rejection is observed. After close, the only permitted callback is
  destruction. Ignore a late page's continuation. A spec received after abort
  goes straight to destruction without preparation or close.
- Check callback order with `getFirstPage()` as the first read and again with
  `getData(key)` as the first read. In both cases, preparation must finish
  before the read begins.
- Record callback order for a throwing `onPrepare`, a throwing `onClose` and an
  abort before and after close. Check that each owed callback runs once,
  destruction is last, and a spec with only `onClose` and `onDestroy` as
  lifecycle hooks receives only `onDestroy`, even after successful reads.
- Verify that skipping a target releases its retained items. For a trusted
  single-stream export with deferred page info, discard patches as they arrive
  and measure peak retained items across increasing export sizes. With bounded
  pages, batch sizes and parent count, retention must stay bounded independently
  of total items. Pause after the initial payload and verify that a value used
  only to produce a sibling field can be collected while the stream is live.
  Repeat with a sibling defer waiting on I/O in its own bucket. For replay, give
  the delayed stream a nullable parent that yields null. A separate defer
  reading the final item must keep access to the GMC while allowing the
  delivered pages to be collected. Resume and check the parent inputs for
  aliases whose lists have tails at only some parent positions.
- Compare join and subquery inlining with inlining disabled on the same
  operations. Use multiple parents with different child results, including an
  empty child list. Exercise list items, cursor metadata and keyed page data.
  Verify that the plans actually inline, no separate child SQL statement runs,
  and each selection receives its expected value, null or error at the same
  path.
- Exercise a materialized union with multiple parents, including an empty list.
  Check ordinary and streamed items, concrete types, cursors and page flags.
  Read page info and project streamed items from the same batched SQL result.
  The GMC's first page has `next: false`. Use enough items to exercise several
  streamed item buckets.
- Set a PostgreSQL metadata key at plan time and override it on the query
  builder for the first execution. Select that key with
  `$pgSelect.getMeta(key)`. Use `"cursorDetails"` as the key and verify that
  cursor construction still uses the PostgreSQL descriptor. Execute the plan
  again without the override and check that the caller's original value is
  available.
- Exercise ordinary and incremental PostGraphile queries, including forward
  keysets with repeated leading values, null ordering, offsets and
  materialization for non-unique orders and backward pagination. Check SQL read
  counts and result equality. Pause delivery between forward page reads and run
  an unrelated query on a 1-client pool. Run the trusted 100,001-row export in
  CI with default execution settings. Include the local command in the test
  name:

  ```sh
  POSTGRAPHILE_STREAM_LARGE=1 yarn workspace postgraphile test:jest --runInBand streaming/connection -t 100,001
  ```

### Release regression coverage

- Make the PostgreSQL first and subsequent read targets and the Gra*fast*
  streamed item-bucket target independently adjustable for tests. Include the
  iterable adapter's default read target when exercising that source. Use
  isolated internal overrides or process-level environment variables set before
  module loading. Keep production defaults in the large-export test. Finite
  defaults must be positive integers. Preserve explicit demand, including
  `Infinity`. These tuning parameters need no public configuration API.
- Audit the SQL fixtures against `next`, particularly `streamLoads`. Exercise
  the same logical fetches with smaller pages. Snapshot 3–5 actual SQL page
  reads for a forward collection with a user offset. Inspect statement
  parameters as well as SQL text to check the original offset, successive resume
  tuples and per-parent limits. Compare the concatenated rows with an ordinary
  query. Check an indexed continuation with `explain (analyze, buffers)` on
  representative data, including a late page. Look at rows scanned and discarded
  as well as index choice. Prefer these checks and the single-client release
  test to keyword blacklists.
- Cross a page boundary between repeated nulls in a default nullable unique,
  including a composite order. Cover a primary-key tie-breaker, an alternative
  non-null unique, column and domain non-null declarations, a partial unique
  index, PostgreSQL 15+ nulls not distinct, and materialization when no suitable
  key exists. Include a transformed order attribute and an incomplete composite
  key. Use an edge cursor from streamed results as `after` in an ordinary
  request and vice versa. Check actual identities and order.
- Exercise the PostgreSQL producer directly with a prepared prefix ceiling
  greater than the actual first-page demand. Start keyed data first, then pages
  first, including an in-flight prefix. Check the first item, surplus delivery,
  continuation keys, terminal lookahead and SQL read count. Distinguish rows
  shared by these reads from an independent page-flag probe, which can observe a
  later database snapshot.
- Run the GraphQL.js v17 differential cases with ordinary arrays and native
  GMCs. Cover overlapping fragments, unlabelled defers, abstract types, nested
  lists, nullable ancestors, item errors and cached operations with changing
  directive variables. Compare initial data, path/label and field contributions
  and composed data/errors under matching error policies. Allow legal changes in
  packet boundaries, sibling order and ID spelling. Independent unlabelled
  defers can have the same path.
- Check the incremental protocol on each packet. Announce each pending ID once,
  reference it only while live and complete it once. Track delivered fields and
  absolute list indexes so overlapping selections can add different fields to
  the same object. When a patch introduces a path with nested pending work,
  require its pending announcement in that packet. A path already exposed by an
  overlapping selection can acquire new pending work when its defer activates.
  On successful exhaustion of an incremental iterator, require exactly 1 final
  `hasNext: false` and no remaining IDs. Cancellation and transport failure can
  interrupt delivery.
- Generate logical lists and partition them into seeded, uneven GMC pages.
  Include null and empty lists, different per-parent closure points, surplus,
  and pages that close a list without adding items. Check the 4 modes that
  consume pages against the original lists. In `noPages`, check the expected
  keyed data and zero page reads. Print the seed and partition on failure.
- Cancel with concurrent result `next()` calls during asynchronous producer
  execution, the first page, a continuation, keyed data, replay and deferred
  projection. Also cancel after graceful close while requested work is still
  pending. Check completion of outstanding pulls, absence of later publication,
  observation of late rejections and exactly-once destruction, including for a
  spec received after cancellation.
- Test Grafserv with frozen ordinary, streamed and subscription payloads. Place
  a private error in each supported error position. Cover rejected iterator
  operations and cleanup, using both the default and a configured masker. Check
  exactly what reaches the transport and that the original payloads survive.
  Exercise subscription startup failures, source failures between events and a
  list item failing inside an otherwise valid event. A passing subscription test
  must establish lazy event consumption and source cleanup as well as sequential
  event execution.
- For `IterableStep`, compare the generator above with GraphQL.js for nullable
  and non-null item types. Exercise synchronous and asynchronous iterators,
  rejected item promises in the prefix and in later pages, plus a throwing or
  rejecting `next()`. Verify indexed error paths and sibling results.

Keep JSON5 data and error fixtures fixed, with a single exception for public
cursor strings in the V4 `connections` and `connections.variables` fixtures. The
view's nullable unique key requires positional cursors. Where a fixture contains
incremental payloads, compare composed results. Check individual payloads
separately against #1110. To regenerate SQL, plan diagrams, schemas and exported
modules:

```sh
UPDATE_SNAPSHOTS=sql,mermaid,graphql,mjs yarn test
```

Run `yarn test` with updates disabled, `yarn typecheck:tests` and `yarn lint`.
The [test workflow](.github/workflows/test.yml) and
[lint workflow](.github/workflows/lint.yml) must pass, including build,
PostgreSQL matrix, exports, dependency and documentation checks.

### Final consistency check

Select metadata and keyed data on 2 distinct producers that later deduplicate.
Repeated calls on each producer must immediately reuse its metadata step and its
data step for each key, even across delivery groups. After producer
deduplication, verify that subsequent calls reuse the surviving selections,
including a key previously selected only on the replaced producer. At execution
time, check that aliases share an in-flight data read and attribute a shared
error to their respective response paths.

First request a selection from inside a delayed `streamBranch` and check that
`withMyLayerPlan()` creates it in the producer's layer. Exercise a producer that
actually hoists. After optimisation, verify that each surviving selection
receives the correct values and flags, including through polymorphic filtering
and delayed branch replay. Give both aliases the same producer instance and
count source page reads and shared lookup executions separately. Repeat with the
second alias inside a defer. Each source page should be read once, each shared
lookup should execute once per item batch, and work used only by the delayed
branch should wait for activation.

Once GMC execution is in place, review the step checks and fast paths for
assumptions that require an ordinary step result. Add plan-time assertions for
incompatible producer definitions, with an error naming the step and the
offending member. Cover these cases with focused tests:

- Reject an `optimize()` replacement of a `MaterializableCollectionStep` by an
  ordinary step, even when the original has no remaining selection steps.
  Include the original and replacement step in the planning error.
- Reject a `MaterializableCollectionStep` that defines or inherits
  `unbatchedExecute()`. Its `execute(details)` yields a single spec for the
  whole batch, including when the batch has only 1 input.
- Allow a `MaterializableCollectionStep` to opt into `isSyncAndSafe` when its
  results depend only on its inputs, `execute()` returns the spec directly, and
  all spec methods run synchronously and yield their values directly. Reject a
  first page with any continuation, even if it runs synchronously. Verify that a
  whole-list selection receives the original array by reference.
- Verify that a direct dependency on an opaque producer forces full
  materialization even without a list selection. Check that a payload plan
  retrieves the original producer, that streams share the same traversal and
  that page errors reach the dependent. Use `items()`, `get(key)` or `getMeta()`
  to request a specific value.

## Out of scope tasks

- Investigate starting ordinary child buckets earlier when their inputs are
  ready. Ordinary children read from the live parent bucket. Gra*fast* uses
  `BucketInputs` for delayed handoffs. Compare scheduling at a phase boundary
  with selective notifications from completed steps. Measure I/O latency and
  synchronous execution overhead before changing the scheduler.
- Consider merging sibling `streamBranch` layers after pushdown when all their
  steps and descendant steps are `isSyncAndSafe`. If all branches coalesce,
  consider folding them into `listItem`. Synchronous work can still be
  expensive. Verify that the branches run for the same positions at the same
  time, including replay and skips, and preserve nested scheduling and each
  output's pending ID, publication order constraints and completion. Measure
  both bucket overhead and time to the first ready output before adopting it.
- A general memory or item budget applicable to ordinary and incremental
  materialization, and telemetry-based tuning of the streamed item-bucket
  target.
- Combining nested `each()` mappings into a single item layer when their source
  items and delivery groups are compatible.
- A globally limited PostgreSQL tail query across parents for collections
  without per-list `first`, `last` or `offset`. Such a query needs an ordering
  unique across the combined result and must exclude every parent's prefix.
- Cancelling an already-submitted PostgreSQL statement safely on a shared
  client, and adopting GraphQL.js v17's full document-validation rules.

## Rejected approaches

- **Distributing a separate iterator per batch entry.** The [distributor
  lifetime logic][distributor-plan] illustrates how a plan can identify future
  consumers and release their claims when bucket positions are skipped. A GMC
  applies this accounting to a single batch-wide traversal. A page can advance
  many parents with a single asynchronous operation.
- **Inferring exhaustion from a shared page size.** A globally limited page can
  contain 1,000 posts for Alice and none for Bob even though Bob has later
  posts. A short array proves exhaustion only for a required per-list prefix. An
  advisory initial size alone could also make the executor retain many pages for
  Alice while waiting for Bob's first item.
- **A separate source traversal per delivery group.** Reopening for deferred
  nodes can repeat database work and observe a different sequence. A single
  traversal with a prefix handoff for delayed targets preserves the identity of
  items shared by those projections.
- **Making a source wait for its own nested traversal.** In
  `{ posts @stream { related @stream } }`, a plan resolver can explicitly select
  the same GMC for both fields. After the first post, `related` needs a later
  page from that GMC. Making that read wait for the first post's descendants to
  finish creates a cycle. Separate GMC invocations for each post's related list
  have no such dependency.
- **Keeping the parent bucket in a deferred output callback.** Copy the planned
  inputs when constructing the deferred bucket. A callback retained by pending
  I/O can otherwise keep the parent alive through its lexical environment, even
  after the defer releases its explicit parent reference.
- **Holding a PostgreSQL cursor across payloads.** A slow client can pin a
  transaction and exhaust the pool. Separate keyset page statements release the
  client between reads. Increasing the SQL offset for every page would
  repeatedly scan the prefix.
- **Moving an entire overlapping selection into a single phase.** Delivering the
  list twice duplicates a response key. Moving its deferred children up front
  delays the initial payload. Preserve the phase of each subfield while sharing
  the work that produces the list.

[distributor-plan]:
  https://github.com/graphile/crystal/blob/eb6e56d5a79367dcfbdeb4b02ae78311cce86bc3/grafast/grafast/src/engine/OperationPlan.ts#L5153-L5206
[source-errors]: https://github.com/graphql/graphql-spec/pull/1127
[incremental-spec]: https://github.com/graphql/graphql-spec/pull/1110/changes
[v17]:
  https://www.graphql-js.org/api-v17/execution/#experimentalexecuteincrementally
