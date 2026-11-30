# Incremental execution in Gra*fast*

## Materializable collections

A step can yield a `MaterializableCollection` (GMC) directly from `execute()`
or fulfil its execution promise with one. A single GMC represents all the
logical collections for that invocation. For example, a posts step executed for
12 authors yields one GMC. A later invocation of the same step yields its own
GMC.

The producer constructs the GMC with `new MaterializableCollection({...})`.
The constructor sets the `$$materializableCollection` symbol so Gra*fast* can
recognise the result. The instance has two public methods:

- `getNextPage(options)` advances the producer and returns a batch of pages.
  In the example, one call can fetch posts for all 12 authors in one query. Each
  author's page occupies the same index as that author in the execution inputs.
- `getMeta(key)` reads one metadata key across the batch. For example,
  `getMeta("hasNextPage")` returns one boolean per author in that same order.

Gra*fast* already knows the batch size from `details.count` in `execute()`.
The GMC does not expose a separate count or per-entry status property.

The producer can capture the request's abort signal from the execution details
and supply an optional `onDestroy` constructor callback. Gra*fast* owns the
GMC and invokes that callback exactly once. Disposal can be asynchronous.

```ts
// Inside the posts step's execute(details)
const authorIds = details.indexMap((i) => details.values[0].at(i));
const pages = new PostPages(authorIds, details.abortSignal);

return new MaterializableCollection<Post, PostMeta>({
  getNextPage: (options) => pages.readNextPage(options),
  getMeta: (key) => pages.readMeta(key),
  onDestroy: () => pages.close(),
});
```

## Page shape and exhaustion

Each `getNextPage(options)` result has the shape `{ size, items }`. The page
size (`size`) is the maximum number of items per parent in this read. The
producer chooses a positive integer for each read. The execution batch size
(`details.count`) is the number of parents, so `items.length === details.count`.
Each entry is a readonly array of items or `null`. On the first read, `null`
at an index yields a null list and closes that index. `[]` yields an empty
list and also closes the index. For an open parent that receives an array,
Gra*fast* marks it exhausted when the array's length is less than `size`.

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
last post was `bobPost6`, an empty entry on the next read establishes that he
is done. An empty entry for an open parent therefore signals exhaustion even
if that parent has yielded nothing so far.

Gra*fast* remembers completion by input index. The third parent in the example
finished on an earlier read. A producer can use `null` or a shared frozen
empty array for such entries. Gra*fast* ignores every later value at a
completed index, including any extra rows, and preserves the original result.
Once all parents are complete, Gra*fast* stops reading pages.

## Demand and the initial payload

The options include an optional `sizeHint?: number` indicating how many
additional rows Gra*fast* would like per parent. All parents share one hint.
The producer can choose a smaller or larger `size`. Gra*fast* uses the
returned `size` to determine exhaustion.

When Gra*fast* wants all remaining rows, it passes
`{ sizeHint: Number.MAX_SAFE_INTEGER }`. A producer can cap this hint at its
usual page size just as it would for any other read. Omitting `sizeHint`
expresses no preference.

For `@stream(initialCount: 105)`, the first call can be
`getNextPage({ sizeHint: 105 })`.
If the producer chooses `size: 100` and returns 100 rows for a parent,
that collection stays open. Gra*fast* still needs five rows for its initial
payload, so the next call can use `{ sizeHint: 5 }`. If that read returns
another full 100, Gra*fast* uses five and buffers the other 95 for later
delivery. A parent with only 80 rows in the
first read is already complete and contributes all 80 to the initial payload.

Upfront metadata can also influence the hint. For example, when the initial
payload needs a start cursor, Gra*fast* can hint at least one row even with
`initialCount: 0`. The initial list is still empty; the reader retains any
fetched items for later delivery.
