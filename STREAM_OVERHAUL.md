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

- `getNextPage()` advances the producer and returns a batch of pages. In the
  example, one call can fetch posts for all 12 authors in one query. Each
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
  getNextPage: () => pages.readNextPage(),
  getMeta: (key) => pages.readMeta(key),
  onDestroy: () => pages.close(),
});
```

## Page shape and exhaustion

Each `getNextPage()` result supplies one `batchSize` and an `items` array
aligned with the original execution inputs. `batchSize` is the maximum number
of items **per parent in this read**. The outer array has `details.count`
entries.

```ts
{
  batchSize: 3,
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
finished on an earlier read. A producer can reuse a frozen empty array for
such entries to avoid allocating one each time. If a later read supplies items
at a completed index, Gra*fast* discards them and keeps that collection closed.
Once all parents are complete, Gra*fast* stops reading pages.
