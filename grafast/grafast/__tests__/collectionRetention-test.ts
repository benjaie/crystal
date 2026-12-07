import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";
import { queryObjects } from "node:v8";

import { IncrementalResult } from "@localrepo/test-helpers";
import { it } from "mocha";

import {
  CollectionExecution,
  CollectionScope,
} from "../dist/engine/CollectionExecution.js";
import type {
  CollectionPage,
  ExecutionDetails,
  MaterializableCollectionSpec,
} from "../dist/index.js";
import {
  constant,
  defineBatchExecutor,
  each,
  grafast,
  lambda,
  makeGrafastSchema,
  MaterializableCollectionStep,
  Step,
} from "../dist/index.js";

it("bounds live source items across growing exports with deferred boundary data", async function () {
  this.timeout(30_000);
  const pageSize = 200;
  for (const total of [4000, 40_000]) {
    class RecordItem {
      readonly id: number;
      constructor(id: number) {
        this.id = id;
      }
    }
    let generated = 0;
    let delivered = 0;
    let boundaryReads = 0;
    const liveCounts: number[] = [];
    function next(): CollectionPage<RecordItem> {
      const items = Array.from(
        { length: pageSize },
        () => new RecordItem(++generated),
      );
      return { results: [items], next: generated < total ? next : false };
    }
    class Records extends MaterializableCollectionStep<
      RecordItem,
      { last: number }
    > {
      execute(): MaterializableCollectionSpec<RecordItem, { last: number }> {
        return {
          onPrepare({ mode, dataKeys }) {
            assert.equal(mode, "streamOnly");
            assert.equal(dataKeys.get("last"), "afterComplete");
          },
          getFirstPage() {
            return { results: [[]], next };
          },
          getData() {
            assert.equal(generated, total);
            boundaryReads++;
            return [generated];
          },
        };
      }
    }
    class Source extends Step {
      isSyncAndSafe = true;
      private readonly recordsRef = this.addRef(
        new Records(),
        "Collection returned by the source fields",
      );
      get records() {
        return this.getRef(this.recordsRef) as Records;
      }
      execute() {
        return [true];
      }
    }
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { source: Source! } type Source { records: [Record!]!, last: Int! } type Record { id: Int! }",
      objects: {
        Query: { plans: { source: () => new Source() } },
        Source: {
          plans: {
            records: ($source: Source) => $source.records.items(),
            last: ($source: Source) => $source.records.get("last"),
          },
        },
      },
    });
    const result = await grafast({
      schema,
      source: "{ source { records @stream { id } ... @defer { last } } }",
    });
    assert.ok(Symbol.asyncIterator in result);
    for await (const packet of result) {
      assert.equal(packet.errors, undefined);
      if (!("incremental" in packet)) continue;
      for (const entry of packet.incremental ?? []) {
        assert.equal(entry.errors, undefined);
        if (entry.items !== undefined) {
          for (const item of entry.items)
            assert.equal((item as { id: number }).id, ++delivered);
          if (delivered % (total / 2) === 0) {
            await nextTurn();
            // V8 performs a full GC before counting instances of this test's class.
            liveCounts.push(queryObjects(RecordItem, { format: "count" }));
          }
        }
      }
    }
    assert.equal(delivered, total);
    assert.equal(boundaryReads, 1);
    assert.equal(liveCounts.length, 2);
    // Allow the batch just delivered and the next source page to coexist.
    assert.ok(
      Math.max(...liveCounts) <= 2 * pageSize,
      `Retained source items: ${liveCounts}`,
    );
  }
});

it("releases replayed pages when a nullable parent skips the delayed stream", async () => {
  class Item {
    readonly id: number;
    constructor(id: number) {
      this.id = id;
    }
  }
  const size = 100;
  const total = 2000;
  const resume = Promise.withResolvers<void>();
  let generated = 0;
  function page(): CollectionPage<Item> {
    const items = Array.from({ length: size }, () => new Item(++generated));
    return {
      results: [items],
      next:
        generated === total / 2
          ? () => resume.promise.then(page)
          : generated < total
            ? page
            : false,
    };
  }
  class Rows extends MaterializableCollectionStep<Item, { last: number }> {
    execute(): MaterializableCollectionSpec<Item, { last: number }> {
      return {
        onPrepare({ mode }) {
          assert.equal(mode, "streamWithReplay");
        },
        getFirstPage: () => ({ results: [[]], next: page }),
        getData() {
          assert.equal(generated, total);
          return [total];
        },
      };
    }
  }
  class Box extends Step {
    readonly rowsRef: number | null;
    readonly present: boolean;
    constructor(rows: Rows, present: boolean) {
      super();
      this.rowsRef = this.addRef(rows, "Both targets select the same source");
      this.present = present;
    }
    get rows() {
      return this.getRef(this.rowsRef) as Rows;
    }
    isSyncAndSafe = true;
    execute() {
      return [this.present ? true : null];
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { box: Box! } type Box { rows: [Item!]!, hidden: Box, last: Int! } type Item { id: Int! }",
    objects: {
      Query: { plans: { box: () => new Box(new Rows(), true) } },
      Box: {
        plans: {
          rows: (box: Box) => box.rows.items(),
          last: (box: Box) => box.rows.get("last"),
          hidden: (box: Box) => new Box(box.rows, false),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source:
      "{ box { rows @stream { id } ... @defer { last } hidden { ... @defer { rows @stream { id } } } } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  let delivered = 0;
  let live: number | undefined;
  let last: number | undefined;
  for await (const packet of result) {
    assert.equal(packet.errors, undefined);
    if (packet.data !== undefined) {
      assert.equal((packet.data?.box as { hidden: unknown }).hidden, null);
    }
    if ("incremental" in packet) {
      for (const patch of packet.incremental ?? []) {
        assert.equal(patch.errors, undefined);
        if (patch.data !== undefined)
          last = (patch.data as { last: number }).last;
        for (const item of patch.items ?? [])
          assert.equal((item as { id: number }).id, ++delivered);
      }
      if (live === undefined && delivered >= total / 2) {
        await nextTurn();
        live = queryObjects(Item, { format: "count" });
        resume.resolve();
      }
    }
  }
  assert.equal(delivered, total);
  assert.equal(last, total);
  assert.ok(
    live !== undefined && live <= 2 * size,
    `Retained source items: ${live}`,
  );
});

for (const withDefer of [false, true]) {
  it(`releases unrelated producer bucket values while a stream is paused (pending defer: ${withDefer})`, async () => {
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<number>();
    class Scratch {}
    let generated = 0;
    const executor = defineBatchExecutor({
      name: "retention-test-items",
      keysetEquality: "strict",
      callback: (_options: undefined, ids: readonly number[]) => ids,
    });
    class Rows extends MaterializableCollectionStep<number> {
      execute({
        batch,
      }: ExecutionDetails): MaterializableCollectionSpec<number> {
        async function next(): Promise<CollectionPage<number>> {
          const items = await batch(executor, [++generated]);
          return { results: [items], next: generated < 3 ? next : false };
        }
        return {
          getFirstPage() {
            return { results: [[]], next };
          },
        };
      }
    }
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs: "type Query { summary: Int!, rows: [Int!]!, delayed: Int! }",
      objects: {
        Query: {
          plans: {
            summary() {
              const $scratch = lambda(null, () => new Scratch());
              return lambda($scratch, (scratch) =>
                Number(scratch instanceof Scratch),
              );
            },
            rows: () => new Rows().items(),
            delayed: {
              resolve() {
                started.resolve();
                return release.promise;
              },
            },
          },
        },
      },
    });
    const source = withDefer
      ? "{ summary rows @stream ... @defer { delayed } }"
      : "{ summary rows @stream }";
    const result = await grafast({ schema, source });
    assert.ok(Symbol.asyncIterator in result);
    const iterator = result[Symbol.asyncIterator]();
    try {
      const initial = await iterator.next();
      assert.ok(!initial.done);
      assert.deepEqual({ ...initial.value.data }, { summary: 1, rows: [] });
      if (withDefer) await started.promise;
      await nextTurn();
      assert.equal(queryObjects(Scratch, { format: "count" }), 0);
      release.resolve(7);
      const items = [];
      for await (const packet of result) {
        if ("incremental" in packet) {
          for (const entry of packet.incremental ?? [])
            items.push(...(entry.items ?? []));
        }
      }
      assert.deepEqual(items, [1, 2, 3]);
    } finally {
      release.resolve(7);
      await iterator.return?.();
    }
  });
}

it("copies the right parent inputs when only some lists have streamed tails", async () => {
  class Items extends Step<number[]> {
    isSyncAndSafe = true;
    constructor($parent: Step<number>) {
      super();
      this.addDependency($parent);
    }
    deduplicate(peers: this[]) {
      return peers;
    }
    execute({ indexMap, values: [parents] }: ExecutionDetails) {
      return indexMap((i) => (parents.at(i) % 2 === 0 ? [] : [1, 2, 3]));
    }
    listItem($item: Step<number>) {
      const $parent = this.getDep<Step<number>>(0);
      return lambda([$parent, $item], ([parent, item]) => 10 * parent + item);
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { parents: [Parent!]! } type Parent { items: [Int!]! }",
    objects: {
      Query: { plans: { parents: () => lambda(null, () => [0, 1, 2, 3]) } },
      Parent: {
        plans: { items: ($parent: Step<number>) => new Items($parent) },
      },
    },
  });
  const result = await grafast({
    schema,
    source:
      "{ parents { a: items @stream(initialCount: 1) b: items @stream(initialCount: 1) } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  const composed = new IncrementalResult();
  for await (const packet of result) composed.apply(packet);
  composed.assertComplete();
  assert.deepEqual(composed.errors, []);
  assert.deepEqual(composed.data.parents, [
    { a: [], b: [] },
    { a: [11, 12, 13], b: [11, 12, 13] },
    { a: [], b: [] },
    { a: [31, 32, 33], b: [31, 32, 33] },
  ]);
});

it("releases projected mutation inputs while a later field is pending", async () => {
  class Scratch {
    readonly id = 1;
  }
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { dummy: Boolean } type Mutation { load: Item!, wait: Boolean! } type Item { id: Int! }",
    objects: {
      Mutation: {
        plans: {
          load: { resolve: () => new Scratch() },
          wait: {
            async resolve() {
              started.resolve();
              await release.promise;
              return true;
            },
          },
        },
      },
    },
  });
  const run = grafast({
    schema,
    source: "mutation { load { ... @defer { id } } wait }",
  });
  try {
    await Promise.race([started.promise, run]);
    await nextTurn();
    assert.equal(queryObjects(Scratch, { format: "count" }), 0);
  } finally {
    release.resolve();
  }
  const result = await run;
  assert.ok(!("next" in result));
  assert.equal(JSON.stringify(result.data), '{"load":{"id":1},"wait":true}');
});

it("retains computed inputs only for the parents that can replay a stream", async () => {
  class SkippedAuthor {
    readonly id: number;
    constructor(id: number) {
      this.id = id;
    }
  }
  class SkippedPost {
    readonly id: number;
    constructor(id: number) {
      this.id = id;
    }
  }
  class VisibleAuthor {
    readonly id: number;
    constructor(id: number) {
      this.id = id;
    }
  }
  const perPage = 20;
  const total = 400;
  const counts = [0, 0];
  class Rows extends MaterializableCollectionStep<
    number | SkippedPost,
    { last: number }
  > {
    constructor(parents: Step<number>) {
      super();
      this.addDependency(parents);
    }
    execute({
      indexMap,
      values,
    }: ExecutionDetails<[number]>): MaterializableCollectionSpec<
      number | SkippedPost,
      { last: number }
    > {
      let offset = 0;
      let parent = 0;
      const next = (): CollectionPage<number | SkippedPost> => {
        const start = offset;
        const current = parent;
        parent = 1 - parent;
        if (parent === 0) offset += perPage;
        return {
          results: indexMap((i) =>
            values[0].at(i) !== current
              ? []
              : Array.from({ length: perPage }, (_, j) =>
                  values[0].at(i) === 0
                    ? new SkippedPost(start + j)
                    : total + start + j,
                ),
          ),
          next: offset === total ? false : next,
        };
      };
      return {
        onPrepare({ mode }) {
          assert.equal(mode, "streamWithReplay");
        },
        getFirstPage: () => ({ results: indexMap(() => []), next }),
        getData: () => indexMap(() => total),
      };
    }
  }
  class Box extends Step<number | null> {
    isSyncAndSafe = true;
    private readonly rowsRef: number | null;
    readonly filtered: boolean;
    constructor(
      parent: Step<number>,
      filtered: boolean,
      rows = new Rows(parent),
    ) {
      super();
      this.filtered = filtered;
      this.addDependency(parent);
      this.rowsRef = this.addRef(
        rows,
        "The filtered parent selects the same rows",
      );
    }
    rows() {
      return this.getRef(this.rowsRef) as Rows;
    }
    filter() {
      return new Box(this.getDep(0), true, this.rows());
    }
    execute({ indexMap, values }: ExecutionDetails<[number]>) {
      return indexMap((i) =>
        this.filtered && values[0].at(i) === 0 ? null : values[0].at(i),
      );
    }
  }
  class Author extends Step<SkippedAuthor | VisibleAuthor> {
    isSyncAndSafe = false;
    constructor(item: Step<number | SkippedPost>) {
      super();
      this.addDependency(item);
    }
    deduplicate(peers: this[]) {
      return peers;
    }
    execute({ indexMap, values }: ExecutionDetails<[number | SkippedPost]>) {
      return indexMap((i) => {
        const value = values[0].at(i);
        const id = typeof value === "number" ? value : value.id;
        counts[id < total ? 0 : 1]++;
        return id < total ? new SkippedAuthor(id) : new VisibleAuthor(id);
      });
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { parents: [Box!]! } type Box { posts: [Post!]!, visible: Box, last: Int! } type Post { id: Int!, score: Int! }",
    objects: {
      Query: {
        plans: {
          parents: () => each(constant([0, 1]), (id) => new Box(id, false)),
        },
      },
      Box: {
        plans: {
          posts: (box: Box) => box.rows().items(),
          visible: (box: Box) => box.filter(),
          last: (box: Box) => box.rows().get("last"),
        },
      },
      Post: {
        plans: {
          id: (post: Step<number | SkippedPost>) =>
            lambda(new Author(post), (author) => author.id),
          score: (post: Step<number | SkippedPost>) =>
            lambda(new Author(post), (author) => author.id + 1),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source:
      "{parents{a:posts @stream{id} visible{... @defer{last b:posts @stream{score}}}}}",
  });
  assert.ok(Symbol.asyncIterator in result);
  const composed = new IncrementalResult();
  let checked = false;
  for await (const payload of result) {
    composed.apply(payload);
    if (!checked && counts[0] >= total / 2 && counts[0] < total) {
      await nextTurn();
      assert.ok(
        queryObjects(SkippedPost, { format: "count" }) <= 2 * perPage,
        "a skipped target retained earlier source items",
      );
      assert.ok(
        queryObjects(SkippedAuthor, { format: "count" }) <= 2 * perPage,
        "a skipped target retained earlier lookup results",
      );
      checked = true;
    }
  }
  composed.assertComplete();
  assert.deepEqual(composed.errors, []);
  assert.equal(checked, true);
  assert.deepEqual(counts, [total, total]);
  assert.equal(composed.data.parents[0].visible, null);
  assert.deepEqual(
    composed.data.parents[1].visible.b,
    Array.from({ length: total }, (_, i) => ({ score: total + i + 1 })),
  );
});

it("drops prior pages for a parent skipped after another stream has started", async () => {
  class SkippedItem {}
  const scope = new CollectionScope();
  const controller = new AbortController();
  const layer = 17;
  let page = 0;
  function next(): CollectionPage<SkippedItem | number> {
    return {
      results: [[new SkippedItem()], [++page]],
      next: page === 10 ? false : next,
    };
  }
  const execution = new CollectionExecution(
    { getFirstPage: () => ({ results: [[], []], next }) },
    2,
    controller.signal,
    { mode: "streamWithReplay", maxPrefixLength: 0, dataKeys: new Map() },
    [1],
    scope,
    2,
    undefined,
    new Set([layer]),
  );
  const active = execution.openReader(scope);
  try {
    assert.deepEqual(active.take(0), [[], []]);
    active.claim!();
    execution.retain(layer, 0);
    execution.retain(layer, 1);
    scope.finish();
    for (let i = 1; i <= 10; i++)
      assert.deepEqual((await active.nextBatch())[1], [i]);
    active.close();
    execution.release(layer, 0);
    await nextTurn();
    assert.equal(queryObjects(SkippedItem, { format: "count" }), 0);
    const late = execution.openReader(scope);
    const lists = await late.fullRows();
    assert.deepEqual(
      lists[1],
      Array.from({ length: 10 }, (_, i) => i + 1),
    );
    execution.release(layer, 1);
  } finally {
    controller.abort();
    scope.finish();
  }
});
