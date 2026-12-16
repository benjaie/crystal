import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";
import { queryObjects } from "node:v8";

import { IncrementalResult } from "@localrepo/test-helpers";
import { it } from "mocha";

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

for (const skipped of [false, true]) {
  it(`bounds live source items during exports with deferred boundary data (skipped stream: ${skipped})`, async function () {
    this.timeout(30_000);
    const pageSize = 200;
    const total = skipped ? 4000 : 40_000;
    class Item {
      readonly id: number;
      constructor(id: number) {
        this.id = id;
      }
    }
    let generated = 0;
    function next(): CollectionPage<Item> {
      const items = Array.from(
        { length: pageSize },
        () => new Item(++generated),
      );
      return { results: [items], next: generated < total ? next : false };
    }
    class Rows extends MaterializableCollectionStep<Item, { last: number }> {
      execute(): MaterializableCollectionSpec<Item, { last: number }> {
        return {
          onPrepare({ mode }) {
            assert.equal(mode, skipped ? "streamWithReplay" : "streamOnly");
          },
          getFirstPage: () => ({ results: [[]], next }),
          getData: () => [generated],
        };
      }
    }
    let $rows: Rows;
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { box: Box! } type Box { rows: [Item!]!, hidden: Box, last: Int! } type Item { id: Int! }",
      objects: {
        Query: {
          plans: {
            box() {
              $rows = new Rows();
              return constant(true);
            },
          },
        },
        Box: {
          plans: {
            rows: () => $rows.items(),
            last: () => $rows.get("last"),
            hidden: () => lambda(null, () => null),
          },
        },
      },
    });
    const hidden = skipped
      ? "hidden { ... @defer { rows @stream { id } } }"
      : "";
    const result = await grafast({
      schema,
      source: `{ box { rows @stream { id } ... @defer { last } ${hidden} } }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    const composed = new IncrementalResult();
    let checked = false;
    for await (const packet of result) {
      composed.apply(packet);
      if (!checked && composed.data.box.rows.length >= total / 2) {
        await nextTurn();
        // V8 performs a full GC before counting instances of this test's class.
        const live = queryObjects(Item, { format: "count" });
        assert.ok(live <= 3 * pageSize, `Retained source items: ${live}`);
        checked = true;
      }
    }
    composed.assertComplete();
    assert.deepEqual(composed.errors, []);
    assert.equal(checked, true);
    if (skipped) assert.equal(composed.data.box.hidden, null);
    assert.equal(composed.data.box.last, total);
    assert.equal(composed.data.box.rows.length, total);
    for (let i = 0; i < total; i++) {
      assert.equal(composed.data.box.rows[i].id, i + 1);
    }
  });
}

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
