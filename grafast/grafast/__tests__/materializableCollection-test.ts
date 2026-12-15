import { strict as assert } from "node:assert";

import { IncrementalResult } from "@localrepo/test-helpers";
import { parse } from "graphql";
import { it } from "mocha";

import {
  CollectionExecution,
  CollectionScope,
} from "../dist/engine/CollectionExecution.js";
import { CollectionReader } from "../dist/engine/CollectionReader.js";
import type {
  CollectionPage,
  CollectionPageDemand,
  CollectionPreparation,
  ExecutionDetails,
  MaterializableCollectionSpec,
} from "../dist/index.js";
import {
  access,
  constant,
  each,
  execute,
  flagError,
  grafast,
  grafastSync,
  lambda,
  makeGrafastSchema,
  MaterializableCollectionStep,
  SinglePageCollection,
  Step,
} from "../dist/index.js";

it("shares a lazy terminal read across keyed data and rows", async () => {
  const pending = Promise.withResolvers<readonly (number[] | null)[]>();
  let reads = 0;
  const source = new SinglePageCollection<
    number[] | null,
    number,
    { length: number | null },
    string
  >(
    3,
    "info",
    () => {
      reads++;
      return pending.promise;
    },
    { items: (entry) => entry, data: (entry) => entry?.length ?? null },
  );
  assert.equal(source.meta, "info");
  assert.equal(reads, 0);
  const length = source.getData("length");
  const rows = source.getFirstPage();
  assert.equal(reads, 1);
  const entries = [[3], [], null];
  pending.resolve(entries);
  assert.deepEqual(await length, [1, 0, null]);
  const page = await rows;
  assert.equal(page.next, false);
  assert.deepEqual(page.results, entries);
  assert.equal(page.results[0], entries[0]);
  assert.deepEqual(source.getData("length"), [1, 0, null]);
  assert.equal(reads, 1);
});

it("honours hooks attached to a single-page spec during an ordinary operation", async () => {
  const events: string[] = [];
  class Values extends MaterializableCollectionStep<number> {
    execute({ count }: ExecutionDetails) {
      const source = new SinglePageCollection<
        number[],
        number,
        object,
        undefined
      >(
        count,
        undefined,
        () => {
          events.push("read");
          return [[7]];
        },
        { items: (entry) => entry, data: () => undefined as never },
      );
      return Object.assign(source, {
        onPrepare: () => events.push("prepare"),
        onClose: () => events.push("close"),
        onDestroy: () => events.push("destroy"),
      });
    }
  }
  const schema = makeGrafastSchema({
    typeDefs: "type Query { values: [Int] }",
    plans: { Query: { values: () => new Values().items() } },
  });
  const result = await grafast({ schema, source: "{ values }" });
  assert.deepEqual(JSON.parse(JSON.stringify(result)), {
    data: { values: [7] },
  });
  assert.deepEqual(events, ["prepare", "read", "close", "destroy"]);
});

it("reads presence, uneven pages and buffered terminal results batch-wide", () => {
  const alice = Array.from({ length: 750 }, (_, i) => i);
  const bob = alice.map((id) => id + 1000);
  const remaining = [
    [[], [], null],
    [alice, bob, [99]],
    [null, [], null],
    [null, [2000], null],
    [[99], [2001], null],
  ];
  function next(
    this: void,
    options: CollectionPageDemand,
  ): CollectionPage<number> {
    assert.equal(this, undefined);
    assert.deepEqual(options, { targetItemCount: null });
    const results = remaining.shift()!;
    return { results, next: remaining.length === 0 ? false : next };
  }
  let closed = 0;
  const reader = new CollectionReader<number>(
    {
      getFirstPage(options) {
        assert.deepEqual(options, {
          requiredPrefixLength: 0,
          targetItemCount: null,
        });
        return { results: remaining.shift()!, next };
      },
    },
    3,
    () => {
      closed++;
    },
  );
  assert.deepEqual(reader.take(0), [[], [], null]);
  assert.deepEqual(reader.nextBatch(), [alice, bob.slice(0, 250), []]);
  assert.deepEqual(reader.nextBatch(), [[], bob.slice(250), []]);
  assert.deepEqual(reader.nextBatch(), [[], [], []]);
  assert.equal(reader.hasMore(0), false);
  assert.equal(reader.hasMore(1), true);
  assert.deepEqual(reader.nextBatch(), [[], [2000], []]);
  assert.deepEqual(reader.nextBatch(), [[], [2001], []]);
  assert.equal(closed, 1);
});

it("requires tail progress and preserves closed parents if a later read fails", async () => {
  const error = new Error("read failed");
  let reads = 0;
  const reader = new CollectionReader(
    {
      getFirstPage({ targetItemCount }) {
        assert.equal(targetItemCount, Infinity);
        reads++;
        return {
          results: [[1], []],
          next(options) {
            assert.deepEqual(options, { targetItemCount: Infinity });
            reads++;
            return {
              results: [null, [2, 3]],
              next() {
                reads++;
                return Promise.reject(error);
              },
            };
          },
        };
      },
    },
    2,
  );
  assert.deepEqual(await reader.take(Infinity), [[1], flagError(error)]);
  assert.equal(reads, 3);
  const invalid = new CollectionReader(
    {
      getFirstPage: () => ({
        results: [null, []],
        next: () => ({ results: [null, []], next: () => assert.fail() }),
      }),
    },
    2,
  );
  assert.deepEqual(await invalid.nextBatch(), [null, []]);
  const result = await invalid.nextBatch();
  assert.match(
    (result[1] as ReturnType<typeof flagError>).value.message,
    /no progress/,
  );
});

it("keeps the delivery count independent of the required prefix and closes short lists", () => {
  let reads = 0;
  const reader = new CollectionReader<number>(
    {
      getFirstPage({ requiredPrefixLength, targetItemCount }) {
        reads++;
        assert.equal(targetItemCount, null);
        assert.equal(requiredPrefixLength, 1);
        return {
          results: [[], [10, 11]],
          next(options) {
            assert.deepEqual(options, { targetItemCount: null });
            return { results: [[999], [12]], next: false };
          },
        };
      },
    },
    2,
    undefined,
    undefined,
    1,
  );
  assert.deepEqual(reader.take(0), [[], []]);
  assert.equal(reader.hasMore(0), false);
  assert.deepEqual(reader.nextBatch(), [[], [10, 11]]);
  assert.equal(reads, 1);
  assert.deepEqual(reader.nextBatch(), [[], [12]]);
  assert.equal(reader.hasMore(1), false);
});

it("delivers the required prefix for each parent even when the total exceeds the stream batch target", () => {
  const rows = Array.from({ length: 601 }, (_, i) => i);
  const reader = new CollectionReader<number>(
    {
      getFirstPage({ requiredPrefixLength }) {
        assert.equal(requiredPrefixLength, 600);
        return { next: false, results: [rows, rows, null] };
      },
    },
    3,
  );
  assert.deepEqual(reader.take(600), [
    rows.slice(0, 600),
    rows.slice(0, 600),
    null,
  ]);
  assert.deepEqual(reader.nextBatch(), [[600], [600], []]);
});

it("reuses each terminal array when the collection is materialized in a single read", () => {
  const lists = [Object.freeze([]), Object.freeze([1, 2])];
  const reader = new CollectionReader<number>(
    {
      getFirstPage(options) {
        assert.deepEqual(options, {
          requiredPrefixLength: 0,
          targetItemCount: Infinity,
        });
        return { results: lists, next: false };
      },
    },
    2,
  );
  const result = reader.fullRows();
  assert.ok(Array.isArray(result));
  assert.equal(result[0], lists[0]);
  assert.equal(result[1], lists[1]);
});

it("shares an in-flight first page and a rejecting continuation across delivery groups", async () => {
  const scope = new CollectionScope();
  const initial = Promise.withResolvers<CollectionPage<number>>();
  const tail = Promise.withResolvers<CollectionPage<number>>();
  const failure = new Error("page failed");
  let calls = 0;
  const execution = new CollectionExecution(
    {
      getFirstPage(options) {
        calls++;
        assert.equal(options.requiredPrefixLength, 2);
        return initial.promise;
      },
    },
    1,
    new AbortController().signal,
    { mode: "streamWithReplay", dataKeys: new Map(), maxPrefixLength: 2 },
    [1, 2],
    scope,
    2,
  );
  const a = execution.openReader(scope);
  const b = execution.openReader(scope);
  const prefixA = a.take(1);
  const prefixB = b.take(2);
  assert.equal(calls, 1);
  initial.resolve({
    results: [[1, 2]],
    next(this: void, options) {
      assert.equal(this, undefined);
      assert.deepEqual(options, { targetItemCount: null });
      calls++;
      return tail.promise;
    },
  });
  assert.deepEqual(await prefixA, [[1]]);
  assert.deepEqual(await prefixB, [[1, 2]]);
  assert.deepEqual(a.nextBatch(), [[2]]);
  const tailA = a.nextBatch();
  const tailB = b.nextBatch();
  assert.equal(calls, 2);
  tail.reject(failure);
  assert.deepEqual(await tailA, [flagError(failure)]);
  assert.deepEqual(await tailB, [flagError(failure)]);
  scope.finish();
});

it("starts the required prefix for keyed data and gives it to the rows selection", async () => {
  const prefix = Promise.withResolvers<CollectionPage<number>>();
  let reads = 0;
  let dataReads = 0;
  const scope = new CollectionScope();
  const execution = new CollectionExecution(
    {
      getFirstPage({ requiredPrefixLength }) {
        assert.equal(++reads, 1);
        assert.equal(requiredPrefixLength, 1);
        return prefix.promise;
      },
      getData() {
        dataReads++;
        return [3, null];
      },
    },
    2,
    new AbortController().signal,
    {
      mode: "streamOnly",
      dataKeys: new Map([["first", "afterFirstPage"]]),
      maxPrefixLength: 1,
    },
    [1, 2],
    scope,
  );
  const data = execution.readData("first");
  const reader = execution.openReader(scope);
  const initial = reader.take(0);
  assert.equal(dataReads, 0);
  prefix.resolve({
    results: [[3], []],
    next: () => ({ results: [[4], []], next: false }),
  });
  assert.deepEqual(await data, [3, null]);
  assert.deepEqual(await initial, [[], []]);
  assert.deepEqual(reader.nextBatch(), [[3], []]);
  assert.deepEqual(reader.nextBatch(), [[4], []]);
  assert.equal(dataReads, 1);
  scope.finish();
});

it("finishes the source for a deferred key after its item consumer stops", async () => {
  for (const outcome of ["complete", "reject", "abort"] as const) {
    const controller = new AbortController();
    const scope = new CollectionScope();
    const events: string[] = [];
    const tail = Promise.withResolvers<CollectionPage<number>>();
    const execution = new CollectionExecution(
      {
        getFirstPage: () => ({
          results: [[1]],
          next({ targetItemCount }) {
            assert.equal(targetItemCount, null);
            events.push("tail");
            return tail.promise;
          },
        }),
        getData() {
          events.push("data");
          return [123];
        },
        onDestroy() {
          events.push("destroy");
        },
      },
      1,
      controller.signal,
      {
        mode: "streamOnly",
        dataKeys: new Map([["last", "afterComplete"]]),
        maxPrefixLength: 1,
      },
      [1],
      scope,
    );
    const reader = execution.openReader(scope);
    assert.deepEqual(reader.take(1), [[1]]);
    reader.claim!();
    const data = execution.readData("last");
    assert.deepEqual(events, []);
    reader.close();
    await Promise.resolve();
    assert.deepEqual(events, ["tail"]);
    if (outcome === "abort") controller.abort();
    if (outcome === "complete") tail.resolve({ results: [[2]], next: false });
    else tail.reject(new Error("page unavailable"));
    const result = await data;
    if (outcome !== "abort") assert.deepEqual(result, [123]);
    scope.finish();
    assert.deepEqual(
      events,
      outcome === "abort" ? ["tail", "destroy"] : ["tail", "data", "destroy"],
    );
  }
});

it("opens a skipped stream only when a surviving keyed read requires completion", async () => {
  for (const read of [false, true]) {
    const scope = new CollectionScope();
    const events: string[] = [];
    const execution = new CollectionExecution(
      {
        getFirstPage() {
          events.push("page");
          return { results: [[2]], next: false };
        },
        getData() {
          events.push("data");
          return [2];
        },
        onDestroy() {
          events.push("destroy");
        },
      },
      1,
      new AbortController().signal,
      {
        mode: "streamOnly",
        maxPrefixLength: 0,
        dataKeys: new Map([["end", "afterComplete"]]),
      },
      [1, 2],
      scope,
    );
    // Only the deferred selection survives the initial projection.
    execution.retain();
    scope.finish();
    if (read) assert.deepEqual(await execution.readData("end"), [2]);
    execution.release();
    assert.deepEqual(events, read ? ["page", "data", "destroy"] : ["destroy"]);
  }
});

it("reuses selections created before their collection producers deduplicate", async () => {
  const reads: string[] = [];
  class Values extends MaterializableCollectionStep<
    never,
    { count: number; sum: number },
    number
  > {
    deduplicate(peers: this[]) {
      return peers;
    }
    execute(): MaterializableCollectionSpec<
      never,
      { count: number; sum: number },
      number
    > {
      return {
        meta: 3,
        getData(key) {
          reads.push(key);
          return [key === "count" ? 2 : 10];
        },
        getFirstPage() {
          throw new Error("Only collection data was selected");
        },
      };
    }
  }
  class Box extends Step {
    isSyncAndSafe = true;
    private readonly sources: (number | null)[];
    private readonly selections: (number | null)[];
    constructor() {
      super();
      const a = new Values();
      const b = new Values();
      this.sources = [a, b].map((step) =>
        this.addRef(step, "Returns collection selections"),
      );
      this.selections = [
        a.getMeta(),
        b.getMeta(),
        a.get("sum"),
        b.get("sum"),
        b.get("count"),
      ].map((step) =>
        this.addRef(step, "Checks selector identity after deduplication"),
      );
    }
    get(key: "meta" | "sum" | "count") {
      const source = this.getRef(this.sources[0]) as Values;
      assert.equal(source, this.getRef(this.sources[1]));
      const selection = key === "meta" ? source.getMeta() : source.get(key);
      const indexes = key === "meta" ? [0, 1] : key === "sum" ? [2, 3] : [4];
      for (const index of indexes)
        assert.equal(selection, this.getRef(this.selections[index]));
      return selection;
    }
    execute() {
      return [true];
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { box: Box! } type Box { meta: Int!, sum: Int!, count: Int! }",
    objects: {
      Query: { plans: { box: () => new Box() } },
      Box: {
        plans: {
          meta: ($box: Box) => $box.get("meta"),
          count: ($box: Box) => $box.get("count"),
          sum: ($box: Box) => $box.get("sum"),
        },
      },
    },
  });
  const response = await grafast({
    schema,
    source: "{ box { meta sum ... @defer { count alias: sum } } }",
  });
  assert.ok(Symbol.asyncIterator in response);
  const composed = new IncrementalResult();
  for await (const packet of response) composed.apply(packet);
  composed.assertComplete();
  assert.deepEqual(composed.errors, []);
  assert.deepEqual(composed.data, {
    box: { meta: 3, sum: 10, count: 2, alias: 10 },
  });
  assert.deepEqual(reads.sort(), ["count", "sum"]);
});

it("advertises the mode, prefix ceiling and earliest keyed-data use across delivery groups", async () => {
  type Data = { first: number; last: number };
  let prepared: CollectionPreparation<Data> | undefined;
  let firstPage: number | undefined;
  let completed = false;
  let failTail = false;
  const calls: string[] = [];
  const selectors = new WeakMap<Rows, Map<keyof Data, Step>>();
  class Rows extends MaterializableCollectionStep<number, Data> {
    select(key: keyof Data) {
      const selection = this.get(key);
      const keys = selectors.get(this) ?? new Map();
      selectors.set(this, keys);
      if (keys.has(key)) assert.equal(selection, keys.get(key));
      else keys.set(key, selection);
      assert.equal(selection.layerPlan, this.layerPlan);
      return selection;
    }
    dataHint(key: keyof Data) {
      return key === "first" ? "firstItem" : "complete";
    }
    execute(): MaterializableCollectionSpec<number, Data> {
      return {
        onPrepare(options) {
          prepared = options;
        },
        getFirstPage({ requiredPrefixLength }) {
          assert.equal(firstPage, undefined);
          firstPage = requiredPrefixLength;
          return {
            results: [[1, 2, 3].slice(0, requiredPrefixLength)],
            async next() {
              await Promise.resolve();
              completed = true;
              if (failTail) {
                throw new Error("last page failed");
              }
              return {
                results: [[1, 2, 3].slice(requiredPrefixLength)],
                next: false,
              };
            },
          };
        },
        getData(key) {
          assert.ok(prepared);
          const phase = prepared.dataKeys.get(key);
          if (phase === "afterComplete") assert.equal(completed, true);
          if (phase === "afterFirstPage") assert.notEqual(firstPage, undefined);
          calls.push(key);
          return [key === "first" ? 1 : 3] as Data[typeof key][];
        },
      };
    }
  }
  class Box extends Step<boolean> {
    isSyncAndSafe = true;
    private readonly rowsRef = this.addRef(new Rows(), "Owns the collection");
    get rows() {
      return this.getRef(this.rowsRef) as Rows;
    }
    execute({ indexMap }: ExecutionDetails) {
      return indexMap(() => true);
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { box: Box! } type Box { rows: [Int!]!, ready: Boolean, first: Int!, last: Int!, doubledLast: Int! }",
    objects: {
      Query: { plans: { box: () => new Box() } },
      Box: {
        plans: {
          rows: ($box: Box) => $box.rows.items(),
          ready: ($box: Box) =>
            lambda($box.rows, () => {
              assert.ok(completed);
              return true;
            }),
          first: ($box: Box) => $box.rows.select("first"),
          last: ($box: Box) => $box.rows.select("last"),
          doubledLast: ($box: Box) =>
            lambda($box.rows.select("last"), (value) => 2 * value, true),
        },
      },
    },
  });
  const directAndStreamed = "ready rows @stream(initialCount: 1)";
  for (const [selection, mode, prefix, phases] of [
    ["first last", "noPages", 0, { first: "any", last: "any" }],
    ["rows", "materializeOnly", 0, {}],
    ["ready", "materializeOnly", 0, {}],
    [directAndStreamed, "materializeOnly", 1, {}],
    ["rows @stream ... @defer { ready }", "materializeOnly", 0, {}],
    ["rows @stream alias: rows @stream(initialCount: 2)", "streamOnly", 2, {}],
    [
      "rows @stream ... @defer { alias: rows @stream(initialCount: 2) }",
      "streamWithReplay",
      2,
      {},
    ],
    ["rows @stream ... @defer { alias: rows }", "streamAndMaterialize", 0, {}],
    [
      "rows @stream ... @defer { first last }",
      "streamOnly",
      0,
      { first: "afterComplete", last: "afterComplete" },
    ],
    [
      "first rows @stream ... @defer { head: first last }",
      "streamOnly",
      1,
      { first: "afterFirstPage", last: "afterComplete" },
    ],
    [
      "rows @stream ... @defer { head: first } ... @defer { first last }",
      "streamOnly",
      1,
      { first: "afterFirstPage", last: "afterComplete" },
    ],
    [
      "rows @stream ... @defer { first doubledLast }",
      "streamOnly",
      0,
      { first: "afterComplete", last: "afterComplete" },
    ],
    [
      "last rows @stream ... @defer { end: last }",
      "streamOnly",
      0,
      { last: "any" },
    ],
  ] as const) {
    prepared = undefined;
    firstPage = undefined;
    completed = false;
    calls.length = 0;
    const response = await grafast({
      schema,
      source: `{ box { ${selection} } }`,
    });
    if (Symbol.asyncIterator in response) {
      const composed = new IncrementalResult();
      for await (const packet of response) {
        composed.apply(packet);
        if (selection === directAndStreamed && "data" in packet) {
          assert.deepEqual(composed.data, { box: { ready: true, rows: [1] } });
        }
      }
      composed.assertComplete();
      assert.deepEqual(composed.errors, [], selection);
      if (selection === directAndStreamed) {
        assert.deepEqual(composed.data, {
          box: { ready: true, rows: [1, 2, 3] },
        });
      }
    } else {
      assert.notEqual(selection, directAndStreamed);
      assert.deepEqual(response.errors, undefined, selection);
    }
    const options = prepared as CollectionPreparation<Data> | undefined;
    assert.ok(options, selection);
    assert.equal(options.mode, mode, selection);
    assert.equal(options.maxPrefixLength, prefix, selection);
    assert.equal(firstPage, mode === "noPages" ? undefined : prefix, selection);
    assert.deepEqual(Object.fromEntries(options.dataKeys), phases, selection);
    assert.deepEqual(calls.sort(), Object.keys(phases).sort(), selection);
  }

  // A failed full read reaches the direct dependent. The producer can
  // still supply a known boundary to an independent keyed selection.
  firstPage = undefined;
  completed = false;
  failTail = true;
  const failed = await grafast({ schema, source: "{ box { ready first } }" });
  assert.ok(!(Symbol.asyncIterator in failed));
  assert.equal(failed.errors?.[0].message, "last page failed");
  assert.deepEqual(
    failed.errors?.map((e) => e.path),
    [["box", "ready"]],
  );
  assert.deepEqual(JSON.parse(JSON.stringify(failed.data)), {
    box: { ready: null, first: 1 },
  });
});

it("finishes the sibling's lists on the same reader after stream projection stops", async () => {
  const failure = flagError(new Error("late source failure"));
  let tailReads = 0;
  const reader = new CollectionReader<number>(
    {
      getFirstPage: () => ({
        results: [[1, 2], null, [3], []],
        next() {
          tailReads++;
          return Promise.resolve({
            results: [[4], [999], failure, [999]],
            next: false as const,
          });
        },
      }),
    },
    4,
  );
  reader.retainRows();
  assert.deepEqual(await reader.take(1), [[1], null, [3], []]);
  const full = reader.fullRows();
  assert.equal(reader.fullRows(), full);
  assert.equal(tailReads, 1);
  reader.close();
  assert.deepEqual(await full, [[1, 2, 4], null, failure, []]);
});

it("streams cached rows during a full read and joins its in-flight page when caught up", async () => {
  const second = Promise.withResolvers<CollectionPage<number>>();
  const third = Promise.withResolvers<CollectionPage<number>>();
  const failure = flagError(new Error("failed after four rows"));
  const targets: (number | null)[] = [];
  const remaining = [
    second.promise,
    third.promise,
    { results: [failure, [14]], next: false as const },
  ];
  const next = ({ targetItemCount }: CollectionPageDemand) => {
    targets.push(targetItemCount);
    return remaining.shift()!;
  };
  const reader = new CollectionReader<number>(
    {
      getFirstPage({ targetItemCount }) {
        targets.push(targetItemCount);
        return { results: [[1, 2], [10]], next };
      },
    },
    2,
  );
  reader.retainRows();
  assert.deepEqual(reader.take(1), [[1], [10]]);
  const full = reader.fullRows();
  assert.deepEqual(reader.nextBatch(), [[2], []]);
  const caughtUp = reader.nextBatch();
  assert.deepEqual(targets, [null, Infinity]);
  second.resolve({ next, results: [[3], [11, 12]] });
  assert.deepEqual(await caughtUp, [[3], [11, 12]]);
  third.resolve({ next, results: [[4], [13]] });
  assert.deepEqual(await full, [failure, [10, 11, 12, 13, 14]]);
  assert.deepEqual(reader.nextBatch(), [[4], [13, 14]]);
  assert.equal(reader.hasMore(0), true);
  assert.equal(reader.hasMore(1), false);
  assert.deepEqual(reader.nextBatch(), [failure, []]);
  assert.equal(reader.hasMore(0), false);
  assert.deepEqual(targets, [null, Infinity, Infinity, Infinity]);
});

it("shares a failure to open the stream with the deferred full list", () => {
  let opened = 0;
  const error = new Error("cannot open collection");
  const scope = new CollectionScope();
  const execution = new CollectionExecution(
    {
      meta: undefined,
      getFirstPage() {
        opened++;
        throw error;
      },
      getData: () => [],
    } satisfies MaterializableCollectionSpec<unknown>,
    1,
    new AbortController().signal,
    { mode: "streamAndMaterialize", dataKeys: new Map(), maxPrefixLength: 0 },
    [1, 2],
    scope,
  );
  assert.deepEqual(execution.openReader(scope, true).take(0), [
    flagError(error),
  ]);
  assert.deepEqual(execution.fullRows(scope), [flagError(error)]);
  assert.equal(opened, 1);
  scope.finish();
});

it("cancels a shared traversal while the deferred rows step waits", async () => {
  const controller = new AbortController();
  const scope = new CollectionScope();
  const tail = Promise.withResolvers<CollectionPage<number>>();
  const events: string[] = [];
  const execution = new CollectionExecution(
    {
      meta: undefined,
      onPrepare() {},
      onClose: () => events.push("close"),
      getFirstPage() {
        events.push("page");
        return {
          results: [[1]],
          next() {
            events.push("page");
            return tail.promise;
          },
        };
      },
      getData: () => [],
      onDestroy: () => events.push("destroy"),
    } satisfies MaterializableCollectionSpec<unknown>,
    1,
    controller.signal,
    { mode: "streamAndMaterialize", dataKeys: new Map(), maxPrefixLength: 0 },
    [1, 2],
    scope,
  );
  const reader = execution.openReader(scope, true);
  reader.take(1);
  reader.claim!();
  const full = execution.fullRows(scope);
  controller.abort();
  await assert.rejects(Promise.resolve(full), /released/);
  tail.reject(new Error("cancelled"));
  scope.finish();
  assert.deepEqual(events, ["page", "page", "close", "destroy"]);
});

it("checks active directive argument types when document validation is skipped", async () => {
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: "type Query { rows: [Int!]! }",
    objects: { Query: { plans: { rows: () => constant([1, 2]) } } },
  });
  for (const [source, p] of [
    ['{ rows @stream(initialCount: "1") }', null],
    ["query($p: String) { rows @stream(if: $p) }", "x"],
    ["query($p: String) { ... @defer(if: $p) { rows } }", "x"],
    ["query($p: Boolean) { rows @stream(if: $p) }", null],
    ["query($p: Int) { rows @stream(initialCount: $p) }", null],
  ] as const) {
    const result = await execute({
      schema,
      document: parse(source),
      variableValues: { p },
    });
    assert.ok(!(Symbol.asyncIterator in result));
    assert.match(
      result.errors![0].message,
      /requires a value of type (Boolean|Int)/,
    );
  }
  const document = parse("query($n: Int) { rows @stream(initialCount: $n) }");
  for (const n of [1, null, 0]) {
    const result = await execute({ schema, document, variableValues: { n } });
    if (n === null) {
      assert.ok(!(Symbol.asyncIterator in result));
      assert.match(result.errors![0].message, /requires a value of type Int/);
    } else {
      assert.ok(Symbol.asyncIterator in result);
      const composed = new IncrementalResult();
      for await (const packet of result) composed.apply(packet);
      composed.assertComplete();
      assert.deepEqual(composed.data, { rows: [1, 2] });
    }
  }
});

it("executes one synchronous collection for a batch of parents", () => {
  let calls = 0;
  let closes = 0;
  const schema = makeGrafastSchema({
    typeDefs: "type Query { parents: [Parent!]! } type Parent { rows: [Int] }",
    objects: {
      Query: { plans: { parents: () => constant([1, 2, 3]) } },
      Parent: {
        plans: {
          rows($parent: Step<number>) {
            class Rows extends MaterializableCollectionStep<number> {
              constructor() {
                super();
                this.addDependency($parent);
              }
              execute({
                count,
                indexMap,
                values,
                abortSignal,
              }: ExecutionDetails<[number]>) {
                calls++;
                assert.equal(count, 3);
                assert.equal(abortSignal.aborted, false);
                return {
                  meta: undefined,
                  onPrepare({ mode, dataKeys }) {
                    assert.equal(mode, "materializeOnly");
                    assert.equal(dataKeys.size, 0);
                  },
                  getFirstPage: () => ({
                    results: indexMap((i) => [values[0].at(i)]),
                    next: false,
                  }),
                  getData() {
                    throw new Error("Unexpected data request");
                  },
                  onDestroy() {
                    closes++;
                  },
                } satisfies MaterializableCollectionSpec<number>;
              }
            }
            return new Rows().items();
          },
        },
      },
    },
  });
  const result = grafastSync({ schema, source: "{ parents { rows } }" });
  assert.deepEqual(result.errors, undefined);
  assert.deepEqual(JSON.parse(JSON.stringify(result.data)), {
    parents: [{ rows: [1] }, { rows: [2] }, { rows: [3] }],
  });
  assert.equal(calls, 1);
  assert.equal(closes, 1);
});

it("reports invalid collection producer definitions during planning", () => {
  class Rows extends MaterializableCollectionStep<number> {
    execute() {
      return { getFirstPage: () => ({ results: [[1]], next: false as const }) };
    }
  }
  class ReplacedRows extends Rows {
    optimize() {
      return constant([1]);
    }
  }
  class UnbatchedRows extends Rows {
    unbatchedExecute() {
      return [1];
    }
  }
  class InheritedUnbatchedRows extends UnbatchedRows {}
  for (const [Producer, message] of [
    [ReplacedRows, /ReplacedRows.*optimize\(\).*Constant.*collection producer/],
    [InheritedUnbatchedRows, /InheritedUnbatchedRows.*unbatchedExecute/],
  ] as const) {
    const schema = makeGrafastSchema({
      typeDefs: "type Query { rows: [Int] }",
      objects: { Query: { plans: { rows: () => new Producer().items() } } },
    });
    const result = grafastSync({ schema, source: "{ rows }" });
    assert.match(result.errors![0].message, message);
  }
});

it("checks a synchronous producer's spec, first page and keyed reads at their call sites", async () => {
  const items = Object.freeze([1, 2]);
  for (const invalid of [
    "none",
    "execute",
    "getFirstPage",
    "next",
    "getData",
  ] as const) {
    const destroyed = Promise.withResolvers<void>();
    let count = 0;
    class Rows extends MaterializableCollectionStep<number, { total: number }> {
      override isSyncAndSafe = true;
      execute() {
        const spec: MaterializableCollectionSpec<number, { total: number }> = {
          getFirstPage() {
            if (invalid === "getFirstPage")
              return Promise.reject(new Error("late page rejection"));
            return {
              results: [items],
              next:
                invalid === "next"
                  ? () => {
                      throw new Error("Unexpected continuation");
                    }
                  : false,
            };
          },
          getData() {
            return invalid === "getData"
              ? Promise.reject(new Error("late data rejection"))
              : [2];
          },
          onDestroy() {
            count++;
            destroyed.resolve();
          },
        };
        return invalid === "execute" ? Promise.resolve(spec) : spec;
      }
    }
    const schema = makeGrafastSchema({
      typeDefs: "type Query { result: Int }",
      objects: {
        Query: {
          plans: {
            result: () => {
              const rows = new Rows();
              return invalid === "getData"
                ? rows.get("total")
                : lambda(
                    rows.items(),
                    (value) => {
                      assert.equal(value, items);
                      return value!.length;
                    },
                    true,
                  );
            },
          },
        },
      },
    });
    const response = grafastSync({ schema, source: "{ result }" });
    if (invalid === "none") assert.equal(response.data?.result, 2);
    else
      assert.match(
        response.errors![0].message,
        new RegExp(
          `Rows.*${invalid === "next" ? "terminal page" : invalid}.*isSyncAndSafe`,
        ),
      );
    await destroyed.promise;
    assert.equal(count, 1);
  }
});

it("preserves a producer's synchronous contract when a streamed field returns the producer directly", async () => {
  let destroyed = 0;
  class Rows extends MaterializableCollectionStep<number> {
    override isSyncAndSafe = true;
    execute() {
      return Promise.resolve({
        getFirstPage() {
          throw new Error("Unexpected page read");
        },
        onDestroy() {
          destroyed++;
        },
      });
    }
  }
  const schema = makeGrafastSchema({
    typeDefs: "type Query { rows: [Int] }",
    enableDeferStream: true,
    objects: { Query: { plans: { rows: () => new Rows() } } },
  });
  const response = await grafast({ schema, source: "{ rows @stream }" });
  assert.ok(!(Symbol.asyncIterator in response));
  assert.match(response.errors![0].message, /Rows.*execute.*isSyncAndSafe/);
  assert.equal(destroyed, 1);
});

it("pulls a shared page for parents and publishes their independent pending IDs", async () => {
  const hints: (number | null)[] = [];
  const tail = Array.from({ length: 125 }, (_, i) => i + 1);
  let destroyed = 0;
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: "type Query { parents: [Parent!]! } type Parent { rows: [Int] }",
    objects: {
      Query: { plans: { parents: () => constant([10, 20]) } },
      Parent: {
        plans: {
          rows($parent: Step<number>) {
            class Rows extends MaterializableCollectionStep<number> {
              constructor() {
                super();
                this.addDependency($parent);
              }
              execute({ indexMap, values }: ExecutionDetails<[number]>) {
                return {
                  meta: undefined,
                  getFirstPage({ requiredPrefixLength }) {
                    hints.push(requiredPrefixLength);
                    return {
                      results: indexMap((i) => [values[0].at(i)]),
                      next({ targetItemCount }) {
                        hints.push(targetItemCount);
                        return {
                          results: indexMap((i) =>
                            tail.map((n) => values[0].at(i) + n),
                          ),
                          next: false,
                        };
                      },
                    };
                  },
                  getData() {
                    throw new Error("Unexpected data request");
                  },
                  onDestroy() {
                    destroyed++;
                  },
                } satisfies MaterializableCollectionSpec<number>;
              }
            }
            return new Rows().items();
          },
        },
      },
    },
  });
  const response = await grafast({
    schema,
    source: "{ parents { rows @stream(initialCount: 1) } }",
  });
  assert.ok(Symbol.asyncIterator in response);
  const result = response[Symbol.asyncIterator]();
  assert.deepEqual(hints, [1]);
  const initial = await result.next();
  assert.deepEqual(JSON.parse(JSON.stringify(initial.value)), {
    data: { parents: [{ rows: [10] }, { rows: [20] }] },
    pending: [
      { id: "0", path: ["parents", 0, "rows"] },
      { id: "1", path: ["parents", 1, "rows"] },
    ],
    hasNext: true,
  });
  const patch = await result.next();
  assert.deepEqual(patch.value, {
    incremental: [
      { id: "0", items: tail.map((n) => 10 + n) },
      { id: "1", items: tail.map((n) => 20 + n) },
    ],
    completed: [{ id: "0" }, { id: "1" }],
    hasNext: false,
  });
  assert.deepEqual(hints, [1, null]);
  assert.equal((await result.next()).done, true);
  assert.equal(destroyed, 1);
});

it("keeps only the announced collection consumers alive across defer and stream", async () => {
  const release = Promise.withResolvers<number>();
  const events: string[] = [];
  class Rows extends MaterializableCollectionStep<
    number,
    { last: number },
    string
  > {
    execute() {
      return {
        meta: "posts",
        onPrepare({ mode, dataKeys }) {
          events.push(`prepare ${mode} ${[...dataKeys]}`);
        },
        getFirstPage({ requiredPrefixLength }) {
          assert.equal(requiredPrefixLength, 0);
          return {
            results: [[]],
            next: () => ({ results: [[1, 2]], next: false }),
          };
        },
        getData() {
          events.push("last");
          return [2];
        },
        onDestroy() {
          events.push("destroy");
        },
      } satisfies MaterializableCollectionSpec<
        number,
        { last: number },
        string
      >;
    }
  }
  // The object owns the plan-time reference, while its scalar and list
  // fields select independent results of that same producer invocation.
  class Box extends Step<boolean> {
    isSyncAndSafe = true;
    private readonly rowsRef = this.addRef(
      new Rows(),
      "Only the row and data selections consume this collection",
    );
    get rows() {
      return this.getRef(this.rowsRef) as Rows;
    }
    execute({ indexMap }: ExecutionDetails) {
      return indexMap(() => true);
    }
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { box: Box!, slow: Int } type Box { rows: [Int!], last: Int, name: String }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          box: () => new Box(),
          slow: () => lambda(null, () => release.promise),
        },
      },
      Box: {
        plans: {
          rows: ($box: Box) => $box.rows.items(),
          name: ($box: Box) => {
            const producer = $box.rows;
            const meta = producer.getMeta();
            assert.equal(meta.layerPlan, producer.layerPlan);
            return meta;
          },
          last: ($box: Box) => $box.rows.get("last"),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source:
      "{ box { rows @stream ... @defer { name last again: last } } ... @defer { slow } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  const iterator = result[Symbol.asyncIterator]();
  const composed = new IncrementalResult();
  try {
    while (
      composed.data?.box.again !== 2 ||
      composed.data.box.rows.length !== 2
    ) {
      const entry = await iterator.next();
      assert.equal(entry.done, false);
      composed.apply(entry.value);
    }
    assert.deepEqual(events, [
      "prepare streamOnly last,afterComplete",
      "last",
      "destroy",
    ]);
    assert.equal(composed.data.slow, undefined);
    release.resolve(42);
    for (;;) {
      const entry = await iterator.next();
      if (entry.done) break;
      composed.apply(entry.value);
    }
    composed.assertComplete();
    assert.deepEqual(composed.data, {
      box: { rows: [1, 2], name: "posts", last: 2, again: 2 },
      slow: 42,
    });
    assert.deepEqual(composed.errors, []);
  } finally {
    release.resolve(42);
    await iterator.return?.();
  }
});

for (const kind of ["defer", "stream"] as const) {
  it(`bounds sibling ${kind} execution and resumes it as each queued payload is consumed`, async () => {
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const resumed = Promise.withResolvers<void>();
    let count = 0;
    let pausedAt = Infinity;
    async function detail(id: number) {
      count++;
      started.resolve();
      if (count > pausedAt) resumed.resolve();
      await release.promise;
      return id;
    }
    class Rows extends MaterializableCollectionStep<number> {
      constructor($id: Step<number>) {
        super();
        this.addDependency($id);
      }
      execute({
        values: [ids],
        indexMap,
      }: ExecutionDetails<[number]>): MaterializableCollectionSpec<number> {
        return {
          getFirstPage: () => ({
            results: indexMap(() => []),
            async next() {
              const results = await Promise.all(
                indexMap(async (i) => [await detail(ids.at(i))]),
              );
              return { results, next: false };
            },
          }),
        };
      }
    }
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { detail(id: Int!): Int!, rows(id: Int!): [Int!]! }",
      objects: {
        Query: {
          plans: {
            rows: (_$parent, { $id }) => new Rows($id).items(),
            detail: {
              resolve(_parent, { id }: { id: number }) {
                return detail(id);
              },
            },
          },
        },
      },
    });
    const ids = Array.from({ length: 64 }, (_, i) => i);
    const source = ids.map((id) =>
      kind === "defer"
        ? `... @defer { d${id}: detail(id: ${id}) }`
        : `d${id}: rows(id: ${id}) @stream`,
    );
    const response = await grafast({
      schema,
      source: `{ ${source.join(" ")} }`,
    });
    assert.ok(Symbol.asyncIterator in response);
    const composed = new IncrementalResult();
    const read = async () => {
      const packet = await response.next();
      assert.ok(!packet.done);
      composed.apply(packet.value);
    };
    try {
      await read();
      await started.promise;
      // Let every sibling's batching timer run while the resolvers wait.
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.ok(
        count >= 2 && count < ids.length,
        `${count} active ${kind} buckets`,
      );
      release.resolve();
      await new Promise((resolve) => setImmediate(resolve));
      pausedAt = count;
      assert.ok(pausedAt < ids.length, "a paused client bounds queued results");
      await read();
      await resumed.promise;
      for await (const packet of response) composed.apply(packet);
      composed.assertComplete();
      assert.deepEqual(composed.errors, []);
      assert.deepEqual(
        composed.data,
        Object.fromEntries(
          ids.map((id) => [`d${id}`, kind === "defer" ? id : [id]]),
        ),
      );
    } finally {
      release.resolve();
      await response.return(undefined);
    }
  });
}

it("waits for the source before executing a deferred group that needs its final item", async () => {
  const releasePage = Promise.withResolvers<void>();
  const releaseItem = Promise.withResolvers<void>();
  const events: string[] = [];
  class Rows extends MaterializableCollectionStep<number, { last: number }> {
    execute(): MaterializableCollectionSpec<number, { last: number }> {
      return {
        getFirstPage() {
          return {
            results: [[]],
            async next() {
              await releasePage.promise;
              events.push("last page");
              return { results: [[42]], next: false };
            },
          };
        },
        getData() {
          events.push("getData");
          return [42];
        },
      };
    }
  }
  class Box extends Step<boolean> {
    isSyncAndSafe = true;
    private readonly rowsRef = this.addRef(
      new Rows(),
      "Collection for the list and its final item",
    );
    get rows() {
      return this.getRef(this.rowsRef) as Rows;
    }
    execute() {
      return [true];
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { box: Box! } type Box { rows: [Row!]!, last: Int!, sibling: Int!, independent: Int! } type Row { value: Int! }",
    objects: {
      Query: { plans: { box: () => new Box() } },
      Row: {
        plans: {
          value: {
            async resolve(value: number) {
              await releaseItem.promise;
              return value;
            },
          },
        },
      },
      Box: {
        plans: {
          rows: ($box: Box) => $box.rows.items(),
          last: ($box: Box) => $box.rows.get("last"),
          sibling: {
            resolve() {
              events.push("sibling");
              return 7;
            },
          },
          independent: {
            resolve() {
              return 9;
            },
          },
        },
      },
    },
  });
  const response = await grafast({
    schema,
    source:
      "{ box { rows @stream { value } ... @defer { last sibling } ... @defer { independent } } }",
  });
  assert.ok(Symbol.asyncIterator in response);
  const composed = new IncrementalResult();
  try {
    while (composed.data?.box?.independent !== 9) {
      const packet = await response.next();
      assert.ok(!packet.done);
      composed.apply(packet.value);
    }
    assert.deepEqual(events, []);
    releasePage.resolve();
    while (composed.data.box.last !== 42) {
      const packet = await response.next();
      assert.ok(!packet.done);
      composed.apply(packet.value);
    }
    assert.deepEqual(composed.data.box.rows, []);
    releaseItem.resolve();
    for await (const packet of response) composed.apply(packet);
    composed.assertComplete();
    assert.deepEqual(composed.errors, []);
    assert.deepEqual(composed.data, {
      box: { rows: [{ value: 42 }], last: 42, sibling: 7, independent: 9 },
    });
    assert.equal(events[0], "last page");
  } finally {
    releasePage.resolve();
    releaseItem.resolve();
    await response.return(undefined);
  }
});

for (const abort of [false, true])
  it(`closes after the last request with outstanding keyed data (abort: ${abort})`, async () => {
    const events: string[] = [];
    const data = Promise.withResolvers<number[]>();
    const scope = new CollectionScope();
    const controller = new AbortController();
    const execution = new CollectionExecution(
      {
        getFirstPage() {
          throw new Error("Unexpected page request");
        },
        onPrepare() {
          events.push("prepare");
        },
        getData() {
          return data.promise as never;
        },
        onClose() {
          events.push("close");
        },
        onDestroy() {
          events.push("destroy");
        },
      },
      1,
      controller.signal,
      {
        mode: "noPages",
        dataKeys: new Map([["count", "any"]]),
        maxPrefixLength: 0,
      },
      [1],
      scope,
    );
    const pending = execution.readData("count");
    scope.finish();
    assert.deepEqual(events, ["prepare", "close"]);
    if (abort) {
      controller.abort();
      assert.deepEqual(events, ["prepare", "close", "destroy"]);
      const error = new Error("cancelled after close");
      data.reject(error);
      assert.deepEqual(await pending, [flagError(error)]);
    } else {
      data.resolve([42]);
      assert.deepEqual(await pending, [42]);
    }
    scope.finish();
    assert.deepEqual(events, ["prepare", "close", "destroy"]);
  });

it("closes after entering a failing prepare and skips close if prepare was absent", () => {
  const create = (source: MaterializableCollectionSpec<never>) =>
    new CollectionExecution(
      source,
      1,
      new AbortController().signal,
      { mode: "noPages", dataKeys: new Map(), maxPrefixLength: 0 },
      [],
      new CollectionScope(),
    );
  const events: string[] = [];
  const spec = {
    getFirstPage() {
      throw new Error("Unexpected page request");
    },
    onClose() {
      events.push("close");
    },
    onDestroy() {
      events.push("destroy");
    },
  };
  create(spec);
  const error = new Error("prepare failed");
  assert.throws(
    () =>
      create({
        ...spec,
        onPrepare() {
          throw error;
        },
      }),
    error,
  );
  assert.deepEqual(events, ["destroy", "close", "destroy"]);
});

it("closes before destroying a producer with a pending data read", async () => {
  const scope = new CollectionScope();
  const pending = Promise.withResolvers<number[]>();
  const events: string[] = [];
  const execution = new CollectionExecution(
    {
      onPrepare() {},
      getFirstPage: () => assert.fail("Unexpected page request"),
      getData: () => pending.promise,
      onClose: () => events.push("close"),
      onDestroy: () => events.push("destroy"),
    },
    1,
    new AbortController().signal,
    {
      mode: "noPages",
      dataKeys: new Map([["count", "any"]]),
      maxPrefixLength: 0,
    },
    [1],
    scope,
  );
  const count = execution.readData("count");
  scope.finish();
  assert.deepEqual(events, ["close"]);
  pending.resolve([3]);
  assert.deepEqual(await count, [3]);
  assert.deepEqual(events, ["close", "destroy"]);
});

it("destroys once on abort and observes late page and keyed data failures", async () => {
  const controller = new AbortController();
  const pages = Promise.withResolvers<CollectionPage<number>>();
  const data = Promise.withResolvers<number[]>();
  const events: string[] = [];
  const source = {
    meta: undefined,
    onPrepare() {
      events.push("prepare");
    },
    onDestroy() {
      events.push("destroy");
    },
    getFirstPage: () => pages.promise,
    onClose: () => events.push("close"),
    getData() {
      events.push("total");
      return data.promise;
    },
  } satisfies MaterializableCollectionSpec<number, { total: number }>;
  const scope = new CollectionScope();
  const preparation = {
    mode: "streamOnly" as const,
    dataKeys: new Map([["total", "any"]] as const),
    maxPrefixLength: 1,
  };
  const execution = new CollectionExecution(
    source,
    1,
    controller.signal,
    preparation,
    [1, 2],
    scope,
  );
  const pendingRows = execution.openReader(scope).take(1);
  const pendingData = execution.readData("total");
  assert.equal(execution.readData("total"), pendingData);
  let siblingDestroyed = 0;
  new CollectionExecution(
    {
      getFirstPage: () => assert.fail("Unexpected page request"),
      onDestroy: () => siblingDestroyed++,
    },
    1,
    controller.signal,
    preparation,
    [1],
    scope,
  );
  controller.abort();
  assert.equal(siblingDestroyed, 1);
  const failure = new Error("cancelled");
  pages.reject(failure);
  data.reject(failure);
  assert.deepEqual(await pendingRows, [[]]);
  assert.deepEqual(await pendingData, [flagError(failure)]);
  scope.finish();
  assert.deepEqual(events, ["prepare", "total", "close", "destroy"]);
  assert.throws(
    () =>
      new CollectionExecution(
        source,
        1,
        controller.signal,
        preparation,
        [1],
        scope,
      ),
  );
  assert.deepEqual(events, ["prepare", "total", "close", "destroy", "destroy"]);
});

it("projects a deferred full list while its streamed aliases are paused on the initial payload", async () => {
  const tail = Promise.withResolvers<void>();
  let onTail: (() => void) | undefined;
  const projected = Promise.withResolvers<void>();
  const opened: (number | null)[][] = [];
  let readers: string | undefined;
  let destroyed = 0;
  class Rows extends MaterializableCollectionStep<number> {
    execute() {
      return {
        meta: undefined,
        onPrepare(options) {
          readers = options.mode;
        },
        getFirstPage({ requiredPrefixLength }) {
          const hints: (number | null)[] = [requiredPrefixLength];
          opened.push(hints);
          const rows = [10, 20, 30, 40];
          return {
            results: [rows.slice(0, requiredPrefixLength)],
            next({ targetItemCount }) {
              hints.push(targetItemCount);
              onTail?.();
              return tail.promise.then(() => ({
                results: [rows.slice(requiredPrefixLength)],
                next: false as const,
              }));
            },
          };
        },
        getData() {
          throw new Error("Unexpected data request");
        },
        onDestroy() {
          destroyed++;
        },
      } satisfies MaterializableCollectionSpec<number>;
    }
  }
  class Box extends Step<boolean> {
    isSyncAndSafe = true;
    private readonly rowsRef = this.addRef(
      new Rows(),
      "Rows are selected by each list field",
    );
    items() {
      return (this.getRef(this.rowsRef) as Rows).items();
    }
    execute({ indexMap }: ExecutionDetails) {
      return indexMap(() => true);
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { box: Box! } type Box { rows: [Int!]!, allRows: [Int!]!, fast: Int! }",
    objects: {
      Query: { plans: { box: () => new Box() } },
      Box: {
        plans: {
          fast: () => constant(7),
          rows: ($box: Box) => $box.items(),
          allRows: ($box: Box) =>
            lambda($box.items(), (rows) => {
              projected.resolve();
              return rows;
            }),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source: `{ box {
    a: rows @stream(initialCount: 1, label:"a")
    b: rows @stream(initialCount: 2, label:"b")
    ... @defer(label:"all") { c: allRows }
  } }`,
  });
  assert.ok(Symbol.asyncIterator in result);
  const iterator = result[Symbol.asyncIterator]();
  tail.resolve();
  await projected.promise;
  const initial = await iterator.next();
  assert.equal(initial.done, false);
  assert.deepEqual(JSON.parse(JSON.stringify(initial.value.data)), {
    box: { a: [10, 20], b: [10, 20] },
  });
  assert.ok("pending" in initial.value && initial.value.pending !== undefined);
  assert.deepEqual(initial.value.pending.map((p) => p.label).sort(), [
    "a",
    "all",
    "b",
  ]);
  const composed = new IncrementalResult();
  composed.apply(initial.value);
  for (;;) {
    const entry = await iterator.next();
    if (entry.done) break;
    composed.apply(entry.value);
  }
  composed.assertComplete();
  const rows = [10, 20, 30, 40];
  assert.deepEqual(composed.data, { box: { a: rows, b: rows, c: rows } });
  assert.equal(readers, "streamAndMaterialize");
  assert.deepEqual(opened, [[2, Infinity]]);
  assert.equal(destroyed, 1);

  opened.length = 0;
  const ordinary = await grafast({
    schema,
    source: `{ box { a: rows ... @defer { c: rows } } }`,
  });
  assert.ok(Symbol.asyncIterator in ordinary);
  const full = new IncrementalResult();
  for await (const packet of ordinary) full.apply(packet);
  full.assertComplete();
  assert.deepEqual(full.data, { box: { a: rows, c: rows } });
  assert.equal(readers, "materializeOnly");
  assert.deepEqual(opened, [[0, Infinity]]);
  assert.equal(destroyed, 2);

  // Fill the result queue before the deferred full list becomes runnable.
  const draining = Promise.withResolvers<void>();
  onTail = draining.resolve;
  const siblings = Array.from(
    { length: 8 },
    (_, i) => `... @defer { f${i}: fast }`,
  );
  const paused = await grafast({
    schema,
    source: `{ box { rows @stream(initialCount: 2) ${siblings.join(" ")} ... @defer { allRows } } }`,
  });
  assert.ok(Symbol.asyncIterator in paused);
  try {
    await draining.promise;
    const composed = new IncrementalResult();
    for await (const packet of paused) composed.apply(packet);
    composed.assertComplete();
    assert.deepEqual(composed.errors, []);
    assert.deepEqual(composed.data.box.allRows, rows);
    assert.deepEqual(composed.data.box.rows, rows);
    assert.equal(destroyed, 3);
  } finally {
    await paused.return(undefined);
  }
});

it("delivers an overlapping response key once and preserves independent deferred work", async () => {
  let reads = 0;
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { rows: [Row!]!, other: Int! } type Row { x: Int!, y: Int! }",
    objects: {
      Query: {
        plans: {
          rows: () =>
            lambda(constant(1), () => {
              reads++;
              return [{ x: 1, y: 2 }];
            }),
          other: () => constant(3),
        },
      },
    },
  });
  for (const source of [
    `{ ...F @defer(label: "first") ...F ... @defer(label: "other") { rows { y } other } }
     fragment F on Query { rows { x } }`,
    `{ ... @defer(label: "first") { rows { x } } ... @defer(label: "other") { rows { y } other } }`,
  ]) {
    reads = 0;
    const result = await grafast({ schema, source });
    assert.ok(Symbol.asyncIterator in result);
    const packets = [];
    const composed = new IncrementalResult();
    for await (const packet of result) {
      composed.apply(packet);
      packets.push(packet);
    }
    composed.assertComplete();
    const initial = JSON.parse(JSON.stringify(packets[0]));
    assert.deepEqual(
      initial.data,
      source.includes("...F") ? { rows: [{ x: 1 }] } : {},
    );
    assert.deepEqual(
      initial.pending.map((entry: { label: string }) => entry.label).sort(),
      source.includes("...F") ? ["other"] : ["first", "other"],
    );
    assert.deepEqual(composed.data, { rows: [{ x: 1, y: 2 }], other: 3 });
    assert.equal(reads, 1);
  }
});

it("executes shared posts once and batches counts in their deferred layer", async () => {
  const release = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const batches: (readonly number[])[] = [];
  let reads = 0;
  let ids = 0;
  class Counts extends Step<number> {
    isSyncAndSafe = false;
    constructor($post: Step<number>) {
      super();
      this.addDependency($post);
    }
    execute({ indexMap, values: [posts] }: ExecutionDetails) {
      assert.equal(this.layerPlan.reason.type, "defer");
      const batch = indexMap((i) => posts.at(i) as number);
      batches.push(batch);
      started.resolve();
      return release.promise.then(() => batch.map((id) => id * 10));
    }
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { posts: [Post!]! } type Post { id: Int!, commentCount: Int! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          posts: () =>
            lambda(null, () => {
              reads++;
              return [1, 2];
            }),
        },
      },
      Post: {
        plans: {
          id: ($post: Step<number>) =>
            lambda($post, (id) => {
              ids++;
              return id;
            }),
          commentCount: ($post: Step<number>) => new Counts($post),
        },
      },
    },
  });
  try {
    const result = await grafast({
      schema,
      source: `{ posts { id } ... @defer(label: "counts") { posts { id commentCount } } }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    const packets = result[Symbol.asyncIterator]();
    assert.deepEqual(JSON.parse(JSON.stringify((await packets.next()).value)), {
      data: { posts: [{ id: 1 }, { id: 2 }] },
      pending: [{ id: "0", path: [], label: "counts" }],
      hasNext: true,
    });
    await started.promise;
    assert.equal(reads, 1);
    assert.equal(ids, 2);
    assert.deepEqual(batches, [[1, 2]]);
    release.resolve();
    assert.deepEqual(JSON.parse(JSON.stringify((await packets.next()).value)), {
      incremental: [
        { id: "0", subPath: ["posts", 0], data: { commentCount: 10 } },
        { id: "0", subPath: ["posts", 1], data: { commentCount: 20 } },
      ],
      completed: [{ id: "0" }],
      hasNext: false,
    });
    assert.equal((await packets.next()).done, true);
    assert.equal(reads, 1);
    assert.equal(ids, 2);
  } finally {
    release.resolve();
  }
});

it("keeps a synchronous count in the deferred layer", async () => {
  let calls = 0;
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { posts: [Post!]! } type Post { id: Int!, count: Int! }",
    objects: {
      Query: { plans: { posts: () => constant([{ id: 1 }]) } },
      Post: { plans: { count: ($post) => lambda($post, () => ++calls, true) } },
    },
  });
  const result = await grafast({
    schema,
    source: "{ posts { id } ... @defer { posts { count } } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  assert.equal(calls, 0);
  const composed = new IncrementalResult();
  for await (const packet of result) composed.apply(packet);
  composed.assertComplete();
  assert.deepEqual(composed.data, { posts: [{ id: 1, count: 1 }] });
  assert.equal(calls, 1);
});

it("publishes the first ready sibling fragment with their shared posts", async () => {
  const gate = Promise.withResolvers<number>();
  let reads = 0;
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { posts: [Post!]! } type Post { id: Int!, count: Int! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          posts: () =>
            lambda(null, () => {
              reads++;
              return [1];
            }),
        },
      },
      Post: {
        plans: {
          id: ($post: Step<number>) => $post,
          count: ($post: Step<number>) => lambda($post, () => gate.promise),
        },
      },
    },
  });
  try {
    const result = await grafast({
      schema,
      source: `{
      ... @defer(label: "slow") { posts { count } }
      ... @defer(label: "fast") { posts { id } }
    }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    const packets = result[Symbol.asyncIterator]();
    const initial = (await packets.next()).value;
    assert.ok(initial && "pending" in initial && initial.pending);
    assert.deepEqual(JSON.parse(JSON.stringify(initial.data)), {});
    const fast = initial.pending.find((n) => n.label === "fast")!.id;
    const slow = initial.pending.find((n) => n.label === "slow")!.id;
    assert.deepEqual(JSON.parse(JSON.stringify((await packets.next()).value)), {
      incremental: [
        { id: fast, data: { posts: [{}] } },
        { id: fast, subPath: ["posts", 0], data: { id: 1 } },
      ],
      completed: [{ id: fast }],
      hasNext: true,
    });
    gate.resolve(7);
    assert.deepEqual(JSON.parse(JSON.stringify((await packets.next()).value)), {
      incremental: [{ id: slow, subPath: ["posts", 0], data: { count: 7 } }],
      completed: [{ id: slow }],
      hasNext: false,
    });
    assert.equal(reads, 1);
  } finally {
    gate.resolve(7);
  }
});

it("announces a nested fragment after its parent completes at another path", async () => {
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { post: Post!, total: Int! } type Post { id: Int!, count: Int! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          post: () => constant({ id: 1, count: 7 }),
          total: () => constant(1),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source: `{
    post { id }
    ... @defer(label:"outer") { total post { ... @defer(label:"inner") { count } } }
  }`,
  });
  assert.ok(Symbol.asyncIterator in result);
  const packets = [];
  const composed = new IncrementalResult();
  for await (const packet of result) {
    composed.apply(packet);
    packets.push(packet);
  }
  composed.assertComplete();
  assert.deepEqual(JSON.parse(JSON.stringify(packets[0])), {
    data: { post: { id: 1 } },
    pending: [{ id: "0", path: [], label: "outer" }],
    hasNext: true,
  });
  const next = packets.find(
    (packet) =>
      "completed" in packet && packet.completed?.some((c) => c.id === "0"),
  );
  assert.ok(next && "pending" in next);
  assert.deepEqual(
    next.pending?.map((n) => [n.path, n.label]),
    [[["post"], "inner"]],
  );
  assert.deepEqual(composed.data, { post: { id: 1, count: 7 }, total: 1 });
});

it("anchors a ragged defer at each list parent and discards a failed fragment's partial output", async () => {
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { groups: [[Group!]!]! } type Group { posts: [Post!]!, total: Int! } type Post { id: Int!, count: Int! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          groups: () =>
            constant([
              [
                {
                  total: 2,
                  posts: [
                    { id: 1, count: 7 },
                    { id: 2, count: null },
                  ],
                },
                { total: 1, posts: [{ id: 3, count: 8 }] },
                { total: 0, posts: [] },
              ],
            ]),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source: `{ groups { p: posts { id } ... @defer(label:"counts") { total p: posts { count } } } }`,
  });
  assert.ok(Symbol.asyncIterator in result);
  const composed = new IncrementalResult();
  for await (const packet of result) composed.apply(packet);
  composed.assertComplete();
  assert.deepEqual(
    composed.errors.map((error) => error.path),
    [["groups", 0, 0, "p", 1, "count"]],
  );
  assert.deepEqual(composed.data, {
    groups: [
      [
        { p: [{ id: 1 }, { id: 2 }] },
        { p: [{ id: 3, count: 8 }], total: 1 },
        { p: [], total: 0 },
      ],
    ],
  });
});

it("completes a failed fragment while another contribution is pending", async () => {
  const gate = Promise.withResolvers<number>();
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { post: Post!, slow: Int } type Post { id: Int!, count: Int! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          post: () => constant({ id: 1, count: null }),
          slow: () => lambda(null, () => gate.promise),
        },
      },
    },
  });
  try {
    const result = await grafast({
      schema,
      source: "{ post { id } ... @defer { slow post { count } } }",
    });
    assert.ok(Symbol.asyncIterator in result);
    const composed = new IncrementalResult();
    for await (const packet of result) composed.apply(packet);
    composed.assertComplete();
    assert.deepEqual(composed.data, { post: { id: 1 } });
    assert.deepEqual(
      composed.errors.map((error) => error.path),
      [["post", "count"]],
    );
  } finally {
    gate.resolve(0);
  }
});

it("delivers inherited deferred fields with subsequent stream items", async () => {
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { posts: [Post!]! } type Post { id: Int!, count: Int!, title: String }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          posts: () =>
            constant([
              { id: 1, count: 2 },
              { id: 3, count: 4 },
            ]),
        },
      },
    },
  });
  for (const initialCount of [0, 1]) {
    const result = await grafast({
      schema,
      source: `query($n: Int!) {
      posts @stream(initialCount: $n) { id ... @defer(label: "item") { title } }
      ... @defer(label: "counts") { posts @stream(initialCount: $n) { count } }
    }`,
      variableValues: { n: initialCount },
    });
    assert.ok(Symbol.asyncIterator in result);
    const composed = new IncrementalResult();
    const notices = [];
    for await (const packet of result) {
      composed.apply(packet);
      if ("pending" in packet) notices.push(...(packet.pending ?? []));
      if ("incremental" in packet) {
        for (const patch of packet.incremental ?? []) {
          if (patch.items) {
            assert.deepEqual(
              JSON.parse(JSON.stringify(patch.items)),
              [
                { id: 1, count: 2 },
                { id: 3, count: 4 },
              ].slice(initialCount),
            );
          }
        }
      }
    }
    composed.assertComplete();
    assert.equal(
      notices.filter((notice) => notice.label === "counts").length,
      initialCount,
    );
    assert.equal(notices.filter((notice) => notice.label === "item").length, 2);
  }
});

it("reports an invalid stream count at its own alias", async () => {
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: "type Query { values: [Int!] }",
    objects: { Query: { plans: { values: () => constant([1, 2]) } } },
  });
  const result = await grafast({
    schema,
    source: `query($count: Int!) { good: values bad: values @stream(initialCount: $count) }`,
    variableValues: { count: -1 },
  });
  assert.ok(!("next" in result));
  assert.deepEqual(JSON.parse(JSON.stringify(result.data)), {
    good: [1, 2],
    bad: null,
  });
  assert.deepEqual(
    result.errors?.map((error) => error.path),
    [["bad"]],
  );
});

it("destroys a collection returned after its GraphQL request was aborted", async () => {
  const controller = new AbortController();
  const started = Promise.withResolvers<void>();
  const created = Promise.withResolvers<MaterializableCollectionSpec<number>>();
  const destroyed = Promise.withResolvers<void>();
  const calls: string[] = [];
  class Rows extends MaterializableCollectionStep<number> {
    execute({ abortSignal }: ExecutionDetails) {
      started.resolve();
      abortSignal.addEventListener("abort", () => calls.push("abort"));
      return created.promise;
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: "type Query { rows: [Int!] }",
    objects: { Query: { plans: { rows: () => new Rows().items() } } },
  });
  const response = Promise.resolve(
    grafast({
      schema,
      source: "{ rows @stream }",
      abortSignal: controller.signal,
    }),
  );
  await started.promise;
  const error = new Error("client disconnected");
  controller.abort(error);
  await assert.rejects(response, error);
  created.resolve({
    meta: undefined,
    onPrepare: () => calls.push("prepare"),
    getFirstPage() {
      throw new Error("Unexpected reader");
    },
    getData() {
      throw new Error("Unexpected keyed data");
    },
    onDestroy() {
      calls.push("destroy");
      destroyed.resolve();
    },
  } satisfies MaterializableCollectionSpec<number>);
  await destroyed.promise;
  assert.deepEqual(calls, ["abort", "destroy"]);
});

it("executes the streamed projection in batches when another alias needs every item upfront", async () => {
  const gate = Promise.withResolvers<void>();
  let fetches = 0;
  const batches: number[] = [];
  const posts = Array.from({ length: 1001 }, (_, i) => i);
  class Posts extends MaterializableCollectionStep<number> {
    deduplicate(peers: this[]) {
      return peers;
    }
    execute() {
      return {
        getFirstPage() {
          fetches++;
          return { results: [posts], next: false as const };
        },
      };
    }
  }
  class Score extends Step<number> {
    isSyncAndSafe = false;
    constructor(post: Step) {
      super();
      this.addDependency(post);
    }
    execute({ count, values, indexMap }: ExecutionDetails<[number]>) {
      batches.push(count);
      return gate.promise.then(() => indexMap((i) => values[0].at(i) * 2));
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { posts: [Post!]! } type Post { id: Int!, score: Int! }",
    objects: {
      Query: { plans: { posts: () => new Posts().items() } },
      Post: {
        plans: { id: ($post) => $post, score: ($post) => new Score($post) },
      },
    },
  });
  const result = await grafast({
    schema,
    source: "{ posts { id } scores: posts @stream { score } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  const iterator = result[Symbol.asyncIterator]();
  const composed = new IncrementalResult();
  try {
    composed.apply((await iterator.next()).value!);
    assert.equal(composed.data.posts.length, 1001);
    assert.deepEqual(composed.data.scores, []);
    gate.resolve();
    for await (const packet of result) composed.apply(packet);
    composed.assertComplete();
    assert.deepEqual(composed.errors, []);
    assert.deepEqual(batches, [1000, 1]);
    assert.equal(fetches, 1);
  } finally {
    gate.resolve();
    await iterator.return?.();
  }
});

it("deduplicates a lookup across stream branches and executes branch-exclusive work in its branch", async () => {
  const pageReads: string[] = [];
  const lookups: number[] = [];
  const branchSizes: number[] = [];
  const gate = Promise.withResolvers<void>();
  class Posts extends MaterializableCollectionStep<number> {
    deduplicate(peers: this[]) {
      return peers;
    }
    execute(): MaterializableCollectionSpec<number> {
      return {
        getFirstPage({ requiredPrefixLength }) {
          assert.equal(requiredPrefixLength, 0);
          pageReads.push("prefix");
          return {
            results: [[]],
            next() {
              pageReads.push("tail");
              return { results: [[10, 20]], next: false };
            },
          };
        },
      };
    }
  }
  class Author extends MaterializableCollectionStep<never, { id: number }> {
    constructor(post: Step) {
      super();
      this.addDependency(post);
    }
    deduplicate(peers: this[]) {
      return peers;
    }
    execute({ count, indexMap, values }: ExecutionDetails<[number]>) {
      assert.equal(this.layerPlan.reason.type, "listItem");
      assert.equal(this.dependents.length, 1);
      return {
        getFirstPage() {
          throw new Error("Only the author ID was selected");
        },
        getData(key) {
          assert.equal(key, "id");
          lookups.push(count);
          return Promise.resolve(indexMap((i) => values[0].at(i) + 1));
        },
      } satisfies MaterializableCollectionSpec<never, { id: number }>;
    }
  }
  class Score extends Step<number> {
    isSyncAndSafe = false;
    constructor(author: Step) {
      super();
      this.addDependency(author);
    }
    execute({ count, indexMap, values }: ExecutionDetails<[number]>) {
      assert.equal(this.layerPlan.reason.type, "streamBranch");
      branchSizes.push(count);
      return gate.promise.then(() => indexMap((i) => 2 * values[0].at(i)));
    }
  }
  class Unit extends Step<string> {
    isSyncAndSafe = false;
    execute() {
      assert.equal(this.layerPlan.reason.type, "streamBranch");
      return gate.promise.then(() => ["points"]);
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { posts: [Post!]! } type Post { authorId: Int!, authorScore: Int!, unit: String! }",
    objects: {
      Query: { plans: { posts: () => new Posts().items() } },
      Post: {
        plans: {
          authorId: ($post) => new Author($post).get("id"),
          authorScore: ($post) => new Score(new Author($post).get("id")),
          unit: () => new Unit(),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source:
      "{ ids: posts @stream { authorId } scores: posts @stream { authorScore unit } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  const iterator = result[Symbol.asyncIterator]();
  const composed = new IncrementalResult();
  try {
    composed.apply((await iterator.next()).value!);
    composed.apply((await iterator.next()).value!);
    assert.deepEqual(composed.data, {
      ids: [{ authorId: 11 }, { authorId: 21 }],
      scores: [],
    });
    assert.deepEqual(pageReads, ["prefix", "tail"]);
    assert.deepEqual(lookups, [2]);
    assert.deepEqual(branchSizes, [2]);
    gate.resolve();
    for await (const packet of result) composed.apply(packet);
    composed.assertComplete();
    assert.deepEqual(composed.errors, []);
    assert.deepEqual(composed.data.scores, [
      { authorScore: 22, unit: "points" },
      { authorScore: 42, unit: "points" },
    ]);
  } finally {
    gate.resolve();
    await iterator.return?.();
  }
});

for (const [early, delayed, bothDeferred, failLookup = false] of [
  [0, 0, false],
  [0, 2, false],
  [2, 1, false],
  [2, 4, false],
  [1, 3, true],
  [1, 4, false, true],
] as const) {
  it(`reuses shared item computations for streamed prefixes ${early} and deferred ${delayed}${failLookup ? " with a flagged author" : ""}`, async () => {
    const pageReads: number[] = [];
    const lookedUp: number[] = [];
    const deferredWork: number[] = [];
    const destroyed: number[] = [];
    class Posts extends MaterializableCollectionStep<number> {
      execute(): MaterializableCollectionSpec<number> {
        let id = 0;
        function next(): CollectionPage<number> {
          pageReads.push(++id);
          return { results: [[id]], next: id < 5 ? next : false };
        }
        return {
          getFirstPage({ requiredPrefixLength }) {
            assert.equal(requiredPrefixLength, Math.max(early, delayed));
            const items = Array.from(
              { length: requiredPrefixLength },
              () => ++id,
            );
            pageReads.push(...items);
            return { results: [items], next };
          },
        };
      }
    }
    class Box extends Step<boolean> {
      isSyncAndSafe = true;
      private readonly postsRef: number | null;
      constructor() {
        super();
        this.postsRef = this.addRef(
          new Posts(),
          "Both fields select the same posts",
        );
      }
      posts() {
        return (this.getRef(this.postsRef) as Posts).items();
      }
      execute() {
        return [true];
      }
    }
    class Author extends MaterializableCollectionStep<
      never,
      { id: number; adjustment: number }
    > {
      constructor(post: Step<number>) {
        super();
        this.addDependency(post);
      }
      deduplicate(peers: this[]) {
        return peers;
      }
      execute({
        indexMap,
        values,
      }: ExecutionDetails<[number]>): MaterializableCollectionSpec<
        never,
        { id: number; adjustment: number }
      > {
        const ids = indexMap((i) => values[0].at(i));
        lookedUp.push(...ids);
        return {
          getFirstPage() {
            throw new Error("Only keyed author data was selected");
          },
          getData(key) {
            return Promise.resolve(
              ids.map((id) => {
                if (key !== "id") return 1;
                return failLookup && id === 3
                  ? flagError(new Error("Unknown author"))
                  : id * 10;
              }),
            );
          },
          onDestroy() {
            destroyed.push(...ids);
          },
        };
      }
    }
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { box: Box! } type Box { posts: [Post!]!, scores: [Int]! } type Post { authorId: Int }",
      objects: {
        Query: { plans: { box: () => new Box() } },
        Box: {
          plans: {
            posts: (box: Box) => box.posts(),
            scores: (box: Box) => {
              const factor = lambda(box, () => Promise.resolve(2));
              return each(box.posts(), (post) => {
                const author = new Author(post);
                return lambda(
                  [author.get("id"), author.get("adjustment"), factor],
                  ([id, adjustment, scale]) => {
                    deferredWork.push(id);
                    return scale * id + adjustment;
                  },
                );
              });
            },
          },
        },
        Post: {
          plans: {
            authorId: (post: Step<number>) => new Author(post).get("id"),
          },
        },
      },
    });
    const earlyField = `a: posts @stream(initialCount:${early}) { authorId }`;
    const result = await grafast({
      schema,
      source: `{ box { ${bothDeferred ? `... @defer { ${earlyField} }` : earlyField} ... @defer { b: scores @stream(initialCount:${delayed}) } } }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    const composed = new IncrementalResult();
    for await (const payload of result) composed.apply(payload);
    composed.assertComplete();
    if (failLookup) {
      assert.deepEqual(composed.errors.map((error) => error.path).sort(), [
        ["box", "a", 2, "authorId"],
        ["box", "b", 2],
      ]);
      assert.ok(
        composed.errors.every((error) => error.message === "Unknown author"),
      );
    } else {
      assert.deepEqual(composed.errors, []);
    }
    assert.deepEqual(pageReads, [1, 2, 3, 4, 5]);
    assert.deepEqual(composed.data.box, {
      a: pageReads.map((id) => ({
        authorId: failLookup && id === 3 ? null : id * 10,
      })),
      b: pageReads.map((id) => (failLookup && id === 3 ? null : id * 20 + 1)),
    });
    assert.deepEqual(
      deferredWork,
      failLookup ? [10, 20, 40, 50] : [10, 20, 30, 40, 50],
    );
    assert.deepEqual(lookedUp, pageReads);
    assert.deepEqual(
      destroyed.sort((a, z) => a - z),
      pageReads,
    );
  });
}

for (const nested of [false, true]) {
  it(`publishes ready IDs before counts and finishes both projections before the next stream batch (child list: ${nested})`, async () => {
    const gate = Promise.withResolvers<void>();
    const batches: number[] = [];
    class Counts extends Step<number> {
      isSyncAndSafe = false;
      constructor(item: Step) {
        super();
        this.addDependency(item);
      }
      execute({ count, values, indexMap }: ExecutionDetails<[number]>) {
        batches.push(count);
        return nested
          ? indexMap((i) => gate.promise.then(() => values[0].at(i) * 10))
          : gate.promise.then(() => indexMap((i) => values[0].at(i) * 10));
      }
    }
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { posts: [Post!]! } type Post { id: Int!, count: Int!, children: [Post!]!, empty: [Post!]! }",
      objects: {
        Query: {
          plans: {
            posts: () => constant(Array.from({ length: 1001 }, (_, i) => i)),
          },
        },
        Post: {
          plans: {
            id: ($post) => $post,
            count: ($post) => new Counts($post),
            children: ($post) => lambda($post, (id) => [id], true),
            empty: ($post) => lambda($post, () => [], true),
          },
        },
      },
    });
    const response = await grafast({
      schema,
      source: nested
        ? "{ ids: posts @stream { children { id } empty { id } } counts: posts @stream { children { count } } }"
        : "{ ids: posts @stream { id } counts: posts @stream { count } }",
    });
    assert.ok(Symbol.asyncIterator in response);
    const iterator = response[Symbol.asyncIterator]();
    const composed = new IncrementalResult();
    try {
      composed.apply((await iterator.next()).value!);
      composed.apply((await iterator.next()).value!);
      assert.equal(composed.data.ids.length, 1000);
      assert.equal(composed.data.counts.length, 0);
      assert.deepEqual(batches, [1000]);
      gate.resolve();
      for await (const packet of response) composed.apply(packet);
      composed.assertComplete();
      assert.deepEqual(composed.errors, []);
      const ids = composed.data.ids[1000];
      const counts = composed.data.counts[1000];
      if (nested) assert.deepEqual(ids.empty, []);
      assert.equal((nested ? ids.children[0] : ids).id, 1000);
      assert.equal((nested ? counts.children[0] : counts).count, 10000);
      assert.deepEqual(batches, [1000, 1]);
    } finally {
      gate.resolve();
      await iterator.return?.();
    }
  });
}

for (const separateTypes of [false, true]) {
  it(`routes streamed items and deferred keys through 2 abstract types (separate producers: ${separateTypes})`, async () => {
    const groups = [
      {
        kind: "Team",
        members: [
          { kind: "Admin", id: 1 },
          { kind: "Guest", id: 2 },
        ],
      },
      {
        kind: "Club",
        members: [
          { kind: "Guest", id: 3 },
          { kind: "Admin", id: 4 },
        ],
      },
    ];
    type Member = (typeof groups)[number]["members"][number];
    const invocations: {
      ids: readonly number[];
      pages: number;
      data: number;
    }[] = [];
    class Values extends MaterializableCollectionStep<
      number,
      { last: number }
    > {
      constructor(input: Step<Member>) {
        super();
        this.addDependency(input);
      }
      execute({
        indexMap,
        values: [input],
      }: ExecutionDetails<[Member]>): MaterializableCollectionSpec<
        number,
        { last: number }
      > {
        const ids = indexMap((i) => input.at(i).id);
        const record = { ids, pages: 0, data: 0 };
        invocations.push(record);
        return {
          getFirstPage({ requiredPrefixLength, targetItemCount }) {
            assert.equal(++record.pages, 1);
            if (targetItemCount === Infinity)
              return { results: ids.map((id) => [id, id * 10]), next: false };
            assert.equal(requiredPrefixLength, 1);
            return {
              results: ids.map((id) => [id]),
              next: () => ({
                results: ids.map((id) => [id * 10]),
                next: false,
              }),
            };
          },
          getData() {
            assert.equal(++record.data, 1);
            return ids.map((id) => id * 10);
          },
        };
      }
    }
    class MemberStep extends Step<Member> {
      isSyncAndSafe = true;
      constructor(input: Step<Member>) {
        super();
        this.addDependency(input);
      }
      collection() {
        return this.withMyLayerPlan(() =>
          this.cacheStep("values", "", () => new Values(this)),
        );
      }
      execute({ values: [members], indexMap }: ExecutionDetails<[Member]>) {
        return indexMap((i) => members.at(i));
      }
    }
    const fields = {
      values: (member: MemberStep) => member.collection().items(),
      last: (member: MemberStep) => member.collection().get("last"),
    };
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs: `
        interface Group { members: [Member!]! }
        type Team implements Group { members: [Member!]! }
        type Club implements Group { members: [Member!]! }
        interface Member { values: [Int!]!, last: Int! }
        type Admin implements Member { values: [Int!]!, last: Int! }
        type Guest implements Member { values: [Int!]!, last: Int! }
        type Query { groups: [Group!]! }
      `,
      interfaces: {
        Group: {
          planType($input: Step<(typeof groups)[number]>) {
            return {
              $__typename: access($input, "kind"),
              planForType: () => $input,
            };
          },
        },
        Member: {
          planType($input: Step<Member>) {
            const shared = separateTypes ? null : new MemberStep($input);
            return {
              $__typename: access($input, "kind"),
              planForType: () => shared ?? new MemberStep($input),
            };
          },
        },
      },
      objects: {
        Query: { plans: { groups: () => constant(groups) } },
        Team: {
          plans: {
            members: (group: Step<(typeof groups)[number]>) =>
              access(group, "members"),
          },
        },
        Club: {
          plans: {
            members: (group: Step<(typeof groups)[number]>) =>
              access(group, "members"),
          },
        },
        Admin: { plans: fields },
        Guest: { plans: fields },
      },
    });
    const doc = (incremental: boolean) =>
      `{ groups { __typename members { __typename values ${incremental ? "@stream(initialCount: 1) ... @defer { last }" : "last"} } } }`;
    const ordinary = await grafast({ schema, source: doc(false) });
    assert.ok(!(Symbol.asyncIterator in ordinary));
    assert.equal(ordinary.errors, undefined);
    invocations.length = 0;
    const stream = await grafast({ schema, source: doc(true) });
    assert.ok(Symbol.asyncIterator in stream);
    const composed = new IncrementalResult();
    for await (const packet of stream) composed.apply(packet);
    composed.assertComplete();
    assert.deepEqual(composed.errors, []);
    assert.deepEqual(composed.data, JSON.parse(JSON.stringify(ordinary.data)));
    assert.deepEqual(
      composed.data.groups,
      groups.map((group) => ({
        __typename: group.kind,
        members: group.members.map(({ kind, id }) => ({
          __typename: kind,
          values: [id, id * 10],
          last: id * 10,
        })),
      })),
    );
    assert.ok(
      invocations.every(({ pages, data }) => pages === 1 && data === 1),
    );
    assert.deepEqual(
      invocations.map(({ ids }) => ids).sort((a, z) => a[0] - z[0]),
      separateTypes
        ? [
            [1, 4],
            [2, 3],
          ]
        : [[1, 2, 3, 4]],
    );
  });
}

it("composes seeded uneven page partitions in every collection mode", async () => {
  for (let seed = 1; seed <= 32; seed++) {
    let state = seed;
    const pick = (max: number) => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
      return Math.floor((state / 0x100000000) * max);
    };
    const lists = [
      null,
      [],
      ...Array.from({ length: 4 }, (_, i) =>
        Array.from({ length: pick(22) }, (_, j) => i * 100 + j),
      ),
    ];
    const initial = lists.map((list) =>
      list === null ? null : list.slice(0, pick(list.length + 1)),
    );
    const offsets = initial.map((rows) => rows?.length ?? 0);
    const open = [1, 2, 3, 4, 5];
    const pages = [initial];
    while (open.length > 0) {
      const position = pick(open.length);
      const i = open[position];
      const rows = lists[i]!;
      const page = lists.map((): number[] | null => []);
      if (offsets[i] === rows.length) {
        page[i] = null;
        open.splice(position, 1);
      } else {
        page[i] = rows.slice(offsets[i], offsets[i] + 1 + pick(5));
        offsets[i] += page[i].length;
      }
      pages.push(page);
    }
    for (const mode of [
      "noPages",
      "materializeOnly",
      "streamOnly",
      "streamAndMaterialize",
      "streamWithReplay",
    ] as const) {
      const diagnostic = JSON.stringify({ seed, mode, pages });
      let index = 0;
      const next = (): CollectionPage<number> => ({
        results: pages[index++],
        next: index === pages.length ? false : next,
      });
      const scope = new CollectionScope();
      const execution = new CollectionExecution(
        {
          getFirstPage: next,
          getData: () => lists.map((list) => list?.length),
        },
        lists.length,
        new AbortController().signal,
        { mode, maxPrefixLength: 0, dataKeys: new Map([["length", "any"]]) },
        [1, 2],
        scope,
        mode === "streamWithReplay" ? 2 : 1,
      );
      assert.deepEqual(
        await execution.readData("length"),
        lists.map((list) => list?.length),
        diagnostic,
      );
      if (mode === "materializeOnly") {
        assert.deepEqual(await execution.fullRows(scope), lists, diagnostic);
      } else if (mode !== "noPages") {
        const consume = async (reader: CollectionReader<number>) => {
          const prefix = await reader.take(0);
          const actual = prefix.map((rows) =>
            Array.isArray(rows) ? rows.slice() : null,
          );
          while (lists.some((_, i) => reader.hasMore(i))) {
            const batch = await reader.nextBatch();
            batch.forEach((rows, i) => {
              if (Array.isArray(rows)) actual[i]?.push(...rows);
            });
          }
          assert.deepEqual(actual, lists, diagnostic);
        };
        const reader = execution.openReader(
          scope,
          mode === "streamAndMaterialize",
        );
        const delayed =
          mode === "streamWithReplay" ? execution.openReader(scope) : null;
        await consume(reader);
        if (delayed !== null) await consume(delayed);
        if (mode === "streamAndMaterialize")
          assert.deepEqual(await execution.fullRows(scope), lists, diagnostic);
      }
      assert.equal(index, mode === "noPages" ? 0 : pages.length, diagnostic);
      scope.finish();
    }
  }
});

for (const boundary of [
  "producer",
  "first page",
  "continuation",
  "keyed data",
  "projection",
  "replay",
] as const) {
  it(`cancels concurrent pulls during ${boundary}`, async () => {
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<never>();
    let destroyed = 0;
    function block() {
      entered.resolve();
      return gate.promise;
    }
    class Rows extends MaterializableCollectionStep<number, { total: number }> {
      execute():
        | MaterializableCollectionSpec<number, { total: number }>
        | Promise<MaterializableCollectionSpec<number, { total: number }>> {
        const spec: MaterializableCollectionSpec<number, { total: number }> = {
          getFirstPage() {
            if (boundary === "first page") return block();
            return {
              results: [[1]],
              next() {
                if (boundary === "continuation") return block();
                return { results: [[2]], next: false };
              },
            };
          },
          getData: block,
          onDestroy() {
            destroyed++;
          },
        };
        if (boundary === "producer") {
          entered.resolve();
          return gate.promise.catch(() => spec);
        }
        return spec;
      }
    }
    const select = () => new Rows();
    class Box extends Step<boolean> {
      isSyncAndSafe = true;
      rows() {
        return boundary === "replay"
          ? this.withMyLayerPlan(() => this.cacheStep("rows", "", select))
          : select();
      }
      execute({ indexMap }: ExecutionDetails) {
        return indexMap(() => true);
      }
    }
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { box: Box } type Box { rows: [Item], total: Int, slow: Int } type Item { id: Int, slow: Int }",
      objects: {
        Query: { plans: { box: () => new Box() } },
        Box: {
          plans: {
            rows: ($box: Box) => $box.rows().items(),
            total: ($box: Box) => $box.rows().get("total"),
            slow: ($box) => lambda($box, block),
          },
        },
        Item: {
          plans: {
            id: ($item) => $item,
            slow: ($item) => lambda($item, block),
          },
        },
      },
    });
    const fields =
      boundary === "keyed data"
        ? "... @defer { total }"
        : boundary === "projection"
          ? "... @defer { slow }"
          : boundary === "replay"
            ? "rows @stream { id } ... @defer { delayed: rows @stream { slow } }"
            : "... @defer { rows @stream { id } }";
    const response = await grafast({
      schema,
      source: `{ box { __typename ${fields} } }`,
    });
    assert.ok(Symbol.asyncIterator in response);
    const initial = await response.next();
    assert.equal(initial.done, false);
    const drain = async () => {
      while (!(await response.next()).done) {
        /* pull ready packets */
      }
    };
    const pulls = [drain(), drain(), drain()];
    try {
      await entered.promise;
      await response.return(undefined);
      await Promise.all(pulls);
      assert.equal((await response.next()).done, true);
    } finally {
      gate.reject(new Error("late failure"));
      await response.return(undefined);
    }
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(destroyed, boundary === "projection" ? 0 : 1);
  });
}
