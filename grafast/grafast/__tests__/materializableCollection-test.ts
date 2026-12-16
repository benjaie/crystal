import { strict as assert } from "node:assert";

import { IncrementalResult } from "@localrepo/test-helpers";
import { parse } from "graphql";
import { it } from "mocha";

import {
  CollectionExecution,
  CollectionScope,
} from "../dist/engine/CollectionExecution.js";
import type {
  AsyncExecutionResult,
  CollectionPage,
  CollectionPreparation,
  ExecutionDetails,
  MaterializableCollectionSpec,
  PromiseOrDirect,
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
import { endResult } from "./incrementalUtils.ts";

type Data = { first: number; last: number };
type RowsSpec = MaterializableCollectionSpec<number, Data, string>;

function makeRowsSchema(
  produce: (details: ExecutionDetails<[number]>) => PromiseOrDirect<RowsSpec>,
  parents = [10, 20],
  slow: () => PromiseOrDirect<number> = () => 7,
) {
  class Rows extends MaterializableCollectionStep<number, Data, string> {
    constructor(parent: Step<number>) {
      super();
      this.addDependency(parent);
    }
    deduplicate(peers: this[]) {
      return peers;
    }
    dataHint(key: keyof Data) {
      return key === "first" ? "firstItem" : "complete";
    }
    execute(details: ExecutionDetails<[number]>) {
      return produce(details);
    }
  }
  // Create each selection independently. Aliases and deferred fields for the
  // same parent should share a producer once the planner deduplicates them.
  const rows = (parent: Step<number>) =>
    parent.withLayerPlan(() => new Rows(parent));
  return makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: `
      type Query { box: Box!, parents: [Box!]!, slow: Int }
      type Box {
        rows: [Int!]
        name: String
        first: Int
        last: Int
        doubledLast: Int
        ready: Boolean
      }
    `,
    objects: {
      Query: {
        plans: {
          box: () => constant(1),
          parents: () => constant(parents),
          slow: () => lambda(null, slow),
        },
      },
      Box: {
        plans: {
          rows: ($box) => rows($box).items(),
          name: ($box) => rows($box).getMeta(),
          first: ($box) => rows($box).get("first"),
          last: ($box) => rows($box).get("last"),
          doubledLast: ($box) =>
            lambda(rows($box).get("last"), (value) => 2 * value, true),
          ready: ($box) => lambda(rows($box), () => true),
        },
      },
    },
  });
}

async function finish(
  response: AsyncIterable<AsyncExecutionResult>,
  composed = new IncrementalResult(),
) {
  for await (const packet of response) composed.apply(packet);
  composed.assertComplete();
  assert.deepEqual(composed.errors, []);
  return composed.data;
}

it("shares one lazy batch for single-page rows, metadata and keyed selections", async () => {
  const events: string[] = [];
  const schema = makeRowsSchema(({ count }) => {
    const source = new SinglePageCollection<number[], number, Data, string>(
      count,
      "posts",
      async () => {
        events.push("read");
        return [
          [1, 2],
          [3, 4],
        ];
      },
      {
        items: (entry) => entry,
        data: (entry, key) => (key === "first" ? entry[0] : entry[1]),
      },
    );
    return Object.assign(source, {
      onPrepare: () => events.push("prepare"),
      onClose: () => events.push("close"),
      onDestroy: () => events.push("destroy"),
    });
  });
  const result = await grafast({
    schema,
    source: "{ parents { first rows last name } }",
  });
  assert.deepEqual(structuredClone(result), {
    data: {
      parents: [
        { first: 1, rows: [1, 2], last: 2, name: "posts" },
        { first: 3, rows: [3, 4], last: 4, name: "posts" },
      ],
    },
  });
  assert.deepEqual(events, ["prepare", "read", "close", "destroy"]);
});

it("executes a synchronous batch with just getFirstPage", () => {
  let calls = 0;
  const schema = makeRowsSchema(({ values: [ids], indexMap }) => ({
    getFirstPage() {
      calls++;
      return { results: indexMap((i) => [ids.at(i)]), next: false };
    },
  }));
  const result = grafastSync({
    schema,
    source: "{ parents { rows name last } }",
  });
  assert.deepEqual(structuredClone(result), {
    data: {
      parents: [
        { rows: [10], name: null, last: null },
        { rows: [20], name: null, last: null },
      ],
    },
  });
  assert.equal(calls, 1);
});

it("composes uneven pages, including a null list and a page that only closes a list", async () => {
  const alice = Array.from({ length: 750 }, (_, i) => i);
  const bob = alice.map((id) => id + 1000);
  const lists = [alice, [...bob, 2000, 2001], null, []];
  const pages = [
    [[], [], null, []],
    [alice, bob, null, []],
    [null, [], null, []],
    [null, [2000], null, null],
    [[99], [2001], null, null],
  ];
  let reads = 0;
  const schema = makeRowsSchema(() => {
    function next(this: void): CollectionPage<number> {
      assert.equal(this, undefined);
      const results = pages[reads++];
      return { results, next: reads === pages.length ? false : next };
    }
    return {
      getFirstPage({ requiredPrefixLength }) {
        assert.equal(requiredPrefixLength, 0);
        return next();
      },
    };
  }, [1, 2, 3, 4]);
  for (const fields of [
    "rows",
    "rows @stream",
    "rows @stream ... @defer { copy: rows }",
    "rows @stream ... @defer { copy: rows @stream }",
  ]) {
    reads = 0;
    const result = await endResult(
      grafast({ schema, source: `{ parents { ${fields} } }` }),
    );
    assert.equal(result.errors, undefined, fields);
    assert.deepEqual(
      structuredClone(result.data),
      {
        parents: lists.map((rows) =>
          fields.includes("copy") ? { rows, copy: rows } : { rows },
        ),
      },
      fields,
    );
    assert.equal(reads, pages.length, fields);
  }
});

it("delivers the full prefix per parent even when their total exceeds a stream batch", async () => {
  const rows = Array.from({ length: 601 }, (_, i) => i);
  const schema = makeRowsSchema(
    () => ({
      getFirstPage({ requiredPrefixLength }) {
        assert.equal(requiredPrefixLength, 600);
        return {
          results: [rows, rows, [1]],
          // Only the first two lists can still receive rows.
          next: () => ({ results: [[601], [601], [99]], next: false }),
        };
      },
    }),
    [1, 2, 3],
  );
  const result = await grafast({
    schema,
    source: "{ parents { rows @stream(initialCount: 600) } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  const composed = new IncrementalResult();
  composed.apply((await result.next()).value!);
  assert.deepEqual(composed.data.parents, [
    { rows: rows.slice(0, 600) },
    { rows: rows.slice(0, 600) },
    { rows: [1] },
  ]);
  assert.deepEqual((await finish(result, composed)).parents, [
    { rows: [...rows, 601] },
    { rows: [...rows, 601] },
    { rows: [1] },
  ]);
});

it("rejects a repeated closure as no progress and preserves the completed list", () => {
  const schema = makeRowsSchema(() => ({
    getFirstPage: () => ({
      results: [[1], []],
      next: () => ({
        results: [null, []],
        next: () => ({ results: [null, []], next: () => assert.fail() }),
      }),
    }),
  }));
  const result = grafastSync({ schema, source: "{ parents { rows } }" });
  assert.deepEqual(structuredClone(result.data), {
    parents: [{ rows: [1] }, { rows: null }],
  });
  assert.deepEqual(
    result.errors?.map((error) => error.path),
    [["parents", 1, "rows"]],
  );
  assert.match(result.errors![0].message, /no progress/);
});

it("shares a failed continuation with a delayed consumer and preserves closed lists and known boundaries", async () => {
  let reads = 0;
  const schema = makeRowsSchema(() => ({
    async getFirstPage() {
      reads++;
      return {
        results: [[10], [20]],
        next() {
          reads++;
          return {
            results: [null, [21]],
            async next() {
              reads++;
              throw new Error("page failed");
            },
          };
        },
      };
    },
    getData: () => [10, 21],
  }));
  for (const directive of ["", "@stream"]) {
    reads = 0;
    const result = await grafast({
      schema,
      source: `{ parents { rows @stream ... @defer { last copy: rows ${directive} } } }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    const composed = new IncrementalResult();
    const failed = [];
    for await (const packet of result) {
      composed.apply(packet);
      if ("completed" in packet) {
        for (const entry of packet.completed ?? []) {
          for (const error of entry.errors ?? []) {
            failed.push(error.path);
          }
        }
      }
    }
    composed.assertComplete();
    const rows = ["parents", 1, "rows"];
    const copy = ["parents", 1, "copy"];
    assert.deepEqual(failed.sort(), directive ? [copy, rows] : [rows]);
    assert.deepEqual(composed.errors.map((error) => error.path).sort(), [
      copy,
      rows,
    ]);
    assert.deepEqual(composed.data.parents, [
      { rows: [10], copy: [10], last: 10 },
      { rows: [20, 21], copy: directive ? [20, 21] : null, last: 21 },
    ]);
    assert.equal(reads, 3);
  }
});

it("drains a failed stream for a surviving boundary selection only", async () => {
  const events: string[] = [];
  const schema = makeRowsSchema(() => ({
    getFirstPage: () => ({
      results: [[]],
      next: () => ({
        results: [[flagError(new Error("invalid item"))]],
        next({ targetItemCount }) {
          assert.equal(targetItemCount, null);
          events.push("tail");
          return { results: [[2]], next: false };
        },
      }),
    }),
    getData() {
      events.push("last");
      return [2];
    },
    onDestroy: () => events.push("destroy"),
  }));
  for (const read of [false, true]) {
    events.length = 0;
    const result = await endResult(
      grafast({
        schema,
        source: `{ box { rows @stream ... @defer { last @include(if: ${read}) } } }`,
        onError: "PROPAGATE",
      }),
    );
    assert.deepEqual(
      result.errors?.map((error) => error.path),
      [["box", "rows", 0]],
    );
    assert.deepEqual(
      result.data?.box,
      read ? { rows: [], last: 2 } : { rows: [] },
    );
    assert.deepEqual(events, read ? ["tail", "last", "destroy"] : ["destroy"]);
  }
});

it("advertises the mode, prefix ceiling and earliest keyed-data use across delivery groups", async () => {
  let prepared: CollectionPreparation<Data> | undefined;
  let firstPage: number | undefined;
  let completed = false;
  let failTail = false;
  const calls: string[] = [];
  const schema = makeRowsSchema(() => ({
    onPrepare(options) {
      prepared = options;
    },
    async getFirstPage({ requiredPrefixLength }) {
      assert.ok(prepared);
      assert.equal(firstPage, undefined);
      await Promise.resolve();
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
      return [key === "first" ? 1 : 3];
    },
  }));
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
    if (selection === directAndStreamed) {
      assert.ok(Symbol.asyncIterator in response);
      const composed = new IncrementalResult();
      composed.apply((await response.next()).value!);
      assert.deepEqual(composed.data, { box: { ready: true, rows: [1] } });
      assert.deepEqual(await finish(response, composed), {
        box: { ready: true, rows: [1, 2, 3] },
      });
    } else {
      assert.equal((await endResult(response)).errors, undefined, selection);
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
  assert.deepEqual(structuredClone(failed.data), {
    box: { ready: null, first: 1 },
  });
});

it("shares a failed first read with a deferred full list", async () => {
  let opened = 0;
  const schema = makeRowsSchema(() => ({
    getFirstPage() {
      opened++;
      throw new Error("cannot open collection");
    },
  }));
  const result = await endResult(
    grafast({
      schema,
      source: "{ box { rows @stream ... @defer { copy: rows } } }",
    }),
  );
  assert.deepEqual(result.data, { box: { rows: null, copy: null } });
  assert.deepEqual(result.errors?.map((error) => error.path).sort(), [
    ["box", "copy"],
    ["box", "rows"],
  ]);
  assert.equal(opened, 1);
});

it("closes a rejected export before destruction and skips close without preparation", async () => {
  const events: string[] = [];
  const schema = makeRowsSchema(() => ({
    onPrepare({ mode }) {
      if (mode !== "streamOnly") {
        throw new Error("requires a single stream");
      }
    },
    getFirstPage: () => assert.fail("Unexpected page request"),
    onClose: () => events.push("close"),
    onDestroy: () => events.push("destroy"),
  }));
  const rejected = await endResult(
    grafast({
      schema,
      source: "{ box { rows @stream ... @defer { copy: rows } } }",
    }),
  );
  assert.equal(rejected.errors?.[0].message, "requires a single stream");
  assert.deepEqual(events, ["close", "destroy"]);
  const ordinary = makeRowsSchema(() => ({
    getFirstPage: () => ({ results: [[1]], next: false }),
    onClose: () => events.push("close"),
    onDestroy: () => events.push("destroy"),
  }));
  const result = grafastSync({ schema: ordinary, source: "{ box { rows } }" });
  assert.equal(result.errors, undefined);
  assert.deepEqual(events, ["close", "destroy", "destroy"]);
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
      assert.deepEqual(await finish(result), { rows: [1, 2] });
    }
  }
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
                : lambda(rows.items(), (value) => value!.length, true);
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

it("releases a producer after deferred metadata and shared keyed reads while an unrelated defer waits", async () => {
  const release = Promise.withResolvers<number>();
  const events: string[] = [];
  const schema = makeRowsSchema(
    () => ({
      meta: "posts",
      getFirstPage: () => ({
        results: [[]],
        next: () => ({ results: [[1, 2]], next: false }),
      }),
      getData(key) {
        events.push(key);
        return [2];
      },
      onDestroy: () => events.push("destroy"),
    }),
    undefined,
    () => release.promise,
  );
  const result = await grafast({
    schema,
    source:
      "{ box { rows @stream ... @defer { name last again: last } } ... @defer { slow } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  const composed = new IncrementalResult();
  try {
    while (
      composed.data?.box.again !== 2 ||
      composed.data.box.rows.length !== 2
    ) {
      const entry = await result.next();
      assert.equal(entry.done, false);
      composed.apply(entry.value);
    }
    assert.deepEqual(events, ["last", "destroy"]);
    assert.equal(composed.data.slow, undefined);
    release.resolve(42);
    assert.deepEqual(await finish(result, composed), {
      box: { rows: [1, 2], name: "posts", last: 2, again: 2 },
      slow: 42,
    });
  } finally {
    release.resolve(42);
    await result.return(undefined);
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
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { detail(id: Int!): Int!, rows(id: Int!): [Int!]! }",
      objects: {
        Query: {
          plans: {
            rows: {
              async *resolve(_parent, { id }: { id: number }) {
                yield await detail(id);
              },
            },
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

// A normal GraphQL operation awaits a keyed selection before releasing its
// scope. Close the scope directly to exercise a still-outstanding request.
for (const abort of [false, true])
  it(`closes after the last request with outstanding keyed data (abort: ${abort})`, async () => {
    const events: string[] = [];
    const data = Promise.withResolvers<number[]>();
    const scope = new CollectionScope();
    const controller = new AbortController();
    const execution = new CollectionExecution(
      {
        getFirstPage: () => assert.fail("Unexpected page request"),
        onPrepare: () => events.push("prepare"),
        getData: () => data.promise,
        onClose: () => events.push("close"),
        onDestroy: () => events.push("destroy"),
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

it("drains a deferred full list while delivery of the stream is paused", async () => {
  const drained = Promise.withResolvers<void>();
  const reads: (number | null)[] = [];
  const schema = makeRowsSchema(() => ({
    getFirstPage({ requiredPrefixLength }) {
      reads.push(requiredPrefixLength);
      return {
        results: [[10, 20]],
        next({ targetItemCount }) {
          reads.push(targetItemCount);
          drained.resolve();
          return { results: [[30, 40]], next: false };
        },
      };
    },
  }));
  // Fill the result queue before the deferred full list becomes runnable.
  const siblings = Array.from(
    { length: 8 },
    (_, i) => `... @defer { f${i}: __typename }`,
  );
  const result = await grafast({
    schema,
    source: `{ box {
      a: rows @stream(initialCount: 1)
      b: rows @stream(initialCount: 2)
      ${siblings.join(" ")}
      ... @defer { c: rows }
    } }`,
  });
  assert.ok(Symbol.asyncIterator in result);
  try {
    await drained.promise;
    const composed = new IncrementalResult();
    composed.apply((await result.next()).value!);
    assert.deepEqual(composed.data.box, { a: [10, 20], b: [10, 20] });
    const { box } = await finish(result, composed);
    assert.deepEqual(reads, [2, Infinity]);
    for (const key of ["a", "b", "c"]) {
      assert.deepEqual(box[key], [10, 20, 30, 40]);
    }
  } finally {
    await result.return(undefined);
  }
});

it("streams buffered items while a deferred list waits for the same page", async () => {
  const tail = Promise.withResolvers<CollectionPage<number>>();
  const requested = Promise.withResolvers<void>();
  let reads = 0;
  const schema = makeRowsSchema(() => ({
    getFirstPage: () => ({
      results: [[1, 2], [10]],
      next() {
        reads++;
        requested.resolve();
        return tail.promise;
      },
    }),
  }));
  const result = await grafast({
    schema,
    source:
      "{ parents { rows @stream(initialCount: 1) ... @defer { copy: rows } } }",
  });
  assert.ok(Symbol.asyncIterator in result);
  try {
    const composed = new IncrementalResult();
    composed.apply((await result.next()).value!);
    assert.deepEqual(composed.data.parents, [{ rows: [1] }, { rows: [10] }]);
    await requested.promise;
    composed.apply((await result.next()).value!);
    assert.deepEqual(composed.data.parents, [{ rows: [1, 2] }, { rows: [10] }]);
    tail.resolve({ results: [[3], [11]], next: false });
    assert.deepEqual((await finish(result, composed)).parents, [
      { rows: [1, 2, 3], copy: [1, 2, 3] },
      { rows: [10, 11], copy: [10, 11] },
    ]);
    assert.equal(reads, 1);
  } finally {
    await result.return(undefined);
    tail.resolve({ results: [[], []], next: false });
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

  const result = await grafast({
    schema,
    source: `{ ...F @defer(label: "first") ...F ... @defer(label: "other") { rows { y } other } }
     fragment F on Query { rows { x } }`,
  });
  assert.ok(Symbol.asyncIterator in result);
  const composed = new IncrementalResult();
  const initial = (await result.next()).value!;
  composed.apply(initial);
  assert.deepEqual(composed.data, { rows: [{ x: 1 }] });
  assert.ok("pending" in initial);
  assert.deepEqual(
    initial.pending?.map((entry) => entry.label),
    ["other"],
  );
  assert.deepEqual(await finish(result, composed), {
    rows: [{ x: 1, y: 2 }],
    other: 3,
  });
  assert.equal(reads, 1);
});

for (const deferred of [false, true]) {
  it(`batches the deferred counts while shared posts publish ${deferred ? "in a sibling defer" : "upfront"}`, async () => {
    const gate = Promise.withResolvers<void>();
    const batches: (readonly number[])[] = [];
    let reads = 0;
    let titles = 0;
    class Counts extends Step<number> {
      isSyncAndSafe = false;
      constructor($post: Step<number>) {
        super();
        this.addDependency($post);
      }
      execute({ indexMap, values: [posts] }: ExecutionDetails<[number]>) {
        const batch = indexMap((i) => posts.at(i));
        batches.push(batch);
        return gate.promise.then(() => batch.map((id) => id * 10));
      }
    }
    const schema = makeGrafastSchema({
      typeDefs:
        "type Query { posts: [Post!]! } type Post { id: Int!, count: Int!, title: String! }",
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
            id: ($post) => $post,
            count: ($post) => new Counts($post),
            title: ($post) =>
              lambda(
                $post,
                (id) => {
                  titles++;
                  return `Post ${id}`;
                },
                true,
              ),
          },
        },
      },
    });
    const result = await grafast({
      schema,
      source: `{
        ... @defer(label: "counts") { posts { count title } }
        ${deferred ? "... @defer { posts { id } }" : "posts { id }"}
      }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    try {
      // Even the synchronous title belongs to the delayed selection.
      assert.equal(titles, 0);
      const composed = new IncrementalResult();
      composed.apply((await result.next()).value!);
      if (deferred) {
        assert.deepEqual(Object.keys(composed.data), []);
        while (composed.data.posts?.[1]?.id === undefined) {
          composed.apply((await result.next()).value!);
        }
      }
      assert.deepEqual(composed.data, { posts: [{ id: 1 }, { id: 2 }] });
      gate.resolve();
      assert.deepEqual(await finish(result, composed), {
        posts: [
          { id: 1, count: 10, title: "Post 1" },
          { id: 2, count: 20, title: "Post 2" },
        ],
      });
      assert.equal(reads, 1);
      assert.deepEqual(batches, [[1, 2]]);
    } finally {
      gate.resolve();
      await result.return(undefined);
    }
  });
}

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

  const composed = new IncrementalResult();
  const initial = (await result.next()).value!;
  composed.apply(initial);
  assert.deepEqual(composed.data, { post: { id: 1 } });
  assert.ok("pending" in initial && initial.pending);
  const outer = initial.pending.find((entry) => entry.label === "outer")!;
  assert.deepEqual(outer.path, []);
  let announced = false;
  for await (const packet of result) {
    composed.apply(packet);
    if (
      "completed" in packet &&
      packet.completed?.some((c) => c.id === outer.id)
    ) {
      assert.deepEqual(
        packet.pending?.map((n) => [n.path, n.label]),
        [[["post"], "inner"]],
      );
      announced = true;
    }
  }
  composed.assertComplete();
  assert.ok(announced);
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
    const items = [];
    for await (const packet of result) {
      composed.apply(packet);
      if ("pending" in packet) notices.push(...(packet.pending ?? []));
      if ("incremental" in packet) {
        for (const patch of packet.incremental ?? []) {
          if (patch.items) {
            items.push(...patch.items);
          }
        }
      }
    }
    composed.assertComplete();
    assert.deepEqual(
      structuredClone(items),
      [
        { id: 1, count: 2 },
        { id: 3, count: 4 },
      ].slice(initialCount),
    );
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
  const created = Promise.withResolvers<RowsSpec>();
  const destroyed = Promise.withResolvers<void>();
  const calls: string[] = [];

  const schema = makeRowsSchema(({ abortSignal }) => {
    started.resolve();
    abortSignal.addEventListener("abort", () => calls.push("abort"));
    return created.promise;
  });
  const response = Promise.resolve(
    grafast({
      schema,
      source: "{ box { rows @stream } }",
      abortSignal: controller.signal,
    }),
  );
  await started.promise;
  const error = new Error("client disconnected");
  controller.abort(error);
  await assert.rejects(response, error);
  created.resolve({
    onPrepare: () => calls.push("prepare"),
    getFirstPage() {
      throw new Error("Unexpected reader");
    },
    onClose: () => calls.push("close"),
    onDestroy() {
      calls.push("destroy");
      destroyed.resolve();
    },
  });
  await destroyed.promise;
  assert.deepEqual(calls, ["abort", "destroy"]);
});

it("deduplicates a lookup across stream branches and executes branch-exclusive work in its branch", async () => {
  const pageReads: string[] = [];
  const lookups: number[] = [];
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
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { posts: [Post!]! } type Post { authorId: Int!, authorScore: Int!, unit: String! }",
    objects: {
      Query: { plans: { posts: () => new Posts().items() } },
      Post: {
        plans: {
          authorId: ($post) => new Author($post).get("id"),
          authorScore: ($post) =>
            lambda(new Author($post).get("id"), (id) =>
              gate.promise.then(() => 2 * id),
            ),
          unit: () => lambda(null, () => gate.promise.then(() => "points")),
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
  const composed = new IncrementalResult();
  try {
    composed.apply((await result.next()).value!);
    composed.apply((await result.next()).value!);
    assert.deepEqual(composed.data, {
      ids: [{ authorId: 11 }, { authorId: 21 }],
      scores: [],
    });
    assert.deepEqual(pageReads, ["prefix", "tail"]);
    assert.deepEqual(lookups, [2]);

    gate.resolve();
    assert.deepEqual((await finish(result, composed)).scores, [
      { authorScore: 22, unit: "points" },
      { authorScore: 42, unit: "points" },
    ]);
  } finally {
    gate.resolve();
    await result.return(undefined);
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
      deduplicate(peers: this[]) {
        return peers;
      }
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
    const posts = (box: Step) => box.withLayerPlan(() => new Posts()).items();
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
        Query: { plans: { box: () => constant(true) } },
        Box: {
          plans: {
            posts,
            scores: (box) => {
              const factor = lambda(box, () => Promise.resolve(2));
              return each(posts(box), (post) => {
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

for (const mode of ["upfront", "stream", "nested"] as const) {
  it(`publishes ready IDs while the batch of counts waits (${mode})`, async () => {
    let fetches = 0;
    const nested = mode === "nested";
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
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { posts: [Post!]! } type Post { id: Int!, count: Int!, children: [Post!]!, empty: [Post!]! }",
      objects: {
        Query: {
          plans: {
            posts: () => new Posts().items(),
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
        : `{ ids: posts ${mode === "upfront" ? "" : "@stream"} { id } counts: posts @stream { count } }`,
    });
    assert.ok(Symbol.asyncIterator in response);
    const composed = new IncrementalResult();
    try {
      composed.apply((await response.next()).value!);

      if (mode !== "upfront") composed.apply((await response.next()).value!);
      if (mode === "upfront") {
        assert.equal(composed.data.ids.length, posts.length);
      } else {
        assert.ok(
          composed.data.ids.length > 0 &&
            composed.data.ids.length < posts.length,
        );
      }
      assert.equal(composed.data.counts.length, 0);
      assert.ok(batches.length <= 1);
      gate.resolve();
      await finish(response, composed);
      assert.equal(fetches, 1);
      const ids = composed.data.ids.at(-1);
      const counts = composed.data.counts.at(-1);
      if (nested) assert.deepEqual(ids.empty, []);
      assert.equal((nested ? ids.children[0] : ids).id, 1000);
      assert.equal((nested ? counts.children[0] : counts).count, 10000);
      assert.ok(batches.length > 1);
      assert.equal(
        batches.reduce((a, b) => a + b, 0),
        posts.length,
      );
    } finally {
      gate.resolve();
      await response.return(undefined);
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

for (const boundary of [
  "producer",
  "first page",
  "continuation",
  "keyed data",
  "projection",
  "replay",
  "full list",
] as const) {
  it(`cancels concurrent pulls during ${boundary}`, async () => {
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<never>();
    const events: string[] = [];
    function block() {
      entered.resolve();
      return gate.promise;
    }
    class Rows extends MaterializableCollectionStep<number, { total: number }> {
      deduplicate(peers: this[]) {
        return peers;
      }
      execute() {
        const spec: MaterializableCollectionSpec<number, { total: number }> = {
          getFirstPage() {
            if (boundary === "first page") return block();
            return {
              results: [[1]],
              next() {
                if (boundary === "continuation" || boundary === "full list") {
                  return block();
                }
                return { results: [[2]], next: false };
              },
            };
          },
          getData: block,
          onPrepare: () => events.push("prepare"),
          onClose: () => events.push("close"),
          onDestroy: () => events.push("destroy"),
        };
        if (boundary === "producer") {
          entered.resolve();
          return gate.promise.catch(() => spec);
        }
        return spec;
      }
    }
    const rows = (box: Step) =>
      boundary === "replay" || boundary === "full list"
        ? box.withLayerPlan(() => new Rows())
        : new Rows();
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { box: Box } type Box { rows: [Item], total: Int, slow: Int } type Item { id: Int, slow: Int }",
      objects: {
        Query: { plans: { box: () => constant(true) } },
        Box: {
          plans: {
            rows: ($box) => rows($box).items(),
            total: ($box) => rows($box).get("total"),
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
    const fields = {
      producer: "... @defer { rows @stream { id } }",
      "first page": "... @defer { rows @stream { id } }",
      continuation: "... @defer { rows @stream { id } }",
      "keyed data": "... @defer { total }",
      projection: "... @defer { slow }",
      "full list": "rows @stream { id } ... @defer { all: rows { id } }",
      replay:
        "rows @stream { id } ... @defer { delayed: rows @stream { slow } }",
    }[boundary];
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
    assert.deepEqual(
      events,
      boundary === "projection"
        ? []
        : boundary === "producer"
          ? ["destroy"]
          : ["prepare", "close", "destroy"],
    );
  });
}
