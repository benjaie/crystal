/* eslint-disable graphile-export/exhaustive-deps, graphile-export/export-methods, graphile-export/export-plans, graphile-export/export-instances, graphile-export/export-subclasses, graphile-export/no-nested */
import { IncomingMessage } from "node:http";
import { Socket } from "node:net";

import { composeIncremental, IncrementalResult } from "@localrepo/test-helpers";
import { expect } from "chai";
import { resolvePreset } from "graphile-config";
import { it } from "mocha";

import type {
  AsyncExecutionResult,
  CollectionPage,
  ExecutionDetails,
  ExecutionResults,
  MaterializableCollectionSpec,
  PromiseOrDirect,
} from "../dist/index.js";
import {
  connection,
  constant,
  first,
  flagError,
  grafast,
  lambda,
  last,
  loadMany,
  loadOne,
  makeGrafastSchema,
  MaterializableCollectionStep,
  Step,
} from "../dist/index.js";
import { streamToArray } from "./incrementalUtils.ts";

const resolvedPreset = resolvePreset({});
const requestContext = {};

class SyncListCallbackStep<TIn, TOut extends any[]> extends Step<TOut> {
  isSyncAndSafe = false;
  private callback: (val: TIn) => PromiseOrDirect<TOut>;
  constructor($dep: Step<TIn>, callback: (val: TIn) => PromiseOrDirect<TOut>) {
    super();
    this.callback = callback;
    this.addDependency($dep);
  }
  execute({
    indexMap,
    values: [values0],
  }: ExecutionDetails<[TIn]>): ExecutionResults<TOut> {
    const { callback } = this;
    // @ts-expect-error Exercise legacy async iterable list support.
    return indexMap((i) => {
      const entry = values0.at(i);
      return (async function* () {
        const data = await callback(entry);
        yield* data;
      })();
    });
  }
}

const makeSchema = (useAsyncIterable: boolean) => {
  return makeGrafastSchema({
    typeDefs: /* GraphQL */ `
      type OtherThing {
        id: Int
      }
      type Thing {
        id: Int
        anotherList: [OtherThing!]
      }
      type Query {
        list: [Thing!]
      }
    `,
    objects: {
      Query: {
        plans: {
          list() {
            return constant([1, 2]);
          },
        },
      },
      Thing: {
        plans: {
          id($i: Step<number>) {
            return $i;
          },
          anotherList($i: Step<number>) {
            const cb = (i: number) => [i + 0, i + 1, i + 2];
            if (useAsyncIterable) {
              return new SyncListCallbackStep($i, cb);
            } else {
              return lambda($i, cb);
            }
          },
        },
      },
      OtherThing: {
        plans: {
          id($i: Step<number>) {
            return $i;
          },
        },
      },
    },
    enableDeferStream: true,
  });
};

for (const useAsyncIterable of [false, true]) {
  it(`streams a list returned as ${useAsyncIterable ? "an async iterable" : "an array"}`, async () => {
    const source = /* GraphQL */ `
      {
        list {
          id
          anotherList @stream(initialCount: 2) {
            id
          }
        }
      }
    `;
    const schema = makeSchema(useAsyncIterable);
    const stream = (await grafast({
      schema,
      source,
      resolvedPreset,
      requestContext,
    })) as AsyncGenerator<AsyncExecutionResult>;
    const payloads: AsyncExecutionResult[] = [];
    for await (const payload of stream) {
      payloads.push(payload);
    }
    expect(payloads).to.have.length(2);
    expect(payloads[0]).to.deep.equal({
      data: {
        list: [
          { id: 1, anotherList: [{ id: 1 }, { id: 2 }] },
          { id: 2, anotherList: [{ id: 2 }, { id: 3 }] },
        ],
      },
      pending: [
        { id: "0", path: ["list", 0, "anotherList"] },
        { id: "1", path: ["list", 1, "anotherList"] },
      ],
      hasNext: true,
    });
    expect(payloads[1]).to.deep.equal({
      incremental: [
        { id: "0", items: [{ id: 3 }] },
        { id: "1", items: [{ id: 4 }] },
      ],
      completed: [{ id: "0" }, { id: "1" }],
      hasNext: false,
    });
  });
}

it("materializes synchronous iterables used by ordinary lists and connections", async () => {
  let iteratorLookups = 0;
  const source = {
    get [Symbol.iterator]() {
      iteratorLookups++;
      return function* () {
        yield 1;
        yield 2;
      };
    },
  };
  class NativeListStep extends Step<number[]> {
    isSyncAndSafe = false;
    execute({ indexMap }: ExecutionDetails): ExecutionResults<number[]> {
      // @ts-expect-error An iterable alone cannot represent a native list.
      return indexMap(() => source);
    }
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { native: [Int!] resolved: [Int!] page: Page } type Page { nodes: [Int!] }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          native: () => new NativeListStep(),
          resolved: { resolve: () => source },
          page: () => connection(new NativeListStep()),
        },
      },
    },
  });
  for (const directive of ["", "@stream"]) {
    const result = await grafast({ schema, source: `{ native ${directive} }` });
    if (Symbol.asyncIterator in result) {
      const packets = [];
      for await (const packet of result) packets.push(packet);
      expect(composeIncremental(packets)).to.deep.equal({
        data: { native: [1, 2] },
      });
    } else expect(result).to.deep.equal({ data: { native: [1, 2] } });
  }
  const page = await grafast({ schema, source: "{ page { nodes } }" });
  expect(page).to.deep.equal({ data: { page: { nodes: [1, 2] } } });
  expect(iteratorLookups).to.be.greaterThan(0);
  const result = await grafast({ schema, source: "{ resolved }" });
  expect(result).to.deep.equal({ data: { resolved: [1, 2] } });
});

it("warns once per planned list step across parents and requests", async () => {
  async function* numbers(value: number) {
    yield value;
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { parents: [Parent!]!, resolved: [Int!]! } type Parent { a: [Int!]!, b: [Int!]! }",
    objects: {
      Query: {
        plans: {
          parents: () => constant([1, 2]),
          resolved: { resolve: () => numbers(3) },
        },
      },
      Parent: {
        plans: {
          a: ($n: Step<number>) => lambda($n, numbers),
          b: ($n: Step<number>) => lambda($n, (n) => numbers(-n)),
        },
      },
    },
  });
  const warnings: string[] = [];
  const originalWarn = console.warn;
  console.warn = (message, ...args) => {
    if (typeof message === "string" && message.includes("async iterable")) {
      warnings.push(message);
    } else {
      originalWarn(message, ...args);
    }
  };
  try {
    for (let i = 0; i < 2; i++) {
      const result = await grafast({
        schema,
        source: "{ parents { a b } resolved }",
        resolvedPreset,
        requestContext,
      });
      expect(result).to.deep.equal({
        data: {
          parents: [
            { a: [1], b: [-1] },
            { a: [2], b: [-2] },
          ],
          resolved: [3],
        },
      });
      expect(warnings).to.have.length(2);
      expect(new Set(warnings).size).to.equal(2);
    }
  } finally {
    console.warn = originalWarn;
  }
});

it("materializes a legacy list once when first and last share its iterator", async () => {
  let completed = 0;
  async function* numbers() {
    yield 10;
    yield 20;
    yield 30;
    completed++;
  }
  const schema = makeGrafastSchema({
    typeDefs: "type Query { bounds: [Int!]! }",
    objects: {
      Query: {
        plans: {
          bounds() {
            // @ts-expect-error Exercise the deprecated async iterable input.
            const $rows: Step<readonly number[]> = lambda(null, numbers);
            const $first = first($rows, false);
            const $last = last($rows, false);
            return lambda([$first, $last], ([start, end]) => [start, end]);
          },
        },
      },
    },
  });
  const result = await grafast({ schema, source: "{ bounds }" });
  expect(result).to.deep.equal({ data: { bounds: [10, 30] } });
  expect(completed).to.equal(1);
});

it("materializes a legacy async iterable before delivering its empty prefix", async () => {
  let pulls = 0;
  const closed = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  async function* source() {
    try {
      for (let i = 0; i < 1000; i++) {
        pulls++;
        started.resolve();
        yield i;
      }
    } finally {
      closed.resolve();
    }
  }
  const schema = makeGrafastSchema({
    typeDefs: "type Query { rows: [Int!]! }",
    objects: { Query: { plans: { rows: () => lambda(constant(0), source) } } },
    enableDeferStream: true,
  });
  const stream = await grafast({
    schema,
    source: "{ rows @stream }",
    resolvedPreset,
    requestContext,
  });
  if (!(Symbol.asyncIterator in stream)) {
    throw new Error("Expected streamed rows");
  }
  const iterator = stream[Symbol.asyncIterator]();
  expect((await iterator.next()).value?.data).to.deep.equal({ rows: [] });
  await started.promise;
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(pulls).to.equal(1000);
  await iterator.return?.();
  await closed.promise;
});

it("materializes the surviving list source after its wrapper optimizes away", async () => {
  let finished = 0;
  class Rows extends Step<number[]> {
    constructor() {
      super();
      this.addDependency(
        lambda(null, async function* () {
          yield 1;
          yield 2;
          finished++;
        }),
      );
    }
    optimize() {
      return this.getDep(0);
    }
    execute(): never {
      throw new Error("Unexpected wrapper execution");
    }
  }
  const schema = makeGrafastSchema({
    typeDefs: "type Query { rows: [Int!]! }",
    enableDeferStream: true,
    objects: { Query: { plans: { rows: () => new Rows() } } },
  });
  const plain = await grafast({ schema, source: "{ rows }" });
  expect(plain).to.deep.equal({ data: { rows: [1, 2] } });
  const streamed = await grafast({ schema, source: "{ rows @stream }" });
  if (!(Symbol.asyncIterator in streamed))
    throw new Error("Expected streamed rows");
  expect(finished).to.equal(2);
  const result = new IncrementalResult();
  for await (const packet of streamed) result.apply(packet);
  result.assertComplete();
  expect(result.errors).to.be.empty;
  expect(result.data).to.deep.equal({ rows: [1, 2] });
});

it("replays an async loadMany result for repeated parent keys", async () => {
  const calls: number[][] = [];
  const load = (keys: readonly number[]) => {
    calls.push([...keys]);
    return keys.map((key) =>
      (async function* () {
        yield key;
        yield key + 10;
      })(),
    );
  };
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { parents: [Parent!]! } type Parent { rows: [Int!]! }",
    enableDeferStream: true,
    objects: {
      Query: { plans: { parents: () => constant([1, 1, 2]) } },
      // @ts-expect-error Exercise legacy async iterable list support.
      Parent: { plans: { rows: ($key: Step<number>) => loadMany($key, load) } },
    },
  });
  const stream = await grafast({
    schema,
    source: "{ parents { rows @stream } }",
  });
  if (!(Symbol.asyncIterator in stream)) {
    throw new Error("Expected streamed rows");
  }
  const result = new IncrementalResult();
  for await (const payload of stream) result.apply(payload);
  result.assertComplete();
  const rows = result.data.parents.map(
    (parent: { rows: number[] }) => parent.rows,
  );
  expect(calls).to.deep.equal([[1, 2]]);
  expect(rows).to.deep.equal([
    [1, 11],
    [1, 11],
    [2, 12],
  ]);
});

it("preserves null entries and errors in the streamed tail", async () => {
  const schema = makeGrafastSchema({
    typeDefs: "type Query { rows: [Int]! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          rows: () =>
            lambda(constant(0), () => [
              1,
              null,
              flagError(new Error("row failed")),
              4,
            ]),
        },
      },
    },
  });
  const stream = await grafast({
    schema,
    source: "{ rows @stream(initialCount: 1) }",
  });
  if (!(Symbol.asyncIterator in stream)) {
    throw new Error("Expected streamed rows");
  }
  const result = new IncrementalResult();
  for await (const payload of stream) result.apply(payload);
  result.assertComplete();
  const errors = result.errors.map((error) => [error.path, error.message]);
  expect(result.data.rows).to.deep.equal([1, null, null, 4]);
  expect(errors).to.deep.equal([[["rows", 2], "row failed"]]);
});

it("reads metadata from an HTTP request without consuming its body", async () => {
  const message = new IncomingMessage(new Socket());
  message.method = "POST";
  message.url = "/upload";
  message.push("body");
  message.push(null);
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { request: Request } type Request { method: String, url: String }",
    objects: {
      Query: { plans: { request: () => lambda(constant(0), () => message) } },
    },
  });
  try {
    const result = await grafast({
      schema,
      source: "{ request { method url } }",
    });
    expect(result).to.deep.equal({
      data: { request: { method: "POST", url: "/upload" } },
    });
    expect(message.readableDidRead).to.equal(false);
  } finally {
    message.destroy();
  }
});

it("fully collects a legacy iterable before connection pagination", async () => {
  let pulls = 0;
  let closed = 0;
  async function* rows() {
    try {
      while (pulls < 5) {
        yield ++pulls;
      }
    } finally {
      closed++;
    }
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { page(first: Int, offset: Int): Page } type Page { nodes: [Int!]!, pageInfo: PageInfo! } type PageInfo { hasNextPage: Boolean! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          page: (_, fieldArgs) =>
            connection(lambda(constant(0), rows) as unknown as Step<number[]>, {
              fieldArgs,
            }),
        },
      },
    },
  });
  for (const { query, expectedPulls, expectedPage } of [
    {
      query: "{ page(first: 1, offset: 2) { nodes } }",
      expectedPulls: 5,
      expectedPage: { nodes: [3] },
    },
    {
      query: "{ page(first: 1, offset: 2) { nodes @stream } }",
      expectedPulls: 5,
      expectedPage: { nodes: [3] },
    },
    {
      query:
        "{ page(first: 1, offset: 2) { nodes @stream ... @defer { pageInfo { hasNextPage } } } }",
      expectedPulls: 5,
      expectedPage: { nodes: [3], pageInfo: { hasNextPage: true } },
    },
  ]) {
    pulls = closed = 0;
    const result = await grafast({
      schema,
      source: query,
      resolvedPreset,
    });
    if (Symbol.asyncIterator in result) {
      const iterator = result[Symbol.asyncIterator]();
      const initial = await iterator.next();
      expect(initial.value?.data).to.deep.equal({ page: { nodes: [] } });
      expect(pulls).to.equal(expectedPulls);
      expect(closed).to.equal(1);
      const patches = [initial.value!];
      for await (const patch of result) patches.push(patch);
      expect(composeIncremental(patches)).to.deep.equal({
        data: { page: expectedPage },
      });
    } else {
      expect(result).to.deep.equal({ data: { page: expectedPage } });
    }
    expect(pulls).to.equal(expectedPulls);
    expect(closed).to.equal(1);
  }
});

it("retains the final page of a forward-only source in input order", async () => {
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { page(last: Int): Page } type Page { nodes: [Int!]!, pageInfo: PageInfo! } type PageInfo { hasPreviousPage: Boolean! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          page: (_, fieldArgs) => {
            const $rows = lambda(null, async function* () {
              yield* [1, 2, 3, 4, 5];
            });
            return connection($rows as unknown as Step<number[]>, {
              fieldArgs,
            });
          },
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source:
      "{ page(last: 2) { nodes @stream(initialCount: 3) pageInfo { hasPreviousPage } } }",
    resolvedPreset,
  });
  expect(result).to.deep.equal({
    data: { page: { nodes: [4, 5], pageInfo: { hasPreviousPage: true } } },
  });
});

it("awaits each legacy connection page flag in the group that selects it", async () => {
  const previous = Promise.withResolvers<boolean>();
  const started = Promise.withResolvers<void>();
  class Page extends Step {
    paginationSupport = { full: true, cursor: true } as const;
    applyPagination() {}
    setNeedsHasMore() {}
    isSyncAndSafe = true;
    execute() {
      started.resolve();
      return [
        {
          items: [1],
          hasNextPage: Promise.resolve(true),
          hasPreviousPage: previous.promise,
        },
      ];
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { page: Page } type Page { nodes: [Int!]!, pageInfo: PageInfo! } type PageInfo { hasNextPage: Boolean!, hasPreviousPage: Boolean }",
    objects: { Query: { plans: { page: () => connection(new Page()) } } },
  });
  let ready = false;
  const response = Promise.resolve(
    grafast({
      schema,
      source:
        "{ page { nodes pageInfo { hasNextPage ... @defer { hasPreviousPage } } } }",
    }),
  ).then((result) => {
    ready = true;
    return result;
  });
  try {
    await started.promise;
    await new Promise<void>((resolve) => setImmediate(resolve));
    expect(ready).to.equal(true);
    const result = await response;
    if (!(Symbol.asyncIterator in result))
      throw new Error(
        `Expected a deferred page flag: ${JSON.stringify(result)}`,
      );
    const composed = new IncrementalResult();
    const initial = await result.next();
    if (initial.done) throw new Error("Missing the initial connection payload");
    composed.apply(initial.value);
    expect(composed.data.page).to.deep.equal({
      nodes: [1],
      pageInfo: { hasNextPage: true },
    });
    previous.reject(new Error("Previous page unavailable"));
    for await (const packet of result) composed.apply(packet);
    composed.assertComplete();
    expect(composed.data.page.pageInfo).to.deep.equal({
      hasNextPage: true,
      hasPreviousPage: null,
    });
    expect(composed.errors.map((error) => error.path)).to.deep.equal([
      ["page", "pageInfo", "hasPreviousPage"],
    ]);
  } finally {
    previous.resolve(false);
  }
});

it("replays shared loader lists with streaming enabled or disabled", async () => {
  async function* rows() {
    yield 1;
    yield 2;
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { rows: [Int!]!, parents: [Parent!]! } type Parent { rows: [Int!]! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          rows: () => lambda(constant(0), rows),
          parents: () => constant([1, 1]),
        },
      },
      Parent: {
        plans: {
          rows: ($key: Step<number>) =>
            // @ts-expect-error Exercise legacy async iterable list support.
            loadMany($key, (keys) => keys.map(rows)),
        },
      },
    },
  });
  for (const directive of ["", "@stream(if: false)"]) {
    const result = await grafast({
      schema,
      resolvedPreset,
      source: `{ rows ${directive} parents { rows ${directive} } }`,
    });
    expect(result).to.deep.equal({
      data: { rows: [1, 2], parents: [{ rows: [1, 2] }, { rows: [1, 2] }] },
    });
  }
  const source =
    "query($stream: Boolean! = true) { parents { rows @stream(if: $stream) } }";
  const disabled = await grafast({
    schema,
    resolvedPreset,
    source,
    variableValues: { stream: false },
  });
  expect(disabled).to.deep.equal({
    data: { parents: [{ rows: [1, 2] }, { rows: [1, 2] }] },
  });
  const enabled = await grafast({ schema, resolvedPreset, source });
  if (!(Symbol.asyncIterator in enabled)) throw new Error("Expected a stream");
  const packets = [];
  for await (const packet of enabled) packets.push(packet);
  expect(composeIncremental(packets).data).to.deep.equal({
    parents: [{ rows: [1, 2] }, { rows: [1, 2] }],
  });
});

for (const initialCount of [0, 1]) {
  it(`settles all array items before returning a stream with initialCount ${initialCount}`, async () => {
    const started = Promise.withResolvers<void>();
    const pending = Promise.withResolvers<number>();
    const failed = Promise.withResolvers<number>();
    const rows = Object.freeze([
      Promise.resolve(1),
      failed.promise,
      pending.promise,
    ]);
    const schema = makeGrafastSchema({
      typeDefs: "type Query { rows: [Int]! }",
      enableDeferStream: true,
      objects: {
        Query: {
          plans: {
            rows: () =>
              lambda(constant(0), async () => {
                started.resolve();
                return rows;
              }),
          },
        },
      },
    });
    let completed = false;
    const execution = Promise.resolve(
      grafast({
        schema,
        source: `{ rows @stream(initialCount: ${initialCount}) }`,
      }),
    ).then((result) => {
      completed = true;
      return result;
    });
    await started.promise;
    failed.reject(new Error("bad row"));
    try {
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(completed).to.equal(false);
    } finally {
      pending.resolve(3);
    }

    const result = await execution;
    if (!(Symbol.asyncIterator in result)) {
      throw new Error("Expected streamed rows");
    }
    const payloads = [];
    for await (const payload of result) {
      payloads.push(payload);
    }
    expect(payloads[0]).to.deep.equal({
      data: { rows: initialCount === 0 ? [] : [1] },
      pending: [{ id: "0", path: ["rows"] }],
      hasNext: true,
    });
    const composed = composeIncremental(payloads);
    expect(composed.data).to.deep.equal({ rows: [1, null, 3] });
    expect(
      composed.errors?.map((error) => [error.message, error.path]),
    ).to.deep.equal([["bad row", ["rows", 1]]]);
  });
}

async function streamRowsWithDeferredDetail(
  rows: () => Iterator<number>,
  loadDetail: (ids: readonly number[]) => Promise<readonly number[]>,
  source = "{ rows @stream { id ... @defer { detail } } }",
) {
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { rows: [Row!]!, other: [Int!]! } type Row { id: Int!, detail: Int!, children: [Row!]! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          other: () => constant([40, 41]),
          rows() {
            class Rows extends MaterializableCollectionStep<number> {
              execute() {
                let iterator: Iterator<number> | undefined;
                function read(size: number): CollectionPage<number> {
                  const items: number[] = [];
                  while (items.length < size) {
                    const entry = iterator!.next();
                    if (entry.done) return { results: [items], next: false };
                    items.push(entry.value);
                  }
                  return { results: [items], next: () => read(100) };
                }
                return {
                  getFirstPage({ requiredPrefixLength }) {
                    iterator = rows();
                    return read(requiredPrefixLength);
                  },
                  onDestroy() {
                    iterator?.return?.();
                  },
                  getData() {
                    throw new Error("Unexpected data request");
                  },
                } satisfies MaterializableCollectionSpec<number>;
              }
            }
            return new Rows().items();
          },
        },
      },
      Row: {
        plans: {
          id: ($id: Step<number>) => $id,
          children: () => constant([10, 11]),
          detail: ($id: Step<number>) => loadOne($id, loadDetail),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source,
  });
  if (!(Symbol.asyncIterator in result)) {
    throw new Error("Expected streamed rows");
  }
  return result[Symbol.asyncIterator]();
}

for (const nestedStream of [false, true]) {
  it(`finishes the initial prefix's nested work while an unrelated stream advances (nested stream: ${nestedStream})`, async () => {
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let pulled = 0;
    function* rows() {
      while (pulled < 2) yield pulled++;
    }
    const selection = nestedStream
      ? "children @stream { id ... @defer { detail } }"
      : "... @defer { detail }";
    const iterator = await streamRowsWithDeferredDetail(
      rows,
      async (ids) => {
        started.resolve();
        await release.promise;
        return ids;
      },
      `{ rows @stream(initialCount: 1) { id ${selection} } other @stream }`,
    );
    const composed = new IncrementalResult();
    const consume = (async () => {
      for (;;) {
        const packet = await iterator.next();
        if (packet.done) break;
        composed.apply(packet.value);
        if (composed.data.other?.length === 2) return;
      }
    })();
    try {
      await Promise.all([consume, started.promise]);
      expect(composed.data.other).to.deep.equal([40, 41]);
      expect(pulled).to.equal(1);
      release.resolve();
      for (;;) {
        const packet = await iterator.next();
        if (packet.done) break;
        composed.apply(packet.value);
      }
      composed.assertComplete();
      expect(composed.errors).to.be.empty;
      expect(
        composed.data.rows.map((row: { id: number }) => row.id),
      ).to.deep.equal([0, 1]);
    } finally {
      release.resolve();
      await iterator.return?.();
    }
  });
}

it("closes a stream waiting for deferred prefix work when the client returns", async () => {
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const closed = Promise.withResolvers<void>();
  let pulled = 0;
  function* rows() {
    try {
      while (true) yield pulled++;
    } finally {
      closed.resolve();
    }
  }
  const iterator = await streamRowsWithDeferredDetail(
    rows,
    async (ids) => {
      started.resolve();
      await release.promise;
      return ids;
    },
    "{ rows @stream(initialCount: 1) { id ... @defer { detail } } }",
  );
  try {
    expect((await iterator.next()).value?.data).to.deep.equal({
      rows: [{ id: 0 }],
    });
    await started.promise;
    await iterator.return?.();
    await closed.promise;
    expect(pulled).to.equal(1);
  } finally {
    release.resolve();
    await iterator.return?.();
  }
});

it("finishes a streamed item batch’s nested defers before reading the next batch", async () => {
  const first = Promise.withResolvers<void>();
  const second = Promise.withResolvers<void>();
  const firstStarted = Promise.withResolvers<void>();
  const secondStarted = Promise.withResolvers<void>();
  const sizes: number[] = [];
  let pulled = 0;
  function* rows() {
    while (pulled < 201) {
      yield pulled++;
    }
  }
  const iterator = await streamRowsWithDeferredDetail(rows, async (ids) => {
    sizes.push(ids.length);
    if (ids[0] === 0) {
      firstStarted.resolve();
      await first.promise;
    } else if (ids[0] === 100) {
      secondStarted.resolve();
      await second.promise;
    }
    return ids;
  });
  try {
    const composed = new IncrementalResult();
    const read = async () => {
      const { value, done } = await iterator.next();
      if (done) throw new Error("Unexpected end of response");
      composed.apply(value);
    };
    await read();
    expect(composed.data).to.deep.equal({ rows: [] });
    while (composed.data.rows.length < 100) await read();
    await firstStarted.promise;
    const waiting = read();
    await new Promise<void>((resolve) => setImmediate(resolve));
    expect(pulled).to.equal(100);
    expect(sizes).to.deep.equal([100]);
    first.resolve();
    await waiting;
    while (composed.data.rows.length < 200) await read();
    await secondStarted.promise;
    expect(composed.data.rows[99]).to.deep.equal({ id: 99, detail: 99 });
    expect(pulled).to.equal(200);
    expect(sizes).to.deep.equal([100, 100]);
    second.resolve();
    while (composed.data.rows[200]?.detail !== 200) await read();
    expect(sizes).to.deep.equal([100, 100, 1]);
    composed.assertComplete();
    expect(composed.errors).to.be.empty;
    expect(composed.data.rows).to.deep.equal(
      Array.from({ length: 201 }, (_, id) => ({ id, detail: id })),
    );
    expect((await iterator.next()).done).to.equal(true);
  } finally {
    first.resolve();
    second.resolve();
    await iterator.return?.();
  }
});

it("closes the parent source when cancelled with a nested defer batch pending", async () => {
  const release = Promise.withResolvers<void>();
  const closed = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  let pulled = 0;
  function* rows() {
    try {
      while (true) {
        yield pulled++;
      }
    } finally {
      closed.resolve();
    }
  }
  const iterator = await streamRowsWithDeferredDetail(rows, async (ids) => {
    started.resolve();
    await release.promise;
    return ids;
  });
  try {
    await iterator.next(); // Initial payload
    await iterator.next(); // First 100 parents
    await started.promise;
    await iterator.return?.();
    await closed.promise;
    expect(pulled).to.equal(100);
  } finally {
    release.resolve();
    await iterator.return?.();
  }
});

it("locates a streamed scalar serialization error at the absolute item index", async () => {
  for (const required of [false, true]) {
    const schema = makeGrafastSchema({
      typeDefs: `type Query { rows: [Int${required ? "!" : ""}] }`,
      enableDeferStream: true,
      objects: { Query: { plans: { rows: () => constant([1, 2, "bad", 4]) } } },
    });
    const result = await grafast({
      schema,
      source: "{ rows @stream(initialCount: 1) }",
    });
    if (!(Symbol.asyncIterator in result))
      throw new Error("Expected streamed rows");
    const composed = new IncrementalResult();
    for await (const payload of result) {
      composed.apply(payload);
      if ("completed" in payload && required) {
        expect(payload.completed?.[0].errors?.[0].path).to.deep.equal([
          "rows",
          2,
        ]);
      }
    }
    composed.assertComplete();
    expect(composed.errors.map((error) => error.path)).to.deep.equal([
      ["rows", 2],
    ]);
    expect(composed.data.rows).to.deep.equal(
      required ? [1, 2] : [1, 2, null, 4],
    );
  }
});

it("delivers sibling stream items after a non-null violation with onError NULL", async () => {
  const schema = makeGrafastSchema({
    typeDefs: "type Query { rows: [Int!]! }",
    enableDeferStream: true,
    objects: {
      Query: { plans: { rows: () => constant([1, null, 3, "bad", 5]) } },
    },
  });
  const response = await grafast({
    schema,
    source: "{ rows @stream(initialCount: 1) }",
    onError: "NULL",
  });
  if (!(Symbol.asyncIterator in response))
    throw new Error("Expected streamed rows");
  const composed = new IncrementalResult();
  for await (const packet of response) {
    composed.apply(packet);
    if ("completed" in packet) {
      expect(
        packet.completed?.some((entry) => entry.errors !== undefined),
      ).not.to.equal(true);
    }
  }
  composed.assertComplete();
  expect(composed.data.rows).to.deep.equal([1, null, 3, null, 5]);
  expect(composed.errors.map((error) => error.path)).to.deep.equal([
    ["rows", 1],
    ["rows", 3],
  ]);
});

it("retains every introspection subfield when deferred selections overlap", async () => {
  const schema = makeGrafastSchema({
    typeDefs: "type Query { id: Int }",
    enableDeferStream: true,
  });
  const result = await grafast({
    schema,
    source:
      '{ t: __type(name: "Query") { name } ... @defer { t: __type(name: "Query") { kind } } }',
  });
  if (!(Symbol.asyncIterator in result))
    throw new Error("Expected deferred introspection");
  const packets = [];
  for await (const packet of result) packets.push(packet);
  expect(packets).to.deep.equal([
    {
      data: { t: { name: "Query" } },
      pending: [{ id: "0", path: [] }],
      hasNext: true,
    },
    {
      incremental: [{ id: "0", subPath: ["t"], data: { kind: "OBJECT" } }],
      completed: [{ id: "0" }],
      hasNext: false,
    },
  ]);
});

it("preserves incremental selections inside an introspection fragment", async () => {
  const schema = makeGrafastSchema({
    typeDefs: "type Query { id: Int }",
    enableDeferStream: true,
  });
  const result = await grafast({
    schema,
    source: `{
    t: __type(name:"Query") { ...TypeInfo }
  }
  fragment TypeInfo on __Type {
    fields { name }
    ... @defer(label:"types") { fields { type { kind } } }
  }`,
  });
  if (!(Symbol.asyncIterator in result))
    throw new Error("Expected a deferred field type");
  const packets = [];
  for await (const packet of result) packets.push(packet);
  expect(packets).to.deep.equal([
    {
      data: { t: { fields: [{ name: "id" }] } },
      pending: [{ id: "0", path: ["t"], label: "types" }],
      hasNext: true,
    },
    {
      incremental: [
        { id: "0", subPath: ["fields", 0], data: { type: { kind: "SCALAR" } } },
      ],
      completed: [{ id: "0" }],
      hasNext: false,
    },
  ]);
});

it("reads the stream label from the list layer for nullable items", async () => {
  const schema = makeGrafastSchema({
    typeDefs: "type Query { items: [Item] } type Item { id: Int! }",
    objects: {
      Query: { plans: { items: () => constant([{ id: 1 }, { id: 2 }]) } },
    },
    enableDeferStream: true,
  });
  const source = /* GraphQL */ `
    query Items {
      items @stream(label: "items") {
        id
      }
    }
  `;
  const payloads = await streamToArray(await grafast({ schema, source }));
  expect(payloads).to.deep.equal([
    {
      data: { items: [] },
      pending: [{ id: "0", label: "items", path: ["items"] }],
      hasNext: true,
    },
    {
      incremental: [{ id: "0", items: [{ id: 1 }, { id: 2 }] }],
      completed: [{ id: "0" }],
      hasNext: false,
    },
  ]);
});

it("outputs a constant returned by listItem for each initial and streamed item", async () => {
  class ConstantItemsStep extends SyncListCallbackStep<number, number[]> {
    listItem() {
      return constant(42);
    }
  }

  const schema = makeGrafastSchema({
    typeDefs: "type Query { items: [Int] }",
    objects: {
      Query: {
        plans: {
          items: () => new ConstantItemsStep(constant(1), () => [1, 2]),
        },
      },
    },
    enableDeferStream: true,
  });
  const result = await grafast({ schema, source: "{ items }" });
  expect(result).to.deep.equal({ data: { items: [42, 42] } });

  const payloads = await streamToArray(
    await grafast({ schema, source: "{ items @stream(initialCount: 1) }" }),
  );
  expect(payloads).to.deep.equal([
    {
      data: { items: [42] },
      pending: [{ id: "0", path: ["items"] }],
      hasNext: true,
    },
    {
      incremental: [{ id: "0", items: [42] }],
      completed: [{ id: "0" }],
      hasNext: false,
    },
  ]);
});

it("copies the right parent for each item returned by listItem", async () => {
  class ParentItemsStep extends SyncListCallbackStep<number, number[]> {
    listItem() {
      return this.getDep(0);
    }
  }

  const schema = makeGrafastSchema({
    typeDefs: /* GraphQL */ `
      type Query {
        groups: [Group!]!
      }
      type Group {
        copies: [Group]
        id: Int!
      }
    `,
    objects: {
      Query: { plans: { groups: () => constant([2, 0, 1]) } },
      Group: {
        plans: {
          id: ($group: Step<number>) => $group,
          copies: ($group: Step<number>) =>
            new ParentItemsStep($group, (n) =>
              Array.from({ length: n }, (_, i) => i),
            ),
        },
      },
    },
  });

  const result = await grafast({
    schema,
    source: "{ groups { copies { id } } }",
  });
  expect(result).to.deep.equal({
    data: {
      groups: [
        { copies: [{ id: 2 }, { id: 2 }] },
        { copies: [] },
        { copies: [{ id: 1 }] },
      ],
    },
  });
});
