/* eslint-disable graphile-export/exhaustive-deps, graphile-export/export-methods, graphile-export/export-plans, graphile-export/export-instances, graphile-export/export-subclasses, graphile-export/no-nested */
import { IncomingMessage } from "node:http";
import { Socket } from "node:net";
import { setImmediate as nextTurn } from "node:timers/promises";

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
  iterable,
  lambda,
  last,
  list,
  loadMany,
  loadOne,
  makeGrafastSchema,
  MaterializableCollectionStep,
  Step,
} from "../dist/index.js";
import { endResult, streamToArray } from "./incrementalUtils.ts";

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
    return indexMap((i) => callback(values0.at(i)));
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
              return iterable(
                lambda($i, async function* (i) {
                  yield* cb(i);
                }),
              ).items();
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
    const payloads = (await streamToArray(
      await grafast({
        schema,
        source,
        resolvedPreset,
        requestContext,
      }),
    )) as AsyncExecutionResult[];
    expect(payloads[0].data).to.deep.equal({
      list: [
        { id: 1, anotherList: [{ id: 1 }, { id: 2 }] },
        { id: 2, anotherList: [{ id: 2 }, { id: 3 }] },
      ],
    });
    expect(composeIncremental(payloads)).to.deep.equal({
      data: {
        list: [
          { id: 1, anotherList: [{ id: 1 }, { id: 2 }, { id: 3 }] },
          { id: 2, anotherList: [{ id: 2 }, { id: 3 }, { id: 4 }] },
        ],
      },
    });
  });
}

it("materializes synchronous iterables used by ordinary lists and connections", async () => {
  const rows = () => lambda(null, () => new Set([1, 2]));
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { native: [Int!] page: Page } type Page { nodes: [Int!] }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          native: rows,
          // @ts-expect-error Exercise the deprecated iterable input.
          page: () => connection(rows()),
        },
      },
    },
  });
  const result = await endResult(
    grafast({
      schema,
      source: "{ native streamed: native @stream page { nodes } }",
    }),
  );
  expect(result.errors).not.to.exist;
  expect(result.data).to.deep.equal({
    native: [1, 2],
    streamed: [1, 2],
    page: { nodes: [1, 2] },
  });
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
            return list([$first, $last]);
          },
        },
      },
    },
  });
  const result = await grafast({ schema, source: "{ bounds }" });
  expect(result).to.deep.equal({ data: { bounds: [10, 30] } });
  expect(completed).to.equal(1);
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
  if (!(Symbol.asyncIterator in streamed)) {
    throw new Error("Expected streamed rows");
  }
  expect(finished).to.equal(2);
  const payloads = (await streamToArray(streamed)) as AsyncExecutionResult[];
  expect(payloads[0].data).to.deep.equal({ rows: [] });
  expect(composeIncremental(payloads)).to.deep.equal(plain);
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

it("paginates a legacy iterable in both directions after collecting it", async () => {
  let finished = false;
  async function* rows() {
    yield* [1, 2, 3, 4, 5];
    finished = true;
  }
  const schema = makeGrafastSchema({
    typeDefs: `
      type Query { page(first: Int, offset: Int, last: Int): Page }
      type Page { nodes: [Int!]!, pageInfo: PageInfo! }
      type PageInfo { hasNextPage: Boolean!, hasPreviousPage: Boolean! }
    `,
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          page: (_, fieldArgs) =>
            // @ts-expect-error Exercise the deprecated async iterable input.
            connection(lambda(null, rows), { fieldArgs }),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source:
      "{ page(first: 1, offset: 2) { nodes @stream ... @defer { pageInfo { hasNextPage } } } }",
  });
  expect(finished).to.equal(true);
  const payloads = (await streamToArray(result)) as AsyncExecutionResult[];
  expect(payloads[0].data).to.deep.equal({ page: { nodes: [] } });
  expect(composeIncremental(payloads)).to.deep.equal({
    data: { page: { nodes: [3], pageInfo: { hasNextPage: true } } },
  });
  const lastPage = await grafast({
    schema,
    source:
      "{ page(last: 2) { nodes @stream(initialCount: 3) pageInfo { hasPreviousPage } } }",
  });
  expect(lastPage).to.deep.equal({
    data: { page: { nodes: [4, 5], pageInfo: { hasPreviousPage: true } } },
  });
});

it("awaits each legacy connection page flag in the group that selects it", async () => {
  const previous = Promise.withResolvers<boolean>();
  class Page extends Step {
    paginationSupport = { full: true, cursor: true } as const;
    applyPagination() {}
    setNeedsHasMore() {}
    isSyncAndSafe = true;
    execute() {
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
  try {
    const result = await grafast({
      schema,
      source:
        "{ page { nodes pageInfo { hasNextPage ... @defer { hasPreviousPage } } } }",
    });
    if (!(Symbol.asyncIterator in result)) {
      throw new Error("Expected a deferred page flag");
    }
    const composed = new IncrementalResult();
    const initial = await result.next();
    if (initial.done) throw new Error("Missing the initial connection payload");
    composed.apply(initial.value);
    expect(composed.data.page).to.deep.equal({
      nodes: [1],
      pageInfo: { hasNextPage: true },
    });
    previous.reject(new Error("Previous page unavailable"));
    for await (const packet of result) {
      composed.apply(packet);
    }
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

it("replays an async loadMany result for repeated parent keys with streaming enabled or disabled", async () => {
  async function* rows(key: number) {
    yield key;
    yield key + 10;
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { parents: [Parent!]! } type Parent { rows: [Int!]! }",
    enableDeferStream: true,
    objects: {
      Query: { plans: { parents: () => constant([1, 1, 2]) } },
      Parent: {
        plans: {
          rows: ($key: Step<number>) =>
            // @ts-expect-error Exercise legacy async iterable list support.
            loadMany($key, (keys) => keys.map(rows)),
        },
      },
    },
  });
  const source =
    "query($stream: Boolean! = true) { parents { rows @stream(if: $stream) } }";
  for (const stream of [false, true]) {
    const result = await grafast({
      schema,
      source,
      variableValues: { stream },
    });
    expect(Symbol.asyncIterator in result).to.equal(stream);
    const { data, errors } = await endResult(result);
    expect(errors).not.to.exist;
    expect(data).to.deep.equal({
      parents: [{ rows: [1, 11] }, { rows: [1, 11] }, { rows: [2, 12] }],
    });
  }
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
      null,
      flagError(new Error("row failed")),
      6,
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
      await nextTurn();
      expect(completed).to.equal(false);
    } finally {
      pending.resolve(3);
    }

    const result = await execution;
    if (!(Symbol.asyncIterator in result)) {
      throw new Error("Expected streamed rows");
    }
    const payloads = (await streamToArray(result)) as AsyncExecutionResult[];
    expect(payloads[0].data).to.deep.equal({
      rows: initialCount === 0 ? [] : [1],
    });
    const composed = composeIncremental(payloads);
    expect(composed.data).to.deep.equal({ rows: [1, null, 3, null, null, 6] });
    expect(
      composed.errors?.map((error) => [error.message, error.path]),
    ).to.deep.equal([
      ["bad row", ["rows", 1]],
      ["row failed", ["rows", 4]],
    ]);
  });
}

async function streamRowsWithDeferredDetail(
  rows: () => Iterator<number>,
  loadDetail: (ids: readonly number[]) => Promise<readonly number[]>,
  source: string,
) {
  class Rows extends MaterializableCollectionStep<number> {
    execute(): MaterializableCollectionSpec<number> {
      const iterator = rows();
      function read(size: number): CollectionPage<number> {
        const items: number[] = [];
        while (items.length < size) {
          const entry = iterator.next();
          if (entry.done) return { results: [items], next: false };
          items.push(entry.value);
        }
        return { results: [items], next: () => read(100) };
      }
      return {
        getFirstPage: ({ requiredPrefixLength }) => read(requiredPrefixLength),
        onDestroy: () => iterator.return?.(),
      };
    }
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { rows: [Row!]!, other: [Int!]! } type Row { id: Int!, detail: Int!, children: [Row!]! }",
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          other: () => constant([40, 41]),
          rows: () => new Rows().items(),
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
  return result;
}

for (const nestedStream of [false, true]) {
  it(`finishes the initial prefix's nested work while an unrelated stream advances (nested stream: ${nestedStream})`, async () => {
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let pulled = 0;
    function* rows() {
      while (pulled < 2) {
        yield pulled++;
      }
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
    let checked = false;
    try {
      for await (const packet of iterator) {
        composed.apply(packet);
        if (!checked && composed.data.other.length === 2) {
          checked = true;
          await started.promise;
          expect(pulled).to.equal(1);
          release.resolve();
        }
      }
      expect(checked).to.equal(true);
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

for (const initialCount of [0, 1]) {
  it(`closes the source when cancelled during a nested defer (initialCount: ${initialCount})`, async () => {
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const closed = Promise.withResolvers<void>();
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
    const iterator = await streamRowsWithDeferredDetail(
      rows,
      async (ids) => {
        started.resolve();
        await release.promise;
        return ids;
      },
      `{ rows @stream(initialCount: ${initialCount}) { id ... @defer { detail } } }`,
    );
    try {
      await iterator.next();
      if (initialCount === 0) await iterator.next();
      await started.promise;
      await iterator.return();
      await closed.promise;
      expect(pulled).to.equal(initialCount === 0 ? 100 : 1);
    } finally {
      release.resolve();
      await iterator.return();
    }
  });
}

it("finishes a streamed page's nested defers before reading the next page", async () => {
  let pulled = 0;
  let completed = 0;
  function* rows() {
    while (pulled < 201) {
      if (pulled % 100 === 0) {
        expect(completed).to.equal(pulled);
      }
      yield pulled++;
    }
  }
  const result = await streamRowsWithDeferredDetail(
    rows,
    async (ids) => {
      await nextTurn();
      completed += ids.length;
      return ids;
    },
    "{ rows @stream { id ... @defer { detail } } }",
  );
  const composed = await endResult(result);
  expect(composed.errors).not.to.exist;
  expect(composed.data?.rows).to.deep.equal(
    Array.from({ length: 201 }, (_, id) => ({ id, detail: id })),
  );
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
    if (!(Symbol.asyncIterator in result)) {
      throw new Error("Expected streamed rows");
    }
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
  if (!(Symbol.asyncIterator in response)) {
    throw new Error("Expected streamed rows");
  }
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
  if (!Array.isArray(payloads)) throw new Error("Expected streamed items");
  expect(payloads[0].data).to.deep.equal({ items: [42] });
  expect(composeIncremental(payloads)).to.deep.equal(result);
});

it("copies the right parent for each item returned by listItem", async () => {
  class ParentItemsStep extends SyncListCallbackStep<number, number[]> {
    deduplicate(peers: this[]) {
      return peers;
    }
    listItem() {
      return this.getDep(0);
    }
  }

  const schema = makeGrafastSchema({
    enableDeferStream: true,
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
  const streamed = await endResult(
    grafast({
      schema,
      source:
        "{ groups { a: copies @stream { id } b: copies @stream { id } } }",
    }),
  );
  expect(streamed.errors).not.to.exist;
  expect(streamed.data).to.deep.equal({
    groups: [
      { a: [{ id: 2 }, { id: 2 }], b: [{ id: 2 }, { id: 2 }] },
      { a: [], b: [] },
      { a: [{ id: 1 }], b: [{ id: 1 }] },
    ],
  });
});
