import { strict as assert } from "node:assert";

import { IncrementalResult } from "@localrepo/test-helpers";
import { it } from "mocha";

import {
  constant,
  grafast,
  iterable,
  lambda,
  makeGrafastSchema,
} from "../dist/index.js";

for (const emulated of [false, true]) {
  it(`fetches a gated iterable incrementally or in full through ${emulated ? "a resolver" : "iterable()"}`, async () => {
    const gate = Promise.withResolvers<void>();
    async function* rows() {
      yield 1;
      await gate.promise;
      yield 2;
    }
    const schema = makeGrafastSchema({
      typeDefs: "type Query { values: [Int!]! }",
      enableDeferStream: true,
      objects: {
        Query: {
          plans: {
            values: emulated
              ? { resolve: rows }
              : () => iterable(lambda(null, rows)).items(),
          },
        },
      },
    });
    const streamed = await grafast({
      schema,
      source: "{ values @stream(initialCount: 1) }",
    });
    assert.ok(Symbol.asyncIterator in streamed);
    const result = new IncrementalResult();
    try {
      const initial = await streamed.next();
      assert.ok(!initial.done);
      result.apply(initial.value);
      assert.deepEqual(result.data.values, [1]);
      gate.resolve();
      for await (const packet of streamed) {
        result.apply(packet);
      }
      result.assertComplete();
      assert.deepEqual(result.errors, []);
      assert.deepEqual(result.data.values, [1, 2]);
    } finally {
      gate.resolve();
      await streamed.return();
    }
    const ordinary = await grafast({ schema, source: "{ values }" });
    assert.ok("data" in ordinary);
    assert.deepEqual(ordinary.data?.values, [1, 2]);
  });
}

it("adapts both levels of a nested resolver list and locates a failed inner iterator", async () => {
  async function* generate(i: number) {
    if (i === 0) throw new Error("bad list");
    yield i;
  }
  function* groups() {
    yield Object.freeze([Promise.resolve(1), Promise.resolve(2)]);
    yield new Set([3, 4]);
    yield null;
    yield generate(5);
    yield generate(0);
  }
  const schema = makeGrafastSchema({
    typeDefs: "type Query { groups: [[Int]] }",
    objects: { Query: { plans: { groups: { resolve: groups } } } },
  });
  const result = await grafast({ schema, source: "{ groups }" });
  assert.ok("data" in result);
  assert.deepEqual(result.data?.groups, [[1, 2], [3, 4], null, [5], null]);
  assert.deepEqual(
    result.errors?.map((e) => [e.path, e.message]),
    [[["groups", 4], "bad list"]],
  );
});

it("delivers ready items and carries pending reads and promised items into the next batch", async () => {
  const gate = Promise.withResolvers<number>();
  let pulls = 0;
  async function* slow() {
    pulls++;
    yield await gate.promise;
  }
  function* fast() {
    pulls++;
    yield 1;
    yield 2;
    yield gate.promise;
    yield 4;
  }
  const shared = fast();
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { parents: [Parent!]! } type Parent { values: [Int] }",
    enableDeferStream: true,
    objects: {
      Query: { plans: { parents: () => constant([0, 1, 2]) } },
      Parent: {
        plans: {
          values: { resolve: (i: number) => (i === 0 ? slow() : shared) },
        },
      },
    },
  });
  const response = await grafast({
    schema,
    source: "{ parents { values @stream } }",
  });
  assert.ok(Symbol.asyncIterator in response);
  const iterator = response[Symbol.asyncIterator]();
  const result = new IncrementalResult();
  try {
    assert.equal(pulls, 0);
    const initial = await iterator.next();
    assert.ok(!initial.done);
    result.apply(initial.value);
    while (result.data.parents[2].values.length < 2) {
      const batch = await iterator.next();
      assert.ok(!batch.done);
      result.apply(batch.value);
    }
    assert.deepEqual(result.data.parents, [
      { values: [] },
      { values: [1, 2] },
      { values: [1, 2] },
    ]);
    gate.resolve(3);
    for await (const packet of response) {
      result.apply(packet);
    }
    result.assertComplete();
    assert.deepEqual(result.data.parents, [
      { values: [3] },
      { values: [1, 2, 3, 4] },
      { values: [1, 2, 3, 4] },
    ]);
  } finally {
    gate.resolve(3);
    await iterator.return?.();
  }
});

it("announces a completed iterator while reads are pending and closes the others on abort", async () => {
  const controller = new AbortController();
  const pending = Promise.withResolvers<IteratorResult<number>>();
  const closed: number[] = [];
  function values(i: number) {
    let first = true;
    return {
      [Symbol.asyncIterator]() {
        return this;
      },
      async next() {
        if (first) {
          first = false;
          return { done: false, value: i };
        }
        return i === 0 ? { done: true } : pending.promise;
      },
      async return() {
        closed.push(i);
        return { done: true };
      },
    };
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { parents: [Parent!]! } type Parent { values: [Int!] }",
    enableDeferStream: true,
    objects: {
      Query: { plans: { parents: () => constant([0, 1, 2]) } },
      Parent: { plans: { values: { resolve: values } } },
    },
  });
  const result = await grafast({
    schema,
    source: "{ parents { values @stream(initialCount: 1) } }",
    abortSignal: controller.signal,
  });
  assert.ok(Symbol.asyncIterator in result);
  try {
    const initial = await result.next();
    assert.ok(!initial.done && "pending" in initial.value);
    const completed = initial.value.pending?.find(({ path }) => path[1] === 0);
    assert.ok(completed);
    const notice = await result.next();
    assert.ok(!notice.done && "completed" in notice.value);
    assert.deepEqual(notice.value.completed, [{ id: completed.id }]);
    controller.abort();
    assert.deepEqual(closed.sort(), [1, 2]);
    pending.reject(new Error("cancelled read"));
  } finally {
    pending.resolve({ done: true, value: undefined });
    await result.return();
  }
});
