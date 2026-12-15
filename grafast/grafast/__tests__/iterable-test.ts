import { strict as assert } from "node:assert";

import { IncrementalResult } from "@localrepo/test-helpers";
import {
  buildSchema,
  experimentalExecuteIncrementally,
  GraphQLSchema,
  GraphQLStreamDirective,
  parse,
} from "graphql-v17";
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
    let gate = Promise.withResolvers<void>();
    let second = Promise.withResolvers<void>();
    let pulls = 0;
    async function* rows() {
      pulls++;
      yield 1;
      pulls++;
      second.resolve();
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
    const output = streamed[Symbol.asyncIterator]();
    const assembled = new IncrementalResult();
    try {
      assert.equal(pulls, 1);
      const initial = await output.next();
      assert.ok(!initial.done);
      assembled.apply(initial.value);
      assert.deepEqual(assembled.data.values, [1]);
      const following = output.next();
      await second.promise;
      gate.resolve();
      const entry = await following;
      assert.ok(!entry.done);
      assembled.apply(entry.value);
      for (;;) {
        const entry = await output.next();
        if (entry.done) break;
        assembled.apply(entry.value);
      }
      assembled.assertComplete();
      assert.deepEqual(assembled.data.values, [1, 2]);
    } finally {
      gate.resolve();
      await output.return?.();
    }

    gate = Promise.withResolvers<void>();
    second = Promise.withResolvers<void>();
    const ordinary = Promise.resolve(grafast({ schema, source: "{ values }" }));
    await second.promise;
    let delivered = false;
    void ordinary.then(() => {
      delivered = true;
    });
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(delivered, false);
    gate.resolve();
    const result = await ordinary;
    assert.ok(!("next" in result) && "data" in result);
    assert.deepEqual(result.data?.values, [1, 2]);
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
    for await (const packet of response) result.apply(packet);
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

for (const rejects of [false, true]) {
  it(`closes open iterators on abort before pending reads ${rejects ? "reject" : "fulfil"}`, async () => {
    const controller = new AbortController();
    const pending = Promise.withResolvers<IteratorResult<number>>();
    const started = Promise.withResolvers<void>();
    const closed: number[] = [];
    const cleanupErrors: unknown[] = [];
    const schema = makeGrafastSchema({
      typeDefs:
        "type Query { parents: [Parent!]! } type Parent { values: [Int!] }",
      enableDeferStream: true,
      objects: {
        Query: { plans: { parents: () => constant([0, 1, 2, 3]) } },
        Parent: {
          plans: {
            values: {
              resolve(i: number) {
                let first = true;
                return {
                  [Symbol.asyncIterator]() {
                    return this;
                  },
                  next() {
                    if (first) {
                      first = false;
                      return Promise.resolve({ done: false, value: i });
                    }
                    if (i === 0) return Promise.resolve({ done: true });
                    started.resolve();
                    return pending.promise;
                  },
                  return() {
                    closed.push(i);
                    if (i === 1) throw new Error("synchronous close failure");
                    if (i === 2)
                      return Promise.reject(
                        new Error("asynchronous close failure"),
                      );
                    return Promise.resolve({ done: true });
                  },
                };
              },
            },
          },
        },
      },
    });
    const result = await grafast({
      schema,
      source: "{parents { values @stream(initialCount: 1) }}",
      abortSignal: controller.signal,
    });
    assert.ok(Symbol.asyncIterator in result);
    const iterator = result[Symbol.asyncIterator]();
    const original = console.error;
    try {
      assert.equal((await iterator.next()).done, false);
      const read = Promise.resolve(iterator.next()).catch(() => undefined);
      await started.promise;
      if (rejects) {
        // A closure alone must reach the client while the other reads are
        // pending. Cancel without requesting another result.
        const notice = await read;
        assert.ok(notice && !notice.done && "completed" in notice.value);
        assert.equal(notice.value.completed?.length, 1);
      }
      console.error = (_message, error) => {
        cleanupErrors.push(error);
      };
      controller.abort();
      await read;
      assert.deepEqual(closed.sort(), [1, 2, 3]);
      if (rejects) pending.reject(new Error("cancelled read"));
      else pending.resolve({ done: false, value: 42 });
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(cleanupErrors.length, 2);
    } finally {
      pending.resolve({ done: true, value: undefined });
      console.error = original;
      await iterator.return?.();
    }
  });
}

for (const asyncSource of [false, true]) {
  for (const type of ["[Int]", "[Int!]"]) {
    for (const directive of [
      "",
      "@stream(initialCount: 1)",
      "@stream(initialCount: 2)",
    ]) {
      it(`matches GraphQL.js for promised ${type} items (async=${asyncSource}, ${directive})`, async () => {
        function* items() {
          yield Promise.resolve(42);
          yield Promise.reject(new Error("Oops"));
          yield 43;
        }
        function numbers() {
          const iterator = items();
          return asyncSource
            ? {
                [Symbol.asyncIterator]() {
                  return this;
                },
                async next() {
                  return iterator.next();
                },
              }
            : iterator;
        }
        const result = await compareListResolver(numbers, type, directive);
        assert.deepEqual(result.errors[0].path, ["numbers", 1]);
      });
    }
  }
}

for (const asyncSource of [false, true]) {
  it(`matches GraphQL.js when the list iterator's next fails (async=${asyncSource})`, async () => {
    function numbers() {
      let emitted = false;
      function next(): IteratorResult<number> {
        if (emitted) throw new Error("source failed");
        emitted = true;
        return { done: false, value: 42 };
      }
      return asyncSource
        ? { [Symbol.asyncIterator]: () => ({ next: async () => next() }) }
        : { [Symbol.iterator]: () => ({ next }) };
    }
    for (const directive of ["", "@stream", "@stream(initialCount: 1)"]) {
      await compareListResolver(numbers, "[Int]", directive);
    }
  });
}

async function compareListResolver(
  numbers: () => unknown,
  type: string,
  directive: string,
) {
  const typeDefs = `type Query { numbers: ${type}, sibling: Int }`;
  const schema = makeGrafastSchema({
    typeDefs,
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          numbers: { resolve: numbers },
          sibling: () => constant(7),
        },
      },
    },
  });
  const base = buildSchema(typeDefs);
  const reference = new GraphQLSchema({
    ...base.toConfig(),
    directives: [...base.getDirectives(), GraphQLStreamDirective],
  });
  const source = `{ numbers ${directive} sibling }`;
  const expected = new IncrementalResult();
  const outcome = await experimentalExecuteIncrementally({
    schema: reference,
    document: parse(source),
    rootValue: { numbers, sibling: 7 },
  });
  if ("initialResult" in outcome) {
    expected.apply(outcome.initialResult);
    for await (const packet of outcome.subsequentResults)
      expected.apply(packet);
  } else {
    expected.apply({ ...outcome, hasNext: false });
  }
  expected.assertComplete();
  const response = await grafast({
    schema,
    source,
    onError: "PROPAGATE",
  });
  const result = new IncrementalResult();
  if (Symbol.asyncIterator in response) {
    for await (const packet of response) result.apply(packet);
  } else {
    result.apply({ ...response, hasNext: false });
  }
  result.assertComplete();
  assert.deepEqual(result.data, expected.data);
  assert.deepEqual(
    result.errors.map((e) => [e.message, e.path]),
    expected.errors.map((e) => [e.message, e.path]),
  );
  return result;
}
