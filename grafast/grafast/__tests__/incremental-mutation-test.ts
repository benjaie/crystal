import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";

import { IncrementalResult } from "@localrepo/test-helpers";
import { resolvePreset } from "graphile-config";
import { parse } from "graphql";
import { it } from "mocha";

import type { MaterializableCollectionSpec } from "../dist/index.js";
import {
  execute,
  grafast,
  makeGrafastSchema,
  MaterializableCollectionStep,
} from "../dist/index.js";

it("rejects root @stream before mutations execute or subscriptions start", async () => {
  let calls = 0;
  function unexpected(): never {
    calls++;
    throw new Error("Unexpected execution");
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: `
      type Query { dummy: Boolean }
      type Mutation { change: [Int] }
      type Subscription { events: [Int] }
    `,
    objects: {
      Mutation: { plans: { change: { resolve: unexpected } } },
      Subscription: { plans: { events: { subscribe: unexpected } } },
    },
  });
  for (const source of [
    "mutation { a: change ... on Mutation { b: change @stream } }",
    "subscription { events @stream }",
  ]) {
    const result = await execute({ schema, document: parse(source) });
    assert.ok(!("next" in result));
    assert.match(result.errors![0].message, /@stream.*root/);
    assert.equal(calls, 0);
  }
});

it("completes each mutation field's streamed items and nested defers before executing the next field", async () => {
  const reached = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const calls: string[] = [];
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: `
      type Query { dummy: Boolean }
      type Mutation { write(id: Int!): Payload! }
      type Payload { rows: [Row!]! }
      type Row { id: Int!, detail: Int! }
    `,
    objects: {
      Mutation: {
        plans: {
          write: {
            resolve(_root: unknown, args: { id: number }) {
              calls.push(`write ${args.id}`);
              return { rows: [{ id: args.id * 10 }, { id: args.id * 10 + 1 }] };
            },
          },
        },
      },
      Row: {
        plans: {
          detail: {
            async resolve({ id }: { id: number }) {
              if (id === 11) {
                reached.resolve();
                await release.promise;
              }
              calls.push(`detail ${id}`);
              return id + 100;
            },
          },
        },
      },
    },
  });
  const result = new IncrementalResult();
  const run = (async () => {
    const response = await grafast({
      schema,
      source: `mutation {
      first: write(id: 1) { rows @stream(initialCount: 1) { id ... @defer { detail } } }
      second: write(id: 2) { rows @stream { id ... @defer { detail } } }
    }`,
    });
    assert.ok(Symbol.asyncIterator in response);
    for await (const packet of response) result.apply(packet);
    result.assertComplete();
    assert.deepEqual(result.errors, []);
  })();
  try {
    await Promise.race([reached.promise, run]);
    await nextTurn();
    assert.ok(!calls.includes("write 2"), calls.join(", "));
  } finally {
    release.resolve();
    await run;
  }
  assert.ok(calls.indexOf("detail 11") < calls.indexOf("write 2"));
  assert.deepEqual(result.data, {
    first: {
      rows: [
        { id: 10, detail: 110 },
        { id: 11, detail: 111 },
      ],
    },
    second: {
      rows: [
        { id: 20, detail: 120 },
        { id: 21, detail: 121 },
      ],
    },
  });
});

it("projects an earlier mutation payload before the next field changes its value", async () => {
  const state = { version: 0 };
  const serialized: number[] = [];
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "scalar Version type Query { dummy: Boolean } type Mutation { change: Payload! } type Payload { version: Version! }",
    scalars: {
      Version: {
        serialize(value) {
          assert.equal(value, state);
          serialized.push(state.version);
          return state.version;
        },
      },
    },
    objects: {
      Mutation: {
        plans: {
          change: {
            resolve() {
              state.version++;
              return { version: state };
            },
          },
        },
      },
    },
  });
  for (const source of [
    "mutation { a: change { ... @defer { version } } b: change { version } }",
    "mutation { ... @defer { a: change { version } } ... @defer { b: change { version } } }",
    "mutation { a: change { version } ... @defer { b: change { version } } }",
  ]) {
    for (const asString of [false, true]) {
      state.version = 0;
      serialized.length = 0;
      const result = await execute({
        schema,
        document: parse(source),
        outputDataAsString: asString,
        resolvedPreset: resolvePreset({}),
      });
      assert.ok(!("next" in result));
      assert.deepEqual(serialized, [1, 2]);
      assert.equal(
        asString ? result.data : JSON.stringify(result.data),
        '{"a":{"version":1},"b":{"version":2}}',
      );
    }
  }
});

it("materializes earlier collections and streams the last selected mutation field", async () => {
  const modes: string[] = [];
  class Rows extends MaterializableCollectionStep<number> {
    execute(): MaterializableCollectionSpec<number> {
      return {
        onPrepare({ mode }) {
          modes.push(mode);
        },
        getFirstPage() {
          return { results: [[1, 2]], next: false };
        },
      };
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { dummy: Boolean } type Mutation { change: Payload! } type Payload { rows: [Int!]! }",
    objects: {
      Mutation: { plans: { change: { resolve: () => ({}) } } },
      Payload: { plans: { rows: () => new Rows().items() } },
    },
  });
  const source = `mutation($skip: Boolean!) {
    a: change { ...Rows }
    b: change @skip(if: $skip) { ...Rows }
    kind: __typename
  }
  fragment Rows on Payload { rows @stream(initialCount: 1) }`;
  for (const skip of [false, true]) {
    modes.length = 0;
    const response = await grafast({
      schema,
      source,
      variableValues: { skip },
    });
    assert.ok(Symbol.asyncIterator in response);
    const result = new IncrementalResult();
    for await (const packet of response) {
      result.apply(packet);
      if ("data" in packet) {
        assert.deepEqual(
          result.data,
          skip
            ? { a: { rows: [1] }, kind: "Mutation" }
            : { a: { rows: [1, 2] }, b: { rows: [1] }, kind: "Mutation" },
        );
      }
    }
    result.assertComplete();
    assert.deepEqual(result.errors, []);
    assert.deepEqual(
      modes,
      skip ? ["streamOnly"] : ["materializeOnly", "streamOnly"],
    );
  }
});

it("keeps an earlier mutation's output error at its field path", async () => {
  const calls: number[] = [];
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { dummy: Boolean } type Mutation { write(id: Int!): Payload! } type Payload { values: [Int!]! }",
    objects: {
      Mutation: {
        plans: {
          write: {
            resolve(_root: unknown, { id }: { id: number }) {
              calls.push(id);
              return { values: id === 1 ? ["invalid"] : [2] };
            },
          },
        },
      },
    },
  });
  for (const onError of ["NULL", "PROPAGATE"] as const) {
    calls.length = 0;
    const result = await grafast({
      schema,
      onError,
      source:
        "mutation { before: write(id: 1) { ... @defer { values @stream } } after: write(id: 2) { values } }",
    });
    assert.ok(!("next" in result));
    assert.deepEqual(calls, [1, 2]);
    assert.deepEqual(
      result.errors?.map((error) => error.path),
      [["before", "values", 0]],
    );
    assert.equal(
      JSON.stringify(result.data),
      onError === "NULL"
        ? '{"before":{"values":[null]},"after":{"values":[2]}}'
        : "null",
    );
  }
});
