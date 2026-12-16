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
  let finished = false;
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: `
      type Query { dummy: Boolean }
      type Mutation { write: Payload!, finished: Boolean! }
      type Payload { rows: [Row!]! }
      type Row { id: Int!, detail: Int! }
    `,
    objects: {
      Mutation: {
        plans: {
          write: { resolve: () => ({ rows: [{ id: 1 }, { id: 2 }] }) },
          finished: { resolve: () => finished },
        },
      },
      Row: {
        plans: {
          detail: {
            async resolve({ id }: { id: number }) {
              if (id === 2) {
                await nextTurn();
                finished = true;
              }
              return id + 100;
            },
          },
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source: `mutation {
      write { rows @stream(initialCount: 1) { id ... @defer { detail } } }
      finished
    }`,
  });
  assert.ok("data" in result);
  assert.equal(result.errors, undefined);
  assert.deepEqual(structuredClone(result.data), {
    write: {
      rows: [
        { id: 1, detail: 101 },
        { id: 2, detail: 102 },
      ],
    },
    finished: true,
  });
});

it("projects an earlier mutation payload before the next field changes its value", async () => {
  const state = { version: 0 };
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "scalar Version type Query { dummy: Boolean } type Mutation { change: Payload! } type Payload { version: Version! }",
    scalars: {
      Version: {
        serialize(value) {
          return (value as typeof state).version;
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
      const result = await execute({
        schema,
        document: parse(source),
        outputDataAsString: asString,
        resolvedPreset: resolvePreset({}),
      });
      assert.ok(!("next" in result));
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
    assert.deepEqual(result.data[skip ? "a" : "b"].rows, [1, 2]);
    assert.deepEqual(
      modes,
      skip ? ["streamOnly"] : ["materializeOnly", "streamOnly"],
    );
  }
});

it("keeps an earlier mutation's output error at its field path", async () => {
  let writes = 0;
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { dummy: Boolean } type Mutation { write(id: Int!): Payload! } type Payload { values: [Int!]! }",
    objects: {
      Mutation: {
        plans: {
          write: {
            resolve(_root: unknown, { id }: { id: number }) {
              writes++;
              return { values: id === 1 ? ["invalid"] : [2] };
            },
          },
        },
      },
    },
  });
  for (const onError of ["NULL", "PROPAGATE"] as const) {
    writes = 0;
    const result = await grafast({
      schema,
      onError,
      source:
        "mutation { before: write(id: 1) { ... @defer { values @stream } } after: write(id: 2) { values } }",
    });
    assert.ok(!("next" in result));
    assert.equal(writes, 2);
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
