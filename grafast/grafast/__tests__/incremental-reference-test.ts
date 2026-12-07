import { strict as assert } from "node:assert";

import { IncrementalResult } from "@localrepo/test-helpers";
import {
  buildSchema,
  experimentalExecuteIncrementally,
  GraphQLDeferDirective,
  GraphQLSchema,
  GraphQLStreamDirective,
  parse,
  validate,
} from "graphql-v17";
import { it } from "mocha";

import { constant, grafast, makeGrafastSchema } from "../dist/index.js";

const typeDefs = `
  type Query { posts: [Post!]! }
  type Post { id: Int!, count: Int!, score: Int }
`;
const posts = [
  { id: 1, count: 7, score: 3 },
  { id: 2, count: 9, score: "invalid" },
];
const base = buildSchema(typeDefs);
const reference = new GraphQLSchema({
  ...base.toConfig(),
  directives: [
    ...base.getDirectives(),
    GraphQLDeferDirective,
    GraphQLStreamDirective,
  ],
});
const schema = makeGrafastSchema({
  typeDefs,
  enableDeferStream: true,
  objects: { Query: { plans: { posts: () => constant(posts) } } },
});

type Packet = Parameters<IncrementalResult["apply"]>[0];
type Path = readonly (string | number)[];

function collectPaths(value: unknown, path: Path, output: Set<string>) {
  if (value !== null && typeof value === "object") {
    if (Array.isArray(value)) {
      value.forEach((item, i) => collectPaths(item, [...path, i], output));
    } else {
      for (const [key, field] of Object.entries(value)) {
        collectPaths(field, [...path, key], output);
      }
    }
  } else {
    output.add(JSON.stringify(path));
  }
}

// Compare each pending group's contribution independent of its transport ID,
// the number of items in a patch, and the order in which siblings publish.
function summarize(packets: readonly Packet[]) {
  const composed = new IncrementalResult();
  const groups = new Map<string, Set<string>>();
  const pathsById = new Map<string, Set<string>>();
  for (const { pending, incremental, completed, hasNext, ...rest } of packets) {
    composed.apply({ ...rest, pending });
    for (const notice of pending ?? []) {
      const path = JSON.stringify([notice.path, notice.label]);
      assert.ok(!groups.has(path), `Duplicate labelled group ${path}`);
      const paths = new Set<string>();
      groups.set(path, paths);
      pathsById.set(notice.id, paths);
    }
    for (const patch of incremental ?? []) {
      const paths = pathsById.get(patch.id)!;
      composed.apply({ incremental: [patch] }, (path, value) =>
        collectPaths(value, path, paths),
      );
    }
    composed.apply({ completed, hasNext });
  }
  composed.assertComplete();
  return {
    initial: structuredClone(packets[0].data),
    groups,
    data: composed.data,
    errors: composed.errors.map(({ message, path }) => ({ message, path })),
  };
}

for (const [name, source] of [
  [
    "overlapping fields with contributions at multiple item paths",
    `{
    posts { id }
    ... @defer(label: "counts") { posts { id count } }
  }`,
  ],
  [
    "a deferred stream with its own prefix and pending ID",
    `{
    posts @stream(label: "ids", initialCount: 1) { id }
    ... @defer(label: "counts") {
      counts: posts @stream(label: "rest", initialCount: 1) { count }
    }
  }`,
  ],
  [
    "deferred fields and a nullable field error in later streamed items",
    `{
    posts @stream(label: "posts", initialCount: 1) {
      id score ... @defer(label: "count") { count }
    }
  }`,
  ],
]) {
  it(`matches GraphQL.js v17 incremental delivery for ${name}`, async () => {
    const document = parse(source);
    assert.deepEqual(validate(reference, document), []);
    const result = await experimentalExecuteIncrementally({
      schema: reference,
      document,
      rootValue: { posts },
    });
    assert.ok("initialResult" in result);
    const expected: Packet[] = [result.initialResult];
    for await (const packet of result.subsequentResults) expected.push(packet);

    const response = await grafast({ schema, source, onError: "PROPAGATE" });
    assert.ok(Symbol.asyncIterator in response);
    const actual: Packet[] = [];
    for await (const packet of response) actual.push(packet);
    assert.deepEqual(summarize(actual), summarize(expected));
  });
}

it("rejects conflicting streams on the same response key under v17 validation", () => {
  const document = parse(`{
    posts @stream(label: "ids", initialCount: 1) { id }
    ... @defer(label: "counts") {
      posts @stream(label: "rest", initialCount: 1) { count }
    }
  }`);
  const errors = validate(reference, document);
  assert.equal(errors.length, 1);
  assert.match(errors[0].message, /conflict.*stream/i);
});
