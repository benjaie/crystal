import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";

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

import type {
  ExecutionDetails,
  MaterializableCollectionSpec,
  Step,
} from "../dist/index.js";
import {
  access,
  constant,
  grafast,
  makeGrafastSchema,
  MaterializableCollectionStep,
} from "../dist/index.js";

const typeDefs = /* GraphQL */ `
  type Query {
    posts: [Post!]!
    feed: [Entry]
    lists: [[Int]]
    missing: Post
    numbers: [Int]
    required: [Int!]
    sibling: Int
  }
  interface Entry {
    id: Int!
  }
  type Post implements Entry {
    id: Int!
    count: Int!
    score: Int
  }
`;
const posts = [
  { __typename: "Post", id: 1, count: 7, score: 3 },
  { __typename: "Post", id: 2, count: 9, score: "invalid" },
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
class Posts extends MaterializableCollectionStep<(typeof posts)[number]> {
  execute({
    indexMap,
  }: ExecutionDetails): MaterializableCollectionSpec<(typeof posts)[number]> {
    return {
      getFirstPage({ requiredPrefixLength }) {
        const count = Math.min(requiredPrefixLength, posts.length);
        return {
          results: indexMap(() => posts.slice(0, count)),
          next:
            count === posts.length
              ? false
              : () => ({
                  results: indexMap(() => posts.slice(count)),
                  next: false,
                }),
        };
      },
    };
  }
}
const root = {
  posts,
  feed: posts,
  lists: [[1, 2], null, [], [3]],
  missing: null,
};
function makeSchema(gmc: boolean) {
  const rows = () => (gmc ? new Posts().items() : constant(posts));
  return makeGrafastSchema({
    typeDefs,
    enableDeferStream: true,
    interfaces: {
      Entry: {
        planType($input: Step<(typeof posts)[number]>) {
          return {
            $__typename: access($input, "__typename"),
            planForType: () => $input,
          };
        },
      },
    },
    objects: {
      Query: {
        plans: {
          posts: rows,
          feed: rows,
          lists: () => constant(root.lists),
          missing: () => constant(null),
        },
      },
    },
  });
}

type Packet = Parameters<IncrementalResult["apply"]>[0];
type Path = readonly (string | number)[];

function collectPaths(value: unknown, path: Path, output: Set<Path>) {
  if (value !== null && typeof value === "object") {
    if (Array.isArray(value)) {
      value.forEach((item, i) => collectPaths(item, [...path, i], output));
    } else {
      for (const [key, field] of Object.entries(value)) {
        collectPaths(field, [...path, key], output);
      }
    }
  } else {
    output.add(path);
  }
}

// Compare each pending group's contribution independent of its transport ID,
// the number of items in a patch, and the order in which siblings publish.
function summarize(packets: readonly Packet[]) {
  const groups = new Map<
    string,
    { path: Path; label: string | undefined; fields: Set<Path> }
  >();
  const composed = new IncrementalResult((path, value, id) =>
    collectPaths(value, path, groups.get(id)!.fields),
  );
  for (const packet of packets) {
    for (const notice of packet.pending ?? []) {
      groups.set(notice.id, {
        path: notice.path,
        label: notice.label,
        fields: new Set(),
      });
    }
    composed.apply(packet);
  }
  composed.assertComplete();
  return {
    initial: structuredClone(packets[0].data),
    groups: new Set(groups.values()),
    data: composed.data,
    errors: composed.errors.map(({ message, path }) => ({ message, path })),
  };
}

for (const [name, source] of [
  [
    "overlapping fields with contributions at multiple item paths",
    /* GraphQL */ `
      {
        posts {
          id
        }
        ... @defer(label: "counts") {
          posts {
            id
            count
          }
        }
      }
    `,
  ],
  [
    "overlapping introspection fields with a deferred selection in a fragment",
    /* GraphQL */ `
      {
        t: __type(name: "Post") {
          ...TypeInfo
        }
        ... @defer {
          t: __type(name: "Post") {
            kind
          }
        }
      }
      fragment TypeInfo on __Type {
        fields {
          name
        }
        ... @defer(label: "types") {
          fields {
            type {
              kind
            }
          }
        }
      }
    `,
  ],
  [
    "a deferred stream with its own prefix and pending ID",
    /* GraphQL */ `
      {
        posts @stream(label: "ids", initialCount: 1) {
          id
        }
        ... @defer(label: "counts") {
          counts: posts @stream(label: "rest", initialCount: 1) {
            count
          }
        }
      }
    `,
  ],
  [
    "deferred fields and a nullable field error in later streamed items",
    /* GraphQL */ `
      {
        posts @stream(label: "posts", initialCount: 1) {
          id
          score
          ... @defer(label: "count") {
            count
          }
        }
      }
    `,
  ],
  [
    "unlabelled sibling defers",
    /* GraphQL */ `
      {
        ... @defer {
          a: posts {
            id
          }
        }
        ... @defer {
          b: posts {
            count
          }
        }
      }
    `,
  ],
  [
    "abstract list entries",
    /* GraphQL */ `
      {
        feed @stream(label: "entries", initialCount: 1) {
          id
          ... on Post {
            ... @defer {
              count
            }
          }
        }
      }
    `,
  ],
  [
    "nested lists and a nullable ancestor",
    /* GraphQL */ `
      {
        lists @stream(initialCount: 1)
        missing {
          id
          ... @defer {
            count
          }
        }
      }
    `,
  ],
  [
    "cached directive variables",
    /* GraphQL */ `
      query ($enabled: Boolean!) {
        posts @stream(if: $enabled, initialCount: 1) {
          id
          ... @defer(if: $enabled) {
            count
          }
        }
      }
    `,
  ],
]) {
  const usesPosts = source.includes("posts") || source.includes("feed");
  for (const gmc of usesPosts ? [false, true] : [false]) {
    it(`matches GraphQL.js v17 for ${name} with ${gmc ? "a collection" : "arrays"}`, async () => {
      const schema = makeSchema(gmc);
      for (const enabled of source.includes("$enabled")
        ? [true, false, true]
        : [true]) {
        await compare(schema, source, root, { enabled });
      }
    });
  }
}

it("uses the most specific pending path for a field shared by defers", async () => {
  const schema = makeGrafastSchema({
    typeDefs,
    enableDeferStream: true,
    objects: {
      Query: { plans: { posts: () => constant(posts) } },
      Post: {
        plans: {
          // Let the outer fragment finish while the inner still needs count.
          count: { resolve: (post) => nextTurn(post.count) },
        },
      },
    },
  });
  await compare(
    schema,
    /* GraphQL */ `
      {
        posts {
          __typename
          ... @defer(label: "inner") {
            id
            count
          }
        }
        ... @defer(label: "outer") {
          posts {
            id
          }
        }
      }
    `,
    root,
  );
});

for (const asyncSource of [false, true]) {
  for (const failRead of [false, true]) {
    const failure = failRead ? "a failed read" : "a rejected item";
    it(`matches GraphQL.js v17 for ${failure} from ${asyncSource ? "an async" : "a sync"} iterator`, async () => {
      function* items() {
        yield Promise.resolve(42);
        if (failRead) throw new Error("source failed");
        yield Promise.reject(new Error("item failed"));
        yield 43;
      }
      function numbers() {
        const iterator = items();
        return asyncSource
          ? {
              [Symbol.asyncIterator]: () => ({
                next: async () => iterator.next(),
              }),
            }
          : iterator;
      }
      const schema = makeGrafastSchema({
        typeDefs,
        enableDeferStream: true,
        objects: {
          Query: {
            plans: {
              numbers: { resolve: numbers },
              required: { resolve: numbers },
              sibling: () => constant(7),
            },
          },
        },
      });
      for (const field of failRead ? ["numbers"] : ["numbers", "required"]) {
        for (const directive of [
          "",
          "@stream(initialCount: 1)",
          failRead ? "@stream" : "@stream(initialCount: 2)",
        ]) {
          await compare(schema, `{ ${field} ${directive} sibling }`, {
            numbers,
            required: numbers,
            sibling: 7,
          });
        }
      }
    });
  }
}

async function compare(
  schema: ReturnType<typeof makeSchema>,
  source: string,
  rootValue: object,
  variableValues?: Record<string, boolean>,
) {
  const document = parse(source);
  assert.deepEqual(validate(reference, document), []);
  const result = await experimentalExecuteIncrementally({
    schema: reference,
    document,
    rootValue,
    variableValues,
  });
  const expected: Packet[] = [];
  if ("initialResult" in result) {
    expected.push(result.initialResult);
    for await (const packet of result.subsequentResults) {
      expected.push(packet);
    }
  } else {
    expected.push({ ...result, hasNext: false });
  }
  const response = await grafast({
    schema,
    source,
    variableValues,
    onError: "PROPAGATE",
  });
  const actual: Packet[] = [];
  if (Symbol.asyncIterator in response) {
    for await (const packet of response) {
      actual.push(packet);
    }
  } else {
    actual.push({ ...response, hasNext: false });
  }
  assert.deepEqual(summarize(actual), summarize(expected), source);
}

it("announces each nested defer when its streamed item becomes available", async () => {
  const response = await grafast({
    schema: makeSchema(true),
    source: /* GraphQL */ `
      {
        posts @stream(initialCount: 1) {
          id
          ... @defer(label: "count") {
            count
          }
        }
      }
    `,
  });
  assert.ok(Symbol.asyncIterator in response);
  const composed = new IncrementalResult();
  let previous = 0;
  for await (const packet of response) {
    composed.apply(packet);
    const length = composed.data.posts.length;
    const announced =
      ("pending" in packet ? packet.pending : undefined)
        ?.filter((notice) => notice.label === "count")
        .map((notice) => notice.path) ?? [];
    assert.deepEqual(
      announced,
      Array.from({ length: length - previous }, (_, i) => [
        "posts",
        i + previous,
      ]),
    );
    previous = length;
  }
  composed.assertComplete();
  assert.equal(previous, posts.length);
});
