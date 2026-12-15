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
  const groups = new Map<string, { path: string; fields: Set<string> }>();
  const composed = new IncrementalResult((path, value, id) =>
    collectPaths(value, path, groups.get(id)!.fields),
  );
  for (const packet of packets) {
    for (const notice of packet.pending ?? []) {
      groups.set(notice.id, {
        path: JSON.stringify([notice.path, notice.label]),
        fields: new Set(),
      });
    }
    composed.apply(packet);
  }
  composed.assertComplete();
  return {
    initial: structuredClone(packets[0].data),
    groups: Array.from(groups.values(), ({ path, fields }) =>
      JSON.stringify([path, [...fields].sort()]),
    ).sort(),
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
        feed @stream(initialCount: 1) {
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
  for (const gmc of [false, true]) {
    it(`matches GraphQL.js v17 for ${name} with ${gmc ? "a collection" : "arrays"}`, async () => {
      const schema = makeSchema(gmc);
      const document = parse(source);
      assert.deepEqual(validate(reference, document), []);
      for (const enabled of source.includes("$enabled")
        ? [true, false, true]
        : [true]) {
        const variableValues = { enabled };
        const result = await experimentalExecuteIncrementally({
          schema: reference,
          document,
          rootValue: root,
          variableValues,
        });
        const expected: Packet[] = [];
        if ("initialResult" in result) {
          expected.push(result.initialResult);
          for await (const packet of result.subsequentResults)
            expected.push(packet);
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
          for await (const packet of response) actual.push(packet);
        } else {
          actual.push({ ...response, hasNext: false });
        }
        assert.deepEqual(summarize(actual), summarize(expected));
      }
    });
  }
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
