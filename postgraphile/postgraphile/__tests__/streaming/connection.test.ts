import { execFileSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";

import type { PgSelectQueryBuilder } from "@dataplan/pg";
import { PgSelectStep, sql } from "@dataplan/pg";
import { makePgService } from "@dataplan/pg/adaptors/pg";
import { IncrementalResult } from "@localrepo/test-helpers";
import type { ConnectionStep, FieldArgs } from "grafast";
import {
  connection,
  constant,
  execute,
  hookArgs,
  isAsyncIterable,
  lambda,
} from "grafast";
import type { DocumentNode } from "grafast/graphql";
import { parse, validate, visit } from "grafast/graphql";
import { StreamDeferPlugin } from "graphile-build";
import { extendSchema, gql } from "postgraphile/utils";

import { makeSchema } from "../../dist/index.js";
import AmberPreset from "../../dist/presets/amber.js";
import { makeV4Preset } from "../../dist/presets/v4.js";
import { useTestDatabase } from "../database.ts";

type Variables = Record<string, boolean | number>;
const getTestDb = useTestDatabase();
let checkouts = 0;
let api: Awaited<ReturnType<typeof makeSchema>>;
let document: DocumentNode;
let ordinary: DocumentNode;
let supportsNullsNotDistinct: boolean;

const callerMetadata = extendSchema((build) => {
  const { post: posts } = build.input.pgRegistry.pgResources;
  const duplicate = (joined: boolean) => () => {
    const $posts = joined
      ? posts.find()
      : new PgSelectStep({
          resource: posts,
          identifiers: [],
          from: sql`(select source.* from "a"."post" source cross join generate_series(1, 2))`,
        });
    if (joined) {
      $posts.join({
        type: "cross",
        from: sql`generate_series(1, 2)`,
        alias: sql.identifier("copies"),
      });
    }
    return connection($posts);
  };
  return {
    typeDefs: gql`
      extend type Query {
        metadataPosts(override: Boolean!): PostsConnection!
        parityPosts: PostsConnection!
        multipliedPosts: PostsConnection!
        repeatedPosts: PostsConnection!
      }
      extend type PostsConnection {
        callerMetadata: String!
      }
    `,
    plans: {
      Query: {
        multipliedPosts: duplicate(true),
        repeatedPosts: duplicate(false),
        parityPosts() {
          const $posts = posts.find();
          $posts.orderBy({
            attribute: "id",
            direction: "ASC",
            callback: (column, codec) => [sql`(${column} % 2)`, codec, false],
          });
          return connection($posts);
        },
        metadataPosts(
          _$root: unknown,
          { $override }: FieldArgs<{ override: boolean }>,
        ) {
          const $posts = posts.find();
          $posts.setFirst(constant(3));
          $posts.setMeta("cursorDetails", "planned");
          $posts.apply(
            lambda($override, (override) => (query: PgSelectQueryBuilder) => {
              if (override) query.setMeta("cursorDetails", "execution");
            }),
          );
          return connection($posts);
        },
      },
      PostsConnection: {
        callerMetadata($connection: ConnectionStep<unknown>) {
          const $posts = $connection.getSubplan();
          if (!($posts instanceof PgSelectStep))
            throw new Error("Expected a PostgreSQL select");
          return $posts.getMeta("cursorDetails");
        },
      },
    },
  };
});

beforeAll(async () => {
  const db = getTestDb();
  db.pgPool.options.max = 1;
  db.pgPool.on("acquire", () => {
    checkouts++;
  });
  await db.pgPool.query(
    await readFile(join(__dirname, "../kitchen-sink-data.sql"), "utf8"),
  );
  await db.pgPool.query(`
    insert into c.person(id, person_full_name, email)
      select i, 'Author ' || i, i || '@example.test' from generate_series(100, 125) i;
    insert into a.post(id, author_id, headline, body)
      select 10000 + i * 10 + j, i, 'Headline ' || i, 'Body ' || j
      from generate_series(100, 125) i, generate_series(1, i % 6) j;
    insert into a.post(id, author_id, headline, body)
      select 30000 + 2000 * i + j, i, 'Long page ' || j, null
      from generate_series(1, 2) i, generate_series(1, 1205) j;
  `);
  await db.pgPool.query(`
    create table a.paged_key (id int primary key, rank int unique);
    create table a.composite_key (id int not null, rank int not null, part int not null, unique(rank, part));
    insert into a.composite_key values (2, 3, 2), (1, 3, 1), (3, 4, 1);
    create table a.alternate_key (id int unique not null, rank int unique);
    create domain a.page_number as int not null;
    create table a.unsafe_key (id int not null, rank a.page_number unique);
    create unique index unsafe_partial on a.unsafe_key (id) where rank is not null;
    insert into a.paged_key values (1, 1), (2, null), (3, null), (4, null);
    insert into a.alternate_key select * from a.paged_key;
    insert into a.unsafe_key values (1, 1), (2, (select null::a.page_number where false)), (3, (select null::a.page_number where false));
  `);
  const {
    rows: [version],
  } = await db.pgPool.query("show server_version_num");
  supportsNullsNotDistinct = +version.server_version_num >= 150000;
  if (supportsNullsNotDistinct) {
    await db.pgPool.query(`
      create table a.null_key (id int, rank int unique nulls not distinct);
      insert into a.null_key values (1, 1), (2, null);
    `);
  }
  api = await makeSchema({
    extends: [AmberPreset, makeV4Preset({ simpleCollections: "both" })],
    plugins: [StreamDeferPlugin, callerMetadata],
    pgServices: [makePgService({ pool: db.pgPool, schemas: ["a", "b", "c"] })],
    schema: { muteWarnings: true },
    gather: { muteWarnings: true },
  });
  document = parse(
    await readFile(join(__dirname, "connection.graphql"), "utf8"),
  );
  ordinary = visit(document, {
    Directive(node) {
      if (["defer", "stream"].includes(node.name.value)) return null;
    },
    VariableDefinition(node) {
      if (/^(defer|stream|initialCount)/.test(node.variable.name.value)) {
        return null;
      }
    },
  });

  for (const doc of [document, ordinary]) {
    expect(validate(api.schema, doc)).toEqual([]);
  }
}, 30000);

async function start(doc: DocumentNode, variableValues: Variables) {
  checkouts = 0;
  const args = await hookArgs({
    schema: api.schema,
    resolvedPreset: api.resolvedPreset,
    requestContext: {},
    document: doc,
    variableValues,
  });
  return execute(args);
}

async function run(
  doc: DocumentNode,
  variableValues: Variables,
  onInitial?: (data: any) => void | Promise<void>,
) {
  const result = await start(doc, variableValues);
  if (isAsyncIterable(result)) {
    const composed = new IncrementalResult();
    let initial = true;
    for await (const payload of result) {
      composed.apply(payload);
      if (composed.errors.length > 0) throw composed.errors[0];
      if (initial) {
        initial = false;
        await onInitial?.(composed.data);
      }
    }
    if (initial) throw new Error("No payloads!");
    composed.assertComplete();
    return composed.data;
  }
  if (onInitial !== undefined)
    throw new Error("Expected an incremental response");
  if (result.errors) throw result.errors[0];
  return result.data;
}

const exportVariables = {
  first: 100000,
  stream1: true,
  skip3: true,
  skip4: true,
};

it("releases the sole client between continuation page reads", async () => {
  const first = 1001;
  const result = await start(document, { ...exportVariables, first });
  if (!isAsyncIterable(result)) throw new Error("Expected streamed rows");
  const composed = new IncrementalResult();
  let beforeProbe: number | undefined;
  for await (const payload of result) {
    composed.apply(payload);
    if (composed.errors.length > 0) throw composed.errors[0];
    if (
      beforeProbe === undefined &&
      composed.data.myOrganizations[0].members.nodes.length > 0
    ) {
      beforeProbe = checkouts;
      expect((await getTestDb().pgPool.query("select 1 as n")).rows).toEqual([
        { n: 1 },
      ]);
    }
  }
  composed.assertComplete();
  expect(composed.data.myOrganizations[0].members.nodes).toHaveLength(first);
  // One checkout for the probe and at least one for the remaining rows.
  expect(checkouts).toBeGreaterThan(beforeProbe! + 1);
});

it("cancels a paused export and releases the sole client", async () => {
  const result = await start(document, {
    ...exportVariables,
    initialCount1: 1,
  });
  if (!isAsyncIterable(result)) throw new Error("Expected streamed rows");
  const iterator = result[Symbol.asyncIterator]();
  try {
    expect((await iterator.next()).value).toMatchObject({ hasNext: true });
    await getTestDb().pgPool.query("select 1");
  } finally {
    await iterator.return?.();
  }
  await getTestDb().pgPool.query("select 1");
});

it("keeps caller metadata named cursorDetails separate from cursor construction across executions", async () => {
  const fields =
    "edges @stream(initialCount: 1) { cursor } pageInfo { startCursor endCursor }";
  const reference = await run(
    parse(`{ allPosts(first: 3) { ${fields} } }`),
    {},
  );
  const doc = parse(`query ($override: Boolean!) {
    allPosts: metadataPosts(override: $override) { callerMetadata ${fields} }
  }`);
  expect(validate(api.schema, doc)).toEqual([]);
  for (const override of [true, false]) {
    const data = await run(doc, { override });
    expect(data.allPosts).toEqual({
      ...reference.allPosts,
      callerMetadata: override ? "execution" : "planned",
    });
  }
});

it("preserves rows for a non-unique order without a tie-breaker", async () => {
  const query = `{ allEdgeCases(first: 4, orderBy: NOT_NULL_HAS_DEFAULT_ASC) {
    nodes @stream(initialCount: 1) { notNullHasDefault }
  } }`;
  const expected = await run(
    parse(query.replace("@stream(initialCount: 1)", "")),
    {},
  );
  const data = await run(parse(query), {}, (initial) => {
    expect(initial.allEdgeCases.nodes).toHaveLength(1);
  });
  expect(data).toEqual(expected);
  expect(data.allEdgeCases.nodes).toHaveLength(4);
});

it("accepts streamed cursors for a nullable unique in an ordinary request", async () => {
  const page = (args: string, stream: string) =>
    parse(`{ allUpdatableViews${args} {
      edges ${stream} { cursor node { x } }
    } }`);
  const ordinary = await run(page("", ""), {});
  const streamed = await run(page("", "@stream(initialCount: 1)"), {});
  expect(streamed).toEqual(ordinary);
  const { edges } = streamed.allUpdatableViews;
  const tail = await run(page(`(after: "${edges[0].cursor}")`, ""), {});
  expect(tail.allUpdatableViews.edges).toEqual(edges.slice(1));
});

it("updates page flags when the limit changes on a cached operation", async () => {
  const doc = parse(
    "query($first: Int!) { allPeople(first: $first) { pageInfo { hasNextPage } } }",
  );
  expect((await run(doc, { first: 3 })).allPeople.pageInfo.hasNextPage).toBe(
    true,
  );
  expect((await run(doc, { first: 300 })).allPeople.pageInfo.hasNextPage).toBe(
    false,
  );
});

it.each(["ABOUT_ASC", "ABOUT_DESC"])(
  "resumes a nullable %s ordering key across a page boundary",
  async (order) => {
    const field = `allPeople(orderBy: [${order}, PRIMARY_KEY_DESC])`;
    const expected = await run(
      parse(`{ ${field} { nodes { id about } } }`),
      {},
    );
    const result = await run(
      parse(`{ ${field} { nodes @stream(initialCount: 1) { id about } } }`),
      {},
      ({ allPeople }) => expect(allPeople.nodes).toHaveLength(1),
    );
    expect(result).toEqual(expected);
    const people = result.allPeople.nodes as { about: string | null }[];
    expect(people.some((person) => person.about === null)).toBe(true);
    expect(people.some((person) => person.about !== null)).toBe(true);
    expect(checkouts).toBeGreaterThan(1);
  },
);

it.each([
  ["allCompositeKeys", [1, 2, 3], true],
  ["allPagedKeys", [1, 2, 3, 4], true],
  ["allAlternateKeys", [1, 2, 3, 4], true],
  ["allUnsafeKeys", [1, 2, 3], false],
  ["allNullKeys", [1, 2], true],
] as const)(
  "paginates %s across nullable or repeated keys in either delivery mode",
  async (field, ids, incremental) => {
    if (field === "allNullKeys" && !supportsNullsNotDistinct) return;
    const order = incremental ? "RANK_ASC" : "[RANK_ASC, ID_ASC]";
    const query = (stream: boolean, cursor?: string) =>
      parse(`{
    ${field}(orderBy: ${order}${cursor ? `, after: "${cursor}"` : ""}) {
      edges ${stream ? "@stream(initialCount: 1)" : ""} { cursor node { id } }
    }
  }`);
    for (const streamed of [true, false]) {
      const result = await run(query(streamed), {});
      const edges = result[field].edges;
      expect(edges.map((edge: any) => edge.node.id)).toEqual(ids);
      if (streamed) {
        // Only a total order can safely resume after the first read.
        expect(checkouts > 1).toBe(incremental);
      }
      const tail = await run(query(!streamed, edges[1].cursor), {});
      expect(tail[field].edges).toEqual(edges.slice(2));
    }
  },
);

it("appends the underlying primary key after a non-unique order expression", async () => {
  const query = `{ parityPosts(first: 5) {
    nodes @stream(initialCount: 1) { id }
  } }`;
  const expected = await run(
    parse(query.replace("@stream(initialCount: 1)", "")),
    {},
  );
  const data = await run(parse(query), {});
  expect(data).toEqual(expected);
  expect(checkouts).toBeGreaterThan(1);
});

it.each([true, false])(
  "preserves repeated source rows across a streamed cursor boundary (join: %s)",
  async (joined) => {
    const page = (after?: string) =>
      parse(`{ duplicatedPosts: ${joined ? "multipliedPosts" : "repeatedPosts"}(first: ${after ? 2 : 3}${after ? `, after: "${after}"` : ""}) {
    edges ${after ? "" : "@stream(initialCount: 1)"} { cursor node { id } }
  } }`);
    const initial = await run(page(), {});
    const edges = initial.duplicatedPosts.edges;
    expect(edges.map((edge: any) => edge.node.id)).toEqual([1, 1, 2]);
    const tail = await run(page(edges[2].cursor), {});
    expect(tail.duplicatedPosts.edges.map((edge: any) => edge.node.id)).toEqual(
      [2, 3],
    );
  },
);

it("shares a traversal across an initial and a deferred stream", async () => {
  const pool = getTestDb().pgPool;
  const doc = parse(`{ allPeople(first: 3) {
    nodes @stream(initialCount: 1) { id }
    ... @defer {
      later: nodes @stream(initialCount: 2) { id }
      pageInfo { startCursor endCursor hasNextPage }
    }
  } }`);
  const expected = await run(
    parse(`{ allPeople(first: 3) {
    nodes { id }
    later: nodes { id }
    pageInfo { startCursor endCursor hasNextPage }
  } }`),
    {},
  );
  try {
    const result = await run(doc, {}, async ({ allPeople }) => {
      expect(allPeople.nodes).toEqual([{ id: 1 }]);
      expect(allPeople.later).toBeUndefined();
      // A second traversal or an offset-based continuation would shift the page.
      await pool.query(`insert into c.person(id, person_full_name, email)
        values (-1, 'Earlier person', 'earlier@example.test')`);
    });
    expect(result).toEqual(expected);
  } finally {
    await pool.query("delete from c.person where id = -1");
  }
});

it.each([
  [
    "nodes and edges",
    { first: 100000, skip4: true, stream1: true, stream2: true },
  ],
  ["deferred nodes", { ...exportVariables, defer2: true }],
  [
    "two prefixes and deferred page",
    {
      first: 101,
      stream1: true,
      stream2: true,
      initialCount1: 1,
      initialCount2: 2,
      defer4: true,
    },
  ],
  [
    "upfront lookahead",
    { first: 101, stream1: true, skip3: true, skip5: true, skip6: true },
  ],
] as Array<[string, Variables]>)(
  "streams %s across 25 parents",
  async (_name, vars) => {
    const expected = await run(ordinary, vars);
    const data = await run(document, vars);
    expect(data.myOrganizations).toHaveLength(25);
    expect(data).toEqual(expected);
  },
);

it("batches sibling pages and shares them with upfront edges", async () => {
  const vars = { stream1: true, skip4: true, first: 2 };
  const expected = await run(ordinary, vars);
  const data = await run(document, vars, (initial) => {
    for (const [i, { members }] of initial.myOrganizations.entries()) {
      expect(members.edges).toEqual(expected.myOrganizations[i].members.edges);
    }
  });
  expect(data).toEqual(expected);
  // Allow separate reads for parents, total count and posts, never one per parent.
  expect(checkouts).toBeLessThanOrEqual(3);
});

it.each([0, 1, 3, 100000])(
  "returns page metadata without rows (first: %i)",
  async (first) => {
    const expected = (await run(ordinary, { first })).myOrganizations;
    const data = await run(document, { first, skip2: true, skip3: true });
    for (const [i, { members }] of data.myOrganizations.entries()) {
      expect(members.pageInfo).toEqual(expected[i].members.pageInfo);
    }
  },
);

it("preserves page info when an offset precedes an empty page", async () => {
  const query = `{ allPosts(first: 0, offset: 3) {
    nodes @stream { id }
    pageInfo { hasPreviousPage }
  } }`;
  const { allPosts } = await run(parse(query), {});
  expect(allPosts).toEqual({ nodes: [], pageInfo: { hasPreviousPage: false } });
});

it.each([
  [2, 1],
  [460, 405],
])(
  "applies each parent's offset once with first: %i and initialCount: %i",
  async (first, initialCount) => {
    const query = `{ allPeopleList(first: 25) {
      postsByAuthorId(first: ${first}, offset: 3, orderBy: ID_ASC) {
        nodes @stream(initialCount: ${initialCount}) { id }
        pageInfo { hasNextPage }
      }
    } }`;
    const expected = await run(
      parse(query.replace(/@stream\([^)]*\)/, "")),
      {},
    );
    const result = await run(parse(query), {}, (initial) => {
      expect(initial.allPeopleList[0].postsByAuthorId.nodes).toHaveLength(
        initialCount,
      );
    });
    expect(result).toEqual(expected);
  },
);

function seedFromHead(): number {
  const sha = execFileSync("git", ["rev-parse", "HEAD"], {
    cwd: __dirname,
    encoding: "utf8",
  });
  return parseInt(sha.slice(0, 8), 16);
}

function variablesFor(mask: number): Variables {
  const variables: Variables = {
    first: 2,
    initialCount1: mask % 3,
    initialCount2: (mask >>> 2) % 4,
  };
  for (let i = 1; i <= 7; i++) {
    variables[`skip${i}`] = Boolean(mask & (1 << (i - 1)));
    variables[`defer${i}`] = Boolean(mask & (1 << (i + 6)));
  }
  variables.stream1 = Boolean(mask & 16384);
  variables.stream2 = Boolean(mask & 32768);
  return variables;
}

it(
  "assembles conditional payloads in delivery order",
  async () => {
    const exhaustive = process.env.POSTGRAPHILE_STREAM_SWEEP === "all";
    const seed =
      process.env.TEST_SEED === undefined
        ? seedFromHead()
        : Number(process.env.TEST_SEED);
    if (!Number.isSafeInteger(seed) || seed < 0 || seed > 0xffffffff) {
      throw new Error("Expected TEST_SEED to be an unsigned 32-bit integer");
    }
    const baselines = new Map<number, unknown>();
    for (let i = 0; i < (exhaustive ? 65536 : 128); i++) {
      // Affine permutation modulo 2^16: the odd stride visits every mask once.
      // The seed varies the defer and stream flags paired with the first 128 skip masks.
      const mask = (i * 40503 + seed) & 65535;
      const skipMask = mask & 127;
      const variables = variablesFor(mask);
      if (!baselines.has(skipMask)) {
        baselines.set(skipMask, await run(ordinary, variables));
      }
      let deadline: NodeJS.Timeout | undefined;
      try {
        const result = await Promise.race([
          run(document, variables),
          new Promise<never>((_, reject) => {
            deadline = setTimeout(
              () => reject(new Error("Timed out waiting for payloads")),
              6000,
            );
          }),
        ]);
        const expected = baselines.get(skipMask);
        if (!isDeepStrictEqual(result, expected)) {
          expect(result).toEqual(expected);
        }
      } catch (e) {
        throw new Error(
          `Failed with TEST_SEED=${seed} at mask ${mask}, variables ${JSON.stringify(variables)}`,
          { cause: e },
        );
      } finally {
        clearTimeout(deadline);
      }
    }
  },
  process.env.POSTGRAPHILE_STREAM_SWEEP === "all" ? 1800000 : 30000,
);

(process.env.CI === "true" || process.env.POSTGRAPHILE_STREAM_LARGE === "1"
  ? it
  : it.skip)(
  "streams 100,001 rows with the default configuration (POSTGRAPHILE_STREAM_LARGE=1 yarn workspace postgraphile test:jest --runInBand streaming/connection -t 100,001)",
  async () => {
    await getTestDb().pgPool.query(`
      insert into a.post(id, author_id, headline)
        select author_id * 1000000 + post_number, author_id,
               'Author ' || author_id || ' post ' || post_number
        from generate_series(1, 2) author_id
        cross join lateral generate_series(1, 100010 / author_id) post_number
    `);
    const vars = {
      parents: 2,
      first: 100001,
      stream1: true,
      skip3: true,
      skip4: true,
    };
    const expected = await run(ordinary, vars);
    const data = await run(document, vars, (initial) => {
      expect(initial.myOrganizations).toHaveLength(vars.parents);
      for (const { members } of initial.myOrganizations) {
        expect(members.nodes.length).toBeLessThan(
          Math.min(vars.first, members.totalCount),
        );
      }
    });
    const [john, sara] = data.myOrganizations;
    expect(john.members.nodes).toHaveLength(vars.first);
    expect(john.members.nodes.at(-1).headline).toMatch(/^Author 1 post /);
    expect(sara.members.nodes).toHaveLength(sara.members.totalCount);
    expect(sara.members.nodes.at(-1).headline).toBe("Author 2 post 50005");
    expect(isDeepStrictEqual(data, structuredClone(expected))).toBe(true);
  },
  60000,
);
