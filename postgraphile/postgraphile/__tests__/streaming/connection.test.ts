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
import type { PoolClient } from "pg";
import { extendSchema, gql } from "postgraphile/utils";

import { makeSchema } from "../../dist/index.js";
import AmberPreset from "../../dist/presets/amber.js";
import { makeV4Preset } from "../../dist/presets/v4.js";
import { useTestDatabase } from "../database.ts";

type Variables = Record<string, boolean | number>;
const observe = (client: PoolClient) => jest.spyOn(client, "query");
const getTestDb = useTestDatabase();
const querySpies: ReturnType<typeof observe>[] = [];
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
  db.pgPool.on("connect", (client) => {
    querySpies.push(observe(client));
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
  for (const spy of querySpies) spy.mockClear();
  const args = await hookArgs({
    schema: api.schema,
    resolvedPreset: api.resolvedPreset,
    requestContext: {},
    document: doc,
    variableValues,
  });
  return execute(args);
}

function executedSql() {
  return querySpies
    .flatMap((spy) =>
      spy.mock.calls.map(
        ([query]: [string | { text: string }, ...unknown[]], index) => ({
          order: spy.mock.invocationCallOrder[index],
          text: typeof query === "string" ? query : query.text,
        }),
      ),
    )
    .sort((a, z) => a.order - z.order)
    .map(({ text }) => text);
}

async function run(
  doc: DocumentNode,
  variableValues: Variables,
  onInitial?: (data: any) => void,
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
        onInitial?.(composed.data);
      }
    }
    if (initial) throw new Error("No payloads!");
    composed.assertComplete();
    return { data: composed.data, sql: executedSql() };
  }
  if (onInitial !== undefined)
    throw new Error("Expected an incremental response");
  if (result.errors) throw result.errors[0];
  return { data: result.data, sql: executedSql() };
}

const exportVariables = {
  first: 100000,
  stream1: true,
  skip3: true,
  skip4: true,
};

it.each([1, 2])(
  "allows direct pool reads with a paused export and max %i",
  async (max) => {
    const pool = getTestDb().pgPool;
    pool.options.max = max;
    const streams = [];
    try {
      for (let i = 0; i < max; i++) {
        const result = await start(document, {
          ...exportVariables,
          parents: 1,
          first: 201,
          initialCount1: 1,
        });
        if (!isAsyncIterable(result)) throw new Error("Expected streamed rows");
        const iterator = result[Symbol.asyncIterator]();
        streams.push(iterator);
        expect((await iterator.next()).value).toMatchObject({ hasNext: true });
      }
      // Equivalent to an opaque child resolver waiting for pool.query()
      // before the executor can ask the parent for its next row.
      expect((await pool.query("select 1 as n")).rows).toEqual([{ n: 1 }]);
    } finally {
      await Promise.all(streams.map((iterator) => iterator.return?.()));
      pool.options.max = 1;
    }
  },
);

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
    const { data } = await run(doc, { override });
    expect(data.allPosts).toEqual({
      ...reference.data.allPosts,
      callerMetadata: override ? "execution" : "planned",
    });
  }
});

it("materializes a non-unique order inside the PostgreSQL collection", async () => {
  const selection = `allEdgeCases(first: 4, orderBy: NOT_NULL_HAS_DEFAULT_ASC) {
    nodes @stream(initialCount: 1) { notNullHasDefault }
  }`;
  const document = parse(`{ ${selection} }`);
  expect(validate(api.schema, document)).toEqual([]);
  const expected = await run(
    parse(`{ ${selection.replace("@stream(initialCount: 1)", "")} }`),
    {},
  );
  const { data, sql } = await run(document, {}, (initial) => {
    expect(initial.allEdgeCases.nodes).toHaveLength(1);
  });
  expect(data).toEqual(expected.data);
  expect(data.allEdgeCases.nodes).toHaveLength(4);
  const reads = sql.filter((query) => query.includes('"c"."edge_case"'));
  expect(reads).toHaveLength(1);
});

it("accepts streamed cursors for a nullable unique in an ordinary request", async () => {
  const page = (args: string, stream: string) =>
    parse(`{ allUpdatableViews${args} {
      edges ${stream} { cursor node { x } }
    } }`);
  const ordinary = await run(page("", ""), {});
  const streamed = await run(page("", "@stream(initialCount: 1)"), {});
  expect(streamed.data).toEqual(ordinary.data);
  expect(
    streamed.sql.filter((query) => query.includes('from "b"."updatable_view"')),
  ).toHaveLength(1);
  const { edges } = streamed.data.allUpdatableViews;
  const tail = await run(page(`(after: "${edges[0].cursor}")`, ""), {});
  expect(tail.data.allUpdatableViews.edges).toEqual(edges.slice(1));
});

it("uses the streamed edge page reads for deferred nodes", async () => {
  const { data, sql } = await run(
    parse(`{ allPeople(first: 5) {
      edges @stream(initialCount: 2) { node { id } }
      ... @defer { nodes { id } }
    } }`),
    {},
    ({ allPeople }) => {
      expect(allPeople.edges).toHaveLength(2);
      expect(allPeople.nodes).toBeUndefined();
    },
  );
  expect(data.allPeople.nodes).toHaveLength(5);
  expect(data.allPeople.nodes).toEqual(
    data.allPeople.edges.map((edge: { node: { id: number } }) => edge.node),
  );
  const reads = sql.filter((query) => query.includes('"c"."person"'));
  expect(reads).toHaveLength(2);
});

it("keeps variable bounds parameterized for an ordinary page-info probe", async () => {
  const doc = parse(
    "query($first: Int!) { allPeople(first: $first) { pageInfo { hasNextPage } } }",
  );
  const literal = await run(
    parse("{ allPeople(first: 3) { pageInfo { hasNextPage } } }"),
    {},
  );
  const small = await run(doc, { first: 3 });
  const large = await run(doc, { first: 300 });
  expect(small.data).toEqual(literal.data);
  expect(small.data.allPeople.pageInfo.hasNextPage).toBe(true);
  expect(large.data.allPeople.pageInfo.hasNextPage).toBe(false);
  const reads = (result: typeof small) =>
    result.sql.filter((q) => q.includes('from "c"."person"'));
  expect(reads(literal)).toEqual([
    expect.stringContaining("limit 1\noffset 3"),
  ]);
  expect(reads(small)).toEqual([
    expect.stringMatching(/limit \$\d+\noffset \$\d+/),
  ]);
  expect(reads(large)).toEqual(reads(small));
});

it("resumes a declared composite order when the leading column repeats", async () => {
  const selection = `allCompoundKeys(orderBy: [PERSON_ID_1_ASC, PERSON_ID_2_ASC]) {
    nodes @stream(initialCount: 2) { personId1 personId2 }
  }`;
  const expected = await run(
    parse(`{ ${selection.replace("@stream(initialCount: 2)", "")} }`),
    {},
  );
  const result = await run(parse(`{ ${selection} }`), {});
  expect(result.data).toEqual(expected.data);
  expect(result.data.allCompoundKeys.nodes).toHaveLength(6);
  expect(
    result.sql.filter((q) => q.includes('from "c"."compound_key"')).length,
  ).toBeGreaterThan(1);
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
    expect(result.data).toEqual(expected.data);
    const people = result.data.allPeople.nodes as { about: string | null }[];
    expect(people.some((person) => person.about === null)).toBe(true);
    expect(people.some((person) => person.about !== null)).toBe(true);
    expect(
      result.sql.filter((query) => query.includes('from "c"."person"')),
    ).toHaveLength(2);
  },
);

it.each([
  ["allCompositeKeys", "composite_key", [1, 2, 3], true],
  ["allPagedKeys", "paged_key", [1, 2, 3, 4], true],
  ["allAlternateKeys", "alternate_key", [1, 2, 3, 4], true],
  ["allUnsafeKeys", "unsafe_key", [1, 2, 3], false],
  ["allNullKeys", "null_key", [1, 2], true],
] as const)(
  "paginates %s across nullable keys in either delivery mode",
  async (field, table, ids, incremental) => {
    if (table === "null_key" && !supportsNullsNotDistinct) return;
    const query = (stream: boolean, cursor?: string) =>
      parse(`{
    ${field}(orderBy: RANK_ASC${cursor ? `, after: "${cursor}"` : ""}) {
      edges ${stream ? "@stream(initialCount: 2)" : ""} { cursor node { id } }
    }
  }`);
    for (const streamed of [true, false]) {
      const result = await run(query(streamed), {});
      const edges = result.data[field].edges;
      expect(edges.map((edge: any) => edge.node.id)).toEqual(ids);
      expect(edges.every((edge: any) => typeof edge.cursor === "string")).toBe(
        true,
      );
      if (streamed) {
        const reads = result.sql.filter((q) =>
          q.includes(`from "a"."${table}"`),
        );
        expect(reads.length > 1).toBe(incremental);
      }
      const tail = await run(query(!streamed, edges[1].cursor), {});
      expect(tail.data[field].edges).toEqual(edges.slice(2));
    }
  },
);

it("appends the underlying primary key after a non-unique order expression", async () => {
  const { data, sql } = await run(
    parse(`{ parityPosts(first: 5) {
    nodes @stream(initialCount: 1) { id }
  } }`),
    {},
  );
  const ids = data.parityPosts.nodes.map((node: any) => node.id);
  expect(ids).toHaveLength(5);
  expect(new Set(ids).size).toBe(5);
  expect(ids).toEqual([...ids].sort((a, z) => (a % 2) - (z % 2) || a - z));
  expect(sql.filter((q) => q.includes('from "a"."post"'))).toHaveLength(2);
});

it.each([true, false])(
  "preserves repeated source rows across a streamed cursor boundary (join: %s)",
  async (joined) => {
    const page = (after?: string) =>
      parse(`{ duplicatedPosts: ${joined ? "multipliedPosts" : "repeatedPosts"}(first: ${after ? 2 : 3}${after ? `, after: "${after}"` : ""}) {
    edges ${after ? "" : "@stream(initialCount: 1)"} { cursor node { id } }
  } }`);
    const initial = await run(page(), {});
    const edges = initial.data.duplicatedPosts.edges;
    expect(edges.map((edge: any) => edge.node.id)).toEqual([1, 1, 2]);
    expect(
      initial.sql.filter((query) => query.includes('"a"."post"')),
    ).toHaveLength(1);
    const tail = await run(page(edges[2].cursor), {});
    expect(
      tail.data.duplicatedPosts.edges.map((edge: any) => edge.node.id),
    ).toEqual([2, 3]);
  },
);

it("releases the sole client between continuation page reads", async () => {
  const pool = getTestDb().pgPool;
  expect(pool.options.max).toBe(1);
  const first = 1001;
  const result = await start(document, {
    ...exportVariables,
    parents: 23,
    first,
  });
  if (!isAsyncIterable(result)) throw new Error("Expected streamed rows");
  const composed = new IncrementalResult();
  const probe = "select 1 as n";
  let probed = false;
  for await (const payload of result) {
    composed.apply(payload);
    if (composed.errors.length > 0) throw composed.errors[0];
    if (!probed && composed.data.myOrganizations[0].members.nodes.length > 0) {
      // The first SQL read fetches ceil(10,000 / 23) posts per parent.
      expect(composed.data.myOrganizations[0].members.nodes).toHaveLength(435);
      expect((await pool.query(probe)).rows).toEqual([{ n: 1 }]);
      probed = true;
    }
  }
  composed.assertComplete();
  expect(composed.data.myOrganizations[0].members.nodes).toHaveLength(first);
  const sql = executedSql();
  const index = sql.indexOf(probe);
  expect(index).toBeGreaterThan(-1);
  const isPage = (q: string) => q.includes('"headline"');
  expect(sql.slice(0, index).filter(isPage)).toHaveLength(1);
  expect(sql.slice(index + 1).some(isPage)).toBe(true);
});

it.each([
  ["nodes", exportVariables],
  [
    "nodes and edges with both streams enabled",
    { first: 100000, skip4: true, stream1: true, stream2: true },
  ],
  ["deferred nodes", { ...exportVariables, defer2: true }],
  ["deferred outer fragment", { ...exportVariables, defer1: true }],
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
    const { data, sql } = await run(document, vars);
    expect(data.myOrganizations).toHaveLength(25);
    expect(data).toEqual(expected.data);
    const pageReads = sql.filter((q) => q.includes('from "a"."post"'));
    expect(pageReads.length).toBeGreaterThan(0);
    if (vars.stream1 && vars.stream2) {
      const projections = pageReads.filter(
        (q) => q.includes('"headline"') || q.includes('"body"'),
      );
      expect(projections.length).toBeGreaterThan(0);
      for (const query of projections) {
        expect(query).toContain('"headline"');
        expect(query).toContain('"body"');
      }
    }
  },
);

it.each([
  ["data first", 3],
  ["page first", 3],
  ["data first", 2],
  ["page first", 2],
] as const)(
  "shares the PostgreSQL prefix query with an urgent first-item read (%s, first: %i)",
  async (order, limit) => {
    const original = PgSelectStep.prototype.execute;
    let checked = 0;
    const spy = jest
      .spyOn(PgSelectStep.prototype, "execute")
      .mockImplementation(function (this: PgSelectStep<any>, details) {
        const spec = original.call(this, details);
        if (!("getFirstPage" in spec) || !spec.getData || !spec.onPrepare)
          return spec;
        const prepare = spec.onPrepare.bind(spec);
        const read = spec.getFirstPage.bind(spec);
        const data = spec.getData.bind(spec);
        // Exercise both call orders permitted by an "any" floor on the PG spec.
        jest.spyOn(spec, "onPrepare").mockImplementation((options) => {
          expect(options.maxPrefixLength).toBe(2);
          prepare({
            ...options,
            dataKeys: new Map(options.dataKeys).set("firstItem", "any"),
          });
        });
        jest.spyOn(spec, "getFirstPage").mockImplementation(async (options) => {
          const first = order === "data first" ? data("firstItem") : undefined;
          const page = read({
            ...options,
            requiredPrefixLength:
              order === "data first" ? 1 : options.requiredPrefixLength,
          });
          const [rows, result] = await Promise.all([
            first ?? data("firstItem"),
            page,
          ]);
          expect(rows).toHaveLength(1);
          expect(rows[0]).toBe((result.results[0] as readonly unknown[])[0]);
          checked++;
          return result;
        });
        return spec;
      });
    try {
      const { data, sql } = await run(
        parse(`{ allPeople(first: ${limit}) {
        pageInfo { startCursor ... @defer { hasNextPage } }
        nodes @stream(initialCount: 2) { id }
      } }`),
        {},
      );
      expect(data.allPeople.nodes.map((node: any) => node.id)).toEqual(
        [1, 2, 3].slice(0, limit),
      );
      expect(data.allPeople.pageInfo.hasNextPage).toBe(true);
      expect(data.allPeople.pageInfo.startCursor).toEqual(expect.any(String));
      expect(checked).toBe(1);
      expect(sql.filter((q) => q.includes('from "c"."person"'))).toHaveLength(
        limit === 2 ? 1 : 2,
      );
    } finally {
      spy.mockRestore();
    }
  },
);

it("shares a PostgreSQL traversal across an initial stream and a deferred stream", async () => {
  const original = PgSelectStep.prototype.execute;
  const prefixes: number[] = [];
  const preparations: jest.SpyInstance[] = [];
  const spy = jest
    .spyOn(PgSelectStep.prototype, "execute")
    .mockImplementation(function (this: PgSelectStep<any>, details) {
      const result = original.call(this, details);
      if ("getFirstPage" in result) {
        preparations.push(jest.spyOn(result, "onPrepare"));
        const read = result.getFirstPage.bind(result);
        jest.spyOn(result, "getFirstPage").mockImplementation((options) => {
          prefixes.push(options.requiredPrefixLength);
          return read(options);
        });
      }
      return result;
    });
  const pool = getTestDb().pgPool;
  try {
    const result = await start(
      parse(`query($n: Int! = 2) { allPeople(first: 3) {
      nodes @stream(initialCount: 1) { id }
      ... @defer {
        later: nodes @stream(initialCount: $n) { id }
        pageInfo { startCursor endCursor hasNextPage }
      }
    } }`),
      {},
    );
    if (!isAsyncIterable(result)) throw new Error("Expected streamed people");
    const iterator = result[Symbol.asyncIterator]();
    try {
      const composed = new IncrementalResult();
      const initial = await iterator.next();
      if (initial.done) throw new Error("Expected initial payload");
      composed.apply(initial.value);
      expect(composed.data.allPeople.nodes).toEqual([{ id: 1 }]);
      await pool.query(`insert into c.person(id, person_full_name, email)
        values (-1, 'Earlier person', 'earlier@example.test')`);
      for (;;) {
        const packet = await iterator.next();
        if (packet.done) break;
        composed.apply(packet.value);
      }
      composed.assertComplete();
      expect(composed.errors).toEqual([]);
      const { nodes, later, pageInfo } = composed.data.allPeople;
      expect(nodes).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }]);
      expect(later).toEqual(nodes);
      expect(pageInfo.hasNextPage).toBe(true);
      expect(pageInfo.startCursor).toEqual(expect.any(String));
      expect(pageInfo.endCursor).toEqual(expect.any(String));
      expect(prefixes).toEqual([2]);
      expect(preparations).toHaveLength(1);
      expect(preparations[0]).toHaveBeenCalledTimes(1);
      expect(preparations[0]).toHaveBeenCalledWith({
        mode: "streamWithReplay",
        maxPrefixLength: 2,
        dataKeys: new Map([
          ["firstItem", "afterComplete"],
          ["lastItem", "afterComplete"],
          ["hasNextPage", "afterComplete"],
        ]),
      });
    } finally {
      await iterator.return?.();
      await pool.query("delete from c.person where id = -1");
    }
  } finally {
    spy.mockRestore();
  }
});

it("fetches the shared page once when edges are required upfront", async () => {
  const vars = { stream1: true, skip4: true, first: 100000 };
  const expected = await run(ordinary, vars);
  const { data, sql } = await run(document, vars, (initial) => {
    for (const [i, { members }] of initial.myOrganizations.entries()) {
      expect(members.edges).toEqual(
        expected.data.myOrganizations[i].members.edges,
      );
    }
  });
  expect(data).toEqual(expected.data);
  const rowQueries = sql.filter(
    (q) => q.includes('"headline"') || q.includes('"body"'),
  );
  expect(rowQueries).toHaveLength(1);
  expect(rowQueries[0]).toContain('"headline"');
  expect(rowQueries[0]).toContain('"body"');
});

it("cancels an export and releases the client with unread pages", async () => {
  const result = await start(document, {
    ...exportVariables,
    initialCount1: 1,
  });
  if (!isAsyncIterable(result))
    throw new Error("Expected incremental delivery");
  const iterator = result[Symbol.asyncIterator]();
  try {
    const initial = await iterator.next();
    expect(initial.value).toMatchObject({ hasNext: true });
  } finally {
    await iterator.return?.();
  }
  await getTestDb().pgPool.query("select 1");
  const sql = executedSql();
  const reads = sql.filter((q) => q.includes('"headline"'));
  expect(reads.length).toBeGreaterThan(0);
  expect(reads.length).toBeLessThan(12);
});

it("batches small sibling pages in a single posts query", async () => {
  const vars = { ...exportVariables, first: 2 };
  const expected = await run(ordinary, vars);
  const { data, sql } = await run(document, vars);
  expect(data).toEqual(expected.data);
  expect(sql.filter((q) => q.includes('"headline"'))).toHaveLength(1);
});

it("returns just the required page boundaries and flags", async () => {
  for (const first of [0, 1, 3, 100000]) {
    const expected = (await run(ordinary, { first })).data.myOrganizations;
    for (let mask = 0; mask < 8; mask++) {
      const skip5 = Boolean(mask & 1);
      const skip6 = Boolean(mask & 2);
      const skip7 = Boolean(mask & 4);
      const { data, sql } = await run(document, {
        first,
        skip2: true,
        skip3: true,
        skip5,
        skip6,
        skip7,
      });
      for (const [i, { members }] of data.myOrganizations.entries()) {
        const page = { ...expected[i].members.pageInfo };
        if (skip5) delete page.startCursor;
        if (skip6) delete page.endCursor;
        if (skip7) delete page.hasNextPage;
        expect(members).toEqual({
          totalCount: expected[i].members.totalCount,
          pageInfo: page,
        });
      }
      if (first > 1 && skip6 && (skip5 || skip7)) {
        if (skip5 && skip7) {
          // The only remaining reference to posts is the requested totalCount.
          expect(sql.join("\n").match(/"a"\."post"/g)).toHaveLength(1);
        } else {
          const bound = skip5 ? /limit \$\d+\s+offset \$\d+/ : /limit \$\d+/;
          expect(
            sql.some((q) => q.includes('from "a"."post"') && bound.test(q)),
          ).toBe(true);
        }
      }
    }
  }
});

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
        baselines.set(skipMask, (await run(ordinary, variables)).data);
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
        if (!isDeepStrictEqual(result.data, expected)) {
          expect(result.data).toEqual(expected);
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
    const { data: expected } = await run(ordinary, vars);
    const { data } = await run(document, vars, (initial) => {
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

it("preserves page info when an offset precedes an empty page", async () => {
  const query = `{ allPosts(first: 0, offset: 3) {
    nodes @stream { id }
    pageInfo { hasPreviousPage }
  } }`;
  const ordinary = await run(parse(query.replace("@stream", "")), {});
  const streamed = await run(parse(query), {});
  expect(streamed.data).toEqual(ordinary.data);
});

it("probes past the offset and visible rows separately for each parent", async () => {
  const { data: reference } = await run(
    parse(`{
    allPeopleList(first: 25) {
      postsByAuthorId(orderBy: ID_ASC) { nodes { id } }
    }
  }`),
    {},
  );
  const { data } = await run(
    parse(`{
    allPeopleList(first: 25) {
      postsByAuthorId(first: 2, offset: 3, orderBy: ID_ASC) {
        nodes @stream(initialCount: 1) { id }
        pageInfo { hasNextPage }
      }
    }
  }`),
    {},
  );
  const expected = reference.allPeopleList.map(
    ({
      postsByAuthorId: { nodes },
    }: {
      postsByAuthorId: { nodes: { id: number }[] };
    }) => ({
      postsByAuthorId: {
        nodes: nodes.slice(3, 5),
        pageInfo: { hasNextPage: nodes.length > 5 },
      },
    }),
  );
  expect(data.allPeopleList).toEqual(expected);
});

it("fetches a required prefix larger than a normal page and applies the connection offset once", async () => {
  const connection = `allPeopleList(first: 25) {
    postsByAuthorId(first: 460, offset: 3, orderBy: ID_ASC) {
      nodes @stream(initialCount: 405) { id }
    }
  }`;
  const expected = await run(
    parse(`{ ${connection.replace("@stream(initialCount: 405)", "")} }`),
    {},
  );
  const result = await run(parse(`{ ${connection} }`), {}, (initial) => {
    expect(initial.allPeopleList[0].postsByAuthorId.nodes).toHaveLength(405);
  });
  expect(result.data).toEqual(expected.data);
});
