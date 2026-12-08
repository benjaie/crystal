import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";

import { makePgService } from "@dataplan/pg/adaptors/pg";
import { IncrementalResult } from "@localrepo/test-helpers";
import { execute, hookArgs, isAsyncIterable } from "grafast";
import type { DocumentNode } from "grafast/graphql";
import { parse, validate, visit } from "grafast/graphql";
import { StreamDeferPlugin } from "graphile-build";
import type { PoolClient } from "pg";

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
beforeAll(async () => {
  const db = getTestDb();
  db.pgPool.options.max = 2;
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
  api = await makeSchema({
    extends: [AmberPreset, makeV4Preset({ simpleCollections: "both" })],
    plugins: [StreamDeferPlugin],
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
  let data: any;
  if (isAsyncIterable(result)) {
    let complete = false;
    const composed = new IncrementalResult();
    for await (const payload of result) {
      composed.apply(payload);
      if (composed.errors.length > 0) throw composed.errors[0];
      if (data === undefined) onInitial?.(composed.data);
      data = composed.data;
      complete = payload.hasNext === false;
    }
    if (!complete) throw new Error("Missing final incremental payload");
  } else {
    if (result.errors) throw result.errors[0];
    data = result.data;
    onInitial?.(data);
  }
  return { data, sql: executedSql() };
}

const exportVariables = {
  first: 100000,
  stream1: true,
  skip3: true,
  skip4: true,
};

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
  // Exercise nested defers separately from the streamed export below.
  return variables;
}

it(
  "assembles conditional payloads in delivery order",
  async () => {
    const exhaustive = process.env.POSTGRAPHILE_STREAM_SWEEP === "all";
    const baselines = new Map<number, unknown>();
    for (let i = 0; i < (exhaustive ? 16384 : 128); i++) {
      const mask = (i * 40503 + 13109) & 16383;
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
          `Failed at mask ${mask}, variables ${JSON.stringify(variables)}`,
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
      insert into a.post(id, author_id, headline, body)
        select 100000 + j, 1, 'Export ' || j, null from generate_series(1, 100010) j
    `);
    const vars = { ...exportVariables, first: 100001 };
    const expected = await run(ordinary, vars);
    const { data } = await run(document, vars);
    expect(data.myOrganizations[0].members.nodes).toHaveLength(vars.first);
    expect(isDeepStrictEqual(data, structuredClone(expected.data))).toBe(true);
  },
  60000,
);
