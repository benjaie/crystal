// It's helpful to see the full error stack
Error.stackTraceLimit = Infinity;

// Normally tests complete well under 5 seconds, but sporadic issues in the
// subscriptions test on CI mean we've bumped this up
jest.setTimeout(15000);
if (process.env.DEBUG) {
  // When debug is set, outputting the console logs makes the tests slow.
  jest.setTimeout(60000);
}

import {
  composeIncremental,
  isIncrementalSnapshot,
} from "@localrepo/test-helpers";
import { promises as fsp } from "fs";
import type { AsyncExecutionResult } from "grafast";
import {
  execute as grafastExecute,
  noop,
  stringifyPayload,
  subscribe as grafastSubscribe,
} from "grafast";
import type { GraphQLError, GraphQLSchema } from "grafast/graphql";
import {
  getOperationAST,
  parse,
  validate,
  validateSchema,
} from "grafast/graphql";
import { planToMermaid } from "grafast/mermaid";
import { resolvePreset } from "graphile-config";
import { isAsyncIterable } from "iterall";
import JSON5 from "json5";
import { relative } from "path";
import type { PoolClient } from "pg";
import { Pool } from "pg";

import { PgSubscriber } from "../dist/adaptors/pg.js";
//import prettier from "prettier";
import type { PgClientQuery } from "../dist/index.js";
import { makeExampleSchema } from "../examples/exampleSchema.mts";
import {
  createTestDatabase,
  dropTestDatabase,
  withTestWithPgClient,
} from "./sharedHelpers.ts";

/**
 * We go beyond what Jest snapshots allow; so we have to manage it ourselves.
 * If UPDATE_SNAPSHOTS is set then we'll write updated snapshots, otherwise
 * we'll do the default behaviour of comparing to existing snapshots.
 *
 * Set UPDATE_SNAPSHOTS=1 to update all snapshots. Alternatively, set it to a
 * comma separated list of snapshot types to update.
 */
const { UPDATE_SNAPSHOTS } = process.env;
const updateSnapshotExtensions = UPDATE_SNAPSHOTS?.split(",")
  .map((s) => s.trim())
  .filter((s) => s.length > 0);
function shouldUpdateSnapshot(filePath: string) {
  // Never update snapshots in CI
  if (process.env.CI) return false;
  if (UPDATE_SNAPSHOTS === "1") return true;
  if (!updateSnapshotExtensions) return false;
  return updateSnapshotExtensions.some((e) => filePath.endsWith(e));
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Sorts two GraphQLError paths. */
const pathCompare = (
  path1: readonly (string | number)[],
  path2: readonly (string | number)[],
) => {
  const l = Math.min(path1.length, path2.length);
  for (let i = 0; i < l; i++) {
    const a = path1[i];
    const z = path2[i];
    if (typeof a === "number") {
      if (typeof z !== "number") {
        throw new Error("Type mismatch; expected number");
      }
      const v = a - z;
      if (v !== 0) {
        return v;
      }
    } else if (typeof a === "string") {
      if (typeof z !== "string") {
        throw new Error("Type mismatch; expected string");
      }
      const v = a.localeCompare(z, "en-US");
      if (v !== 0) {
        return v;
      }
    } else {
      throw new Error("Unexpected type");
    }
  }
  return path1.length - path2.length;
};

/** Schema with optimizations enabled */
let optimizedSchema!: GraphQLSchema;
/** Schema with optimizations disabled */
let deoptimizedSchema!: GraphQLSchema;
/** Postgres pool */
let testPool!: Pool;
let connectionString = "";
let databaseName = "";

beforeAll(async () => {
  optimizedSchema = makeExampleSchema();
  deoptimizedSchema = makeExampleSchema({ deoptimize: true });
  ({ connectionString, databaseName } = await createTestDatabase());
  testPool = new Pool({
    connectionString,
  });
  testPool.on("connect", (client) => {
    client.query(`set TimeZone to 'UTC'`);
  });
  testPool.on("error", (e) => {
    console.error("Pool error:", e);
  });
});

afterAll(async () => {
  await testPool.end();
  const p = testPool as any;
  if (p._clients.length > 0) {
    console.warn(`Warning: ${p._clients.length} clients are still in the pool`);
  }
  testPool = null as any;
  optimizedSchema = deoptimizedSchema = null as any;
  await dropTestDatabase(databaseName);
});

async function resetSequences() {
  await testPool.query(
    await fsp.readFile(`${__dirname}/sequence_reset.sql`, "utf8"),
  );
}

export async function runTestQuery(
  source: string,
  config: {
    variableValues?: { [key: string]: any };
    directPg?: boolean;
    maxMaterializedStreamRows?: number;
    checkErrorSnapshots?: boolean;
    /**
     * To run a query multiple times, set this to the number of times. Useful
     * to ensure the plan reuse doesn't break the query.
     */
    runTimes?: number;
    dontLogErrors?: boolean;
  },
  options: {
    callback?: (
      client: PoolClient | null,
      payloads: AsyncExecutionResult[],
    ) => Promise<void>;
    path: string;
    deoptimize?: boolean;
    outputDataAsString?: boolean;
  } = Object.create(null),
): Promise<{
  payloads?: Array<{
    data?: { [key: string]: any };
    errors?: readonly GraphQLError[];
    extensions?: any;
  }>;
  data?: { [key: string]: any };
  errors?: readonly GraphQLError[];
  queries: PgClientQuery[];
  extensions?: any;
}> {
  const { variableValues, checkErrorSnapshots, runTimes = 1 } = config;
  const { outputDataAsString, deoptimize } = options;
  await resetSequences();

  const queries: PgClientQuery[] = [];
  const schema = deoptimize ? deoptimizedSchema : optimizedSchema;
  return withTestWithPgClient(
    testPool,
    queries,
    Boolean(config.directPg),
    async (withPgClient) => {
      const pgSubscriber = new PgSubscriber(testPool);
      try {
        const contextValue: Grafast.Context = {
          pgSettings: {},
          withPgClient,
          pgSubscriber,
        };

        const schemaValidationErrors = validateSchema(schema);
        if (schemaValidationErrors.length > 0) {
          throw new Error(
            `Invalid schema: ${schemaValidationErrors
              .map((e) => String(e))
              .join(",")}`,
          );
        }

        const document = parse(source);

        const operationAST = getOperationAST(document, undefined);
        const operationType = operationAST!.operation;

        const validationErrors = validate(schema, document);
        if (validationErrors.length > 0) {
          throw new Error(
            `Invalid operation document: ${validationErrors
              .map((e) => String(e))
              .join(",")}`,
          );
        }

        const execute = grafastExecute;
        const subscribe = grafastSubscribe;
        const resolvedPreset = resolvePreset({
          grafast: {
            explain: ["plan"],
            maxMaterializedStreamRows: config.maxMaterializedStreamRows,
          },
        });
        let result!: Awaited<
          ReturnType<typeof subscribe> | ReturnType<typeof execute>
        >;
        for (let i = 0; i < Math.max(1, runTimes); i++) {
          queries.splice(0, queries.length);
          result =
            operationType === "subscription"
              ? await subscribe({
                  schema,
                  document,
                  variableValues,
                  contextValue,
                  resolvedPreset,
                  outputDataAsString,
                })
              : await execute({
                  schema,
                  document,
                  variableValues,
                  contextValue,
                  resolvedPreset,
                  outputDataAsString,
                });
        }

        if (isAsyncIterable(result)) {
          let errors: GraphQLError[] | undefined = undefined;
          const originalPayloads: AsyncExecutionResult[] = [];

          // Start collecting the payloads
          const promise = (async () => {
            for await (const rawEntry of result) {
              const entry = outputDataAsString
                ? JSON.parse(
                    stringifyPayload(rawEntry as any, outputDataAsString),
                  )
                : rawEntry;
              originalPayloads.push(entry);
              if (entry.errors) {
                if (!errors) {
                  errors = [];
                }
                errors.push(...entry.errors);
              }
            }
          })();

          // In parallel to collecting the payloads, run the callback
          if (options.callback) {
            if (!config.directPg) {
              throw new Error("Can only use callback in directPg mode");
            }

            if (operationType === "subscription") {
              // Wait a moment for Postgres to synchronize across threads,
              // otherwise we might hit a race condition.
              await sleep(200);
            }

            const poolClient = await testPool.connect();
            try {
              await options.callback(poolClient, originalPayloads);
            } catch (e) {
              console.error(
                "Detected error during test callback; here's the payloads we have thus far:",
              );
              console.error(originalPayloads);
              throw e;
            } finally {
              poolClient.release();
            }
          }

          if (operationType === "subscription") {
            const iterator = result[Symbol.asyncIterator]();
            // Terminate the subscription
            void iterator.return?.().then(undefined, noop);
          }

          // Now wait for all payloads to have been collected
          await promise;

          // Pending IDs and nested paths are interpreted in delivery order.
          const payloads = originalPayloads;
          return {
            payloads,
            errors: originalPayloads.some((p) => "pending" in p)
              ? composeIncremental(originalPayloads).errors
              : errors,
            queries,
            extensions: payloads[0].extensions,
          };
        } else {
          // Throw away symbol keys/etc
          const { data, errors, extensions } = JSON.parse(
            stringifyPayload(result as any, outputDataAsString),
          );
          if (!checkErrorSnapshots && errors) {
            const originalError = result.errors?.[0]?.originalError;
            console.error(originalError || errors[0]);
            console.error("Occurred at", errors[0].path);
          }
          if (options.callback) {
            throw new Error(
              "Callback is only appropriate when operation returns an async iterable" +
                String(errors ? errors[0].originalError || errors[0] : ""),
            );
          }
          return { data, errors, queries, extensions };
        }
      } finally {
        await pgSubscriber.release();
      }
    },
  ) as any;
}

/**
 * If UPDATE_SNAPSHOTS is set then wrotes the given snapshot to the given
 * filePath, otherwise it asserts that the snapshot matches the previous
 * snapshot.
 */
async function snapshot(actual: string, filePath: string) {
  let expected: string | null = null;
  try {
    expected = await fsp.readFile(filePath, "utf8");
  } catch (e) {
    /* noop */
  }
  if (
    expected !== null &&
    filePath.endsWith(".json5") &&
    !filePath.endsWith(".errors.json5")
  ) {
    const before = JSON5.parse(expected);
    const after = JSON5.parse(actual);
    if (isIncrementalSnapshot(before) || isIncrementalSnapshot(after)) {
      expect(
        isIncrementalSnapshot(after)
          ? composeIncremental(after)
          : { data: after },
      ).toEqual(
        isIncrementalSnapshot(before)
          ? composeIncremental(before)
          : { data: before },
      );
      return;
    }
  }
  if (
    !process.env.CI &&
    ((expected == null && UPDATE_SNAPSHOTS === undefined) ||
      shouldUpdateSnapshot(filePath))
  ) {
    if (expected !== actual) {
      console.warn(`Updated snapshot in '${filePath}'`);
      await fsp.writeFile(filePath, actual);
    }
  } else {
    expect(actual).toEqual(expected);
  }
}

const sqlSnapshotAliases = new Map();
let sqlSnapshotAliasCount = 0;

beforeEach(() => {
  sqlSnapshotAliases.clear();
  sqlSnapshotAliasCount = 0;
});
afterAll(() => {
  sqlSnapshotAliases.clear();
});

/**
 * Replace non-deterministic parts of the query with more deterministic
 * equivalents.
 */
function makeSQLSnapshotSafe(sql: string): string {
  return sql.replace(/__cursor_[0-9]+__/g, (t) => {
    const substitute = sqlSnapshotAliases.get(t);
    if (substitute != null) {
      return substitute;
    } else {
      const sub = `__SNAPSHOT_CURSOR_${sqlSnapshotAliasCount++}__`;
      sqlSnapshotAliases.set(t, sub);
      return sub;
    }
  });
}

const UUID_REGEXP = /^[0-9a-f]{8}-([0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

/**
 * Replaces non-deterministic parts of the response with more deterministic
 * equivalents.
 */
function makeResultSnapshotSafe(
  data: any,
  replacements: { uuid: Map<string, number>; uuidCounter: number },
): any {
  if (Array.isArray(data)) {
    return data.map((entry) => makeResultSnapshotSafe(entry, replacements));
  } else if (typeof data === "object") {
    if (data == null) {
      return data;
    }
    const keys = Object.keys(data);
    return keys.reduce((memo, key) => {
      memo[key] = makeResultSnapshotSafe(data[key], replacements);
      return memo;
    }, {} as any);
  } else if (
    typeof data === "string" &&
    UUID_REGEXP.test(data) &&
    !data.includes("-0000-0000-")
  ) {
    const uuidNumber = replacements.uuid.has(data)
      ? replacements.uuid.get(data)
      : replacements.uuidCounter++;
    if (!replacements.uuid.has(data)) {
      replacements.uuid.set(data, uuidNumber!);
    }
    return `<UUID ${uuidNumber}>`;
  } else {
    return data;
  }
}

function makePayloadSnapshotSafe(
  payload: any,
  replacements: { uuid: Map<string, number>; uuidCounter: number },
) {
  if (payload == null) {
    return payload;
  }
  const p = { ...payload };
  delete p.extensions;
  return makeResultSnapshotSafe(p, replacements);
}

/**
 * Build the snapshot for the given mode ('only') and then assert it matches
 * (or store it).
 */
export const assertSnapshotsMatch = async (
  only: "sql" | "result" | "errors" | "mermaid",
  props: {
    result: ReturnType<typeof runTestQuery>;
    document: string;
    path: string;
    config: any;
    ext?: string;
  },
): Promise<void> => {
  const { path, result, ext } = props;
  const basePath = path.replace(/\.test\.graphql$/, "");
  if (basePath === path) {
    throw new Error(`Failed to trim .test.graphql from '${path}'`);
  }

  const { data, payloads, queries, errors, extensions } = await result;

  const replacements = { uuid: new Map<string, number>(), uuidCounter: 1 };

  if (only === "result") {
    const resultFileName = basePath + (ext || "") + ".json5";
    const processedResults = payloads
      ? payloads.map((payload) =>
          makePayloadSnapshotSafe(payload, replacements),
        )
      : makePayloadSnapshotSafe(data, replacements);
    const formattedData =
      //prettier.format(
      JSON5.stringify(processedResults, {
        space: 2,
        quote: '"',
      }) + "\n";
    // , {
    //   parser: "json5",
    //   printWidth: 120,
    // });
    await snapshot(formattedData, resultFileName);
  } else if (only === "errors") {
    const errorsFileName = basePath + (ext || "") + ".errors.json5";
    const processedErrors = errors
      ? makeResultSnapshotSafe(errors, replacements).sort(
          (e1: GraphQLError, e2: GraphQLError) => {
            return pathCompare(e1.path!, e2.path!);
          },
        )
      : null;
    const formattedErrors = processedErrors //prettier.format(
      ? JSON5.stringify(processedErrors, null, 2)
      : "null";
    //   {
    //     parser: "json5",
    //     printWidth: 120,
    //   },
    // );
    await snapshot(formattedErrors, errorsFileName);
  } else if (only === "sql") {
    const sqlFileName = basePath + (ext || "") + ".sql";
    const statements: string[] = [];
    const independent: string[] = [];
    const { independentSqlPrefix } = props.config;
    for (let i = 0; i < queries.length; i++) {
      const sql = makeSQLSnapshotSafe(queries[i].text);
      if (
        independentSqlPrefix !== undefined &&
        sql.startsWith(independentSqlPrefix)
      ) {
        // A deferred read can arrive before, during, or after a cursor
        // transaction. Only the middle case needs its own savepoint.
        const savepoint = statements.at(-1);
        if (
          savepoint?.startsWith("savepoint ") &&
          queries[i + 1]?.text === `release ${savepoint}`
        ) {
          statements.pop();
          i++;
        }
        independent.push(sql);
      } else {
        statements.push(sql);
      }
    }
    if (independent.length > 0) {
      statements.push("-- Independently scheduled SQL", ...independent);
    }
    const formattedQueries = statements.join("\n\n");
    // Consistently end in a newline
    await snapshot(formattedQueries + "\n", sqlFileName);
  } else if (only === "mermaid") {
    const planOp = extensions?.explain?.operations?.find(
      (op: any) => op.type === "plan",
    );
    if (!planOp) {
      throw new Error("No plan was emitted for this test!");
    }
    const graphString = planToMermaid(planOp.plan);
    const mermaidFileName = basePath + (ext || "") + ".mermaid";
    if (!graphString) {
      throw new Error("Was unable to generate plan diagram for this test!");
    }
    const lines = graphString.split("\n");
    const relativePath = relative(__dirname, basePath);
    const i = lines.indexOf("    subgraph Buckets");
    if (i < 0) {
      lines.splice(1, 0, `    subgraph "${relativePath}"`, `    end`);
    } else {
      lines.splice(i, 1, `    subgraph "Buckets for ${relativePath}"`);
    }
    const content = `${lines.join("\n")}\n`;
    await snapshot(content, mermaidFileName);
  } else {
    throw new Error(
      `Unexpected argument to assertSnapshotsMatch; expected result|sql, received '${only}'`,
    );
  }
};

export const assertResultsMatch = async (
  result1: ReturnType<typeof runTestQuery>,
  result2: ReturnType<typeof runTestQuery>,
): Promise<void> => {
  const { data: data1 } = await result1;
  const { data: data2 } = await result2;
  expect(data2).toEqual(data1);
};

export const assertErrorsMatch = async (
  result1: ReturnType<typeof runTestQuery>,
  result2: ReturnType<typeof runTestQuery>,
): Promise<void> => {
  const { errors: errors1 } = await result1;
  const { errors: errors2 } = await result2;
  const toJSON = (obj: any) =>
    typeof obj.toJSON === "function" ? obj.toJSON() : obj;
  const jsonified1 = errors1 ? errors1.map(toJSON) : errors1;
  const jsonified2 = errors2 ? errors2.map(toJSON) : errors2;
  expect(jsonified1).toEqual(jsonified2);
};
