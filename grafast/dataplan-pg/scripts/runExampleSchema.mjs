#!/usr/bin/env node
import { strict as assert } from "node:assert";

import { PgContextPlugin } from "@dataplan/pg";
import { makePgService } from "@dataplan/pg/adaptors/pg";
import {
  composeIncremental,
  createTestDatabase,
  dropTestDatabase,
  IncrementalResult,
  isIncrementalSnapshot,
} from "@localrepo/test-helpers";
import { readFile } from "fs/promises";
import { sync as globSync } from "glob";
import { grafast } from "grafast";
import { resolvePreset } from "graphile-config";
import { isAsyncIterable } from "iterall";
import JSON5 from "json5";

// eslint-disable-next-line import/no-unresolved
import { schema } from "./exampleSchemaExport.mjs";

const { connectionString, databaseName } = await createTestDatabase();
const pgService = makePgService({ connectionString });
const preset = {
  plugins: [PgContextPlugin],
  pgServices: [pgService],
  grafast: {
    context() {
      return {
        pgSettings: {
          timezone: "UTC",
        },
      };
    },
  },
};
const resolvedPreset = resolvePreset(preset);

async function runTestQuery(basePath) {
  const source = await readFile(`${basePath}.test.graphql`, "utf8");
  const expectedData = JSON5.parse(await readFile(`${basePath}.json5`, "utf8"));
  let variableValues = undefined;
  const variableMatches = source.match(/(?:^|\n)#> variableValues: ([^\n]+)\n/);
  if (variableMatches) {
    variableValues = JSON5.parse(variableMatches[1]);
  }

  const result = await grafast({
    schema,
    source,
    resolvedPreset,
    requestContext: {},
    variableValues,
  });

  const errorMatches = source.match(
    /^## expect\(errors\)\.toHaveLength\(([0-9]+)\)/m,
  );
  const expectErrors = errorMatches ? parseInt(errorMatches[1], 10) : 0;

  let response;
  if (isAsyncIterable(result)) {
    const composed = new IncrementalResult();
    for await (const payload of result) composed.apply(payload);
    composed.assertComplete();
    response = composed;
  } else {
    response = result;
  }
  assert.equal(response.errors?.length ?? 0, expectErrors);
  assert.deepEqual(
    JSON.parse(JSON.stringify(response.data)),
    isIncrementalSnapshot(expectedData)
      ? composeIncremental(expectedData).data
      : expectedData,
  );
}

try {
  const matches =
    process.argv.length > 2
      ? process.argv.slice(2)
      : globSync("__tests__/queries/*/*.test.graphql");

  for (const match of matches) {
    const basePath = match.replace(/\.test\.graphql$/, "");
    console.log(basePath);
    await runTestQuery(basePath);
  }
} finally {
  try {
    await pgService.release?.();
  } finally {
    await dropTestDatabase(databaseName);
  }
}
