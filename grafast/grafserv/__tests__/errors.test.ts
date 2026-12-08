import { fetch } from "@whatwg-node/fetch";

import { makeExampleServer } from "./exampleServer.ts";

let server: Awaited<ReturnType<typeof makeExampleServer>> | null = null;

afterEach(async () => {
  await server?.release();
  server = null;
});

test.each([
  [new Error("a particular error"), "a particular error"],
  [null, "Request failed without an error"],
  [false, "Request failed without an error"],
])("reports context failures (%p)", async (reason, message) => {
  const maskError = jest.fn((error) => error);
  server = await makeExampleServer({
    grafserv: {
      graphqlOverGET: true,
      graphqlPath: "/graphql",
      dangerouslyAllowAllCORSRequests: true,
      maskError,
    },
    grafast: {
      context: () => {
        throw reason;
      },
    },
  });
  const res = await fetch(server!.url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      accept: "application/graphql-response+json",
    },
    body: JSON.stringify({ query: "{ __typename }" }),
  });
  const responseBody = await res.json();
  expect(responseBody).toHaveProperty("errors[0].message", message);
  expect(maskError).toHaveBeenCalledTimes(1);
});

test("masks frozen payloads and every result iterator method", async () => {
  const { GraphQLError } = await import("grafast/graphql");
  const { optionsFromConfig } = await import("../dist/options.js");
  const { maskPayload, maskIterator } = optionsFromConfig(
    {} as GraphileConfig.ResolvedPreset,
  );
  const originalError = new Error("private database details");
  const errors = Object.freeze([
    new GraphQLError(originalError.message, {
      originalError,
      path: ["rows", 1],
    }),
  ]);
  const entry = Object.freeze({ id: "0", errors });
  const clean = Object.freeze({ id: "1", items: [42] });
  const payload = Object.freeze({
    errors,
    incremental: Object.freeze([entry, clean]),
    completed: Object.freeze([entry]),
  });
  const log = jest.spyOn(console, "error").mockImplementation(() => {});
  try {
    const masked = maskPayload(payload);
    expect(JSON.stringify(masked)).not.toContain(originalError.message);
    expect(masked.incremental[0].errors[0].path).toEqual(["rows", 1]);
    expect(masked.incremental[1]).toBe(clean);
    expect(payload.completed[0].errors).toBe(errors);
    for (const method of ["next", "return", "throw"] as const) {
      for (const run of [
        () => {
          throw originalError;
        },
        () => Promise.reject(originalError),
        () => Promise.resolve({ done: false, value: payload }),
      ]) {
        const iterator = maskIterator({ [method]: run } as any);
        const outcome = await iterator[method](undefined).then(
          (result) => result.value,
          (error) => ({ errors: [error] }),
        );
        expect(JSON.stringify(outcome)).not.toContain(originalError.message);
        expect(outcome.errors[0].message).toContain("An error occurred");
      }
    }
  } finally {
    log.mockRestore();
  }
});
