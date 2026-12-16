import { runTestQuery } from "./helpers.ts";

it.each([0, 1, 3, 1000])(
  "preserves nested rows and cursors without inlining (first: %i)",
  async (first) => {
    const query = `{
      allMessagesConnection(first: ${first}) {
        nodes @stream(initialCount: 1) { id }
        edges @stream(initialCount: 2) { cursor node { author { username } } }
        pageInfo { startCursor ... @defer { endCursor hasNextPage } }
      }
    }`;
    const options = { path: __filename, deoptimize: true };
    const ordinary = await runTestQuery(
      query.replace(/@stream\([^)]*\)|@defer/g, ""),
      {},
      options,
    );
    const result = await runTestQuery(query, {}, options);
    expect(ordinary.errors).toBeUndefined();
    expect(result.errors).toBeUndefined();
    expect(result.data).toEqual(ordinary.data);
  },
);

it("reuses the page read for an upfront end cursor", async () => {
  const result = await runTestQuery(
    `{ allMessagesConnection(first: 3) {
      nodes @stream { id }
      pageInfo { endCursor }
    } }`,
    {},
  );
  expect(result.errors).toBeUndefined();
  expect(result.payloads?.[0].data?.allMessagesConnection).toEqual({
    nodes: [],
    pageInfo: { endCursor: expect.any(String) },
  });
  expect(result.data?.allMessagesConnection.nodes).toHaveLength(3);
  expect(result.queries).toHaveLength(1);
});
