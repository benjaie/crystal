import { composeIncremental } from "@localrepo/test-helpers";

import { runTestQuery } from "../helpers.ts";

it("shares a terminal union page between streamed edges, deferred nodes and page information", async () => {
  const config = { schema: "polymorphic" };
  const options = { path: __filename };
  const query = `{
    allVulnerabilities(first: 3, orderBy: [CVSS_SCORE_DESC]) {
      edges @stream(initialCount: 1) {
        cursor
        node { __typename id ... on ThirdPartyVulnerability { vendorName } }
      }
      ... @defer {
        nodes { __typename id }
        pageInfo { startCursor endCursor hasNextPage hasPreviousPage }
      }
    }
  }`;
  const ordinary = await runTestQuery(
    query.replace("@stream(initialCount: 1)", "").replace("@defer", ""),
    config,
    options,
  );
  const result = await runTestQuery(query, config, options);
  expect(ordinary.errors).toBeUndefined();
  expect(result.payloads?.[0].data?.allVulnerabilities.edges).toHaveLength(1);
  const { data, errors } = composeIncremental(result.payloads!);
  expect(errors ?? []).toEqual([]);
  expect(data).toEqual(ordinary.data);
  const { edges, nodes, pageInfo } = data.allVulnerabilities;
  expect(nodes).toHaveLength(3);
  expect(pageInfo).toEqual({
    startCursor: edges[0].cursor,
    endCursor: edges[2].cursor,
    hasNextPage: true,
    hasPreviousPage: false,
  });
  expect(
    result.queries.filter(({ text }) => /\bunion all\b/i.test(text)),
  ).toHaveLength(1);
});
