import { composeIncremental, IncrementalResult } from "@localrepo/test-helpers";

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

it("batches streamed union items across a large list and an empty list", async () => {
  const config = {
    schema: "polymorphic",
    setupSql: `
      with added as (
        insert into polymorphic.first_party_vulnerabilities(id, name, cvss_score, team_name)
        select i, 'Test ' || i, 1.0, 'Test' from generate_series(10000, 11004) i
        returning id
      )
      insert into polymorphic.aws_application_first_party_vulnerabilities(aws_application_id, first_party_vulnerability_id)
      select 1, id from added`,
    cleanupSql: `
      delete from polymorphic.aws_application_first_party_vulnerabilities where first_party_vulnerability_id between 10000 and 11004;
      delete from polymorphic.first_party_vulnerabilities where id between 10000 and 11004`,
  };
  const query = `{ allAwsApplications(first: 2, orderBy: ID_ASC) { nodes {
    vulnerabilities(first: 1005, orderBy: CVSS_SCORE_DESC) {
      edges @stream(initialCount: 1) { cursor node { __typename id } }
      ... @defer { nodes { __typename id } pageInfo { startCursor endCursor hasNextPage } }
    }
  } } }`;
  const options = { path: __filename };
  const ordinary = await runTestQuery(
    query.replace("@stream(initialCount: 1)", "").replace("@defer", ""),
    config,
    options,
  );
  const streamed = await runTestQuery(query, config, options);
  expect(ordinary.errors).toBeUndefined();
  const packets = streamed.payloads!;
  const result = new IncrementalResult();
  let previous = 0;
  let batches = 0;
  for (const packet of packets) {
    result.apply(packet);
    const length =
      result.data.allAwsApplications.nodes[0].vulnerabilities.edges.length;
    if (length > previous) batches++;
    previous = length;
  }
  result.assertComplete();
  expect(batches).toBeGreaterThan(2);
  const { data, errors } = result;
  expect(errors).toEqual([]);
  expect(data).toEqual(ordinary.data);
  const [large, empty] = data.allAwsApplications.nodes;
  expect(large.vulnerabilities.edges).toHaveLength(1005);
  expect(empty.vulnerabilities.edges).toEqual([]);
  expect(empty.vulnerabilities.pageInfo).toMatchObject({
    startCursor: null,
    endCursor: null,
  });
  expect(
    packets[0].data!.allAwsApplications.nodes[0].vulnerabilities.edges,
  ).toHaveLength(1);
  expect(
    streamed.queries.filter(({ text }) => /\bunion all\b/i.test(text)),
  ).toHaveLength(1);
});
