import { runTestQuery } from "../helpers.ts";

it("shares streamed union edges with deferred nodes and page info across a large list and an empty list", async () => {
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
      edges @stream(initialCount: 1) {
        cursor
        node { __typename id ... on ThirdPartyVulnerability { vendorName } }
      }
      ... @defer { nodes { __typename id } pageInfo { startCursor endCursor hasNextPage hasPreviousPage } }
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
  expect(streamed.errors).toBeUndefined();
  expect(streamed.data).toEqual(ordinary.data);
  expect(
    streamed.payloads?.[0].data?.allAwsApplications.nodes[0].vulnerabilities
      .edges,
  ).toHaveLength(1);
  const [large, empty] = streamed.data!.allAwsApplications.nodes;
  const { edges, pageInfo } = large.vulnerabilities;
  expect(edges).toHaveLength(1005);
  expect(pageInfo).toEqual({
    startCursor: edges[0].cursor,
    endCursor: edges.at(-1).cursor,
    hasNextPage: true,
    hasPreviousPage: false,
  });
  expect(empty.vulnerabilities.edges).toEqual([]);
  expect(empty.vulnerabilities.pageInfo).toMatchObject({
    startCursor: null,
    endCursor: null,
  });
});
