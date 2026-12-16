import { runTestQuery } from "../../helpers.ts";

test("paginates through multiple nulls in a nullable unique column", async () => {
  const config = {
    setupSql: `
      create table a.ranked_entry (id serial not null, rank int unique);
      insert into a.ranked_entry(rank) values (1), (null), (null), (null);
    `,
    cleanupSql: "drop table a.ranked_entry",
  };
  const options = { path: __filename };
  const fields = "edges { cursor node { rank } }";
  const all = await runTestQuery(
    `{ allRankedEntries(orderBy: RANK_ASC) { ${fields} } }`,
    config,
    options,
  );
  expect(all.errors).toBeUndefined();
  const { edges } = all.data!.allRankedEntries;
  expect(edges).toHaveLength(4);
  const page = await runTestQuery(
    `query ($after: Cursor!, $before: Cursor!) {
      forward: allRankedEntries(orderBy: RANK_ASC, after: $after) { ${fields} }
      backward: allRankedEntries(orderBy: RANK_ASC, before: $before) { ${fields} }
      end: allRankedEntries(orderBy: RANK_ASC, last: 2) { ${fields} }
      tail: allRankedEntries(orderBy: RANK_ASC, after: $after, last: 1) { ${fields} pageInfo { hasPreviousPage } }
      gap: allRankedEntries(orderBy: RANK_ASC, after: $after, before: $before, last: 1) { ${fields} pageInfo { hasPreviousPage } }
      both: allRankedEntries(orderBy: RANK_ASC, after: $after, first: 4, last: 1) { ${fields} }
      head: allRankedEntries(orderBy: RANK_ASC, before: $before, first: 4) { ${fields} pageInfo { hasNextPage } }
    }`,
    {
      ...config,
      variableValues: { after: edges[1].cursor, before: edges[2].cursor },
    },
    options,
  );
  expect(page.errors).toBeUndefined();
  expect(page.data!.forward.edges).toEqual(edges.slice(2));
  expect(page.data!.backward.edges).toEqual(edges.slice(0, 2));
  expect(page.data!.head.edges).toEqual(edges.slice(0, 2));
  expect(page.data!.head.pageInfo.hasNextPage).toBe(false);
  expect(page.data!.tail.edges).toEqual(edges.slice(-1));
  expect(page.data!.tail.pageInfo.hasPreviousPage).toBe(true);
  expect(page.data!.gap.edges).toEqual([]);
  expect(page.data!.gap.pageInfo.hasPreviousPage).toBe(false);
  expect(page.data!.both.edges).toEqual(edges.slice(-1));
  expect(page.data!.end.edges).toEqual(edges.slice(-2));
}, 60000);
