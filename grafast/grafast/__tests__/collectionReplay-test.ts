import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";

import { IncrementalResult } from "@localrepo/test-helpers";
import { it } from "mocha";

import type { MaterializableCollectionSpec } from "../dist/index.js";
import {
  constant,
  grafast,
  makeGrafastSchema,
  MaterializableCollectionStep,
} from "../dist/index.js";

for (const pageSize of [1, 2500]) {
  it(`waits for a replayed stream's nested defers before advancing (page size: ${pageSize})`, async () => {
    const announced = Promise.withResolvers<void>();
    const projecting = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const items = Array.from({ length: pageSize + 1 }, (_, id) => ({ id }));
    let reads = 0;
    class Records extends MaterializableCollectionStep<{ id: number }> {
      execute(): MaterializableCollectionSpec<{ id: number }> {
        return {
          getFirstPage() {
            return {
              results: [[]],
              async next() {
                await announced.promise;
                reads++;
                return {
                  results: [items.slice(0, pageSize)],
                  next() {
                    reads++;
                    return { results: [items.slice(pageSize)], next: false };
                  },
                };
              },
            };
          },
        };
      }
    }
    let $records: Records;
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { source: Source! } type Source { records: [Record!]! } type Record { id: Int!, score: Int! }",
      objects: {
        Query: {
          plans: {
            source() {
              $records = new Records();
              return constant(true);
            },
          },
        },
        Source: { plans: { records: () => $records.items() } },
        Record: {
          plans: {
            score: {
              async resolve({ id }: { id: number }) {
                if (id === 0) {
                  projecting.resolve();
                  await release.promise;
                }
                return id * 10;
              },
            },
          },
        },
      },
    });
    const result = await grafast({
      schema,
      source: `{
        source {
          a: records @stream { id }
          ... @defer { b: records @stream(label: "replayed") { id ... @defer { score } } }
        }
      }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    const composed = new IncrementalResult();
    const run = (async () => {
      for await (const packet of result) {
        composed.apply(packet);
        if (
          "pending" in packet &&
          packet.pending?.some((entry) => entry.label === "replayed")
        ) {
          announced.resolve();
        }
      }
      composed.assertComplete();
      assert.deepEqual(composed.errors, []);
    })();
    try {
      await Promise.race([projecting.promise, run]);
      await nextTurn();
      assert.equal(reads, 1);
      if (pageSize > 1) {
        // A single page can contain several batches of items.
        assert.ok(composed.data.source.a.length < pageSize);
      }
    } finally {
      release.resolve();
      await run;
    }
    assert.equal(reads, 2);
    assert.deepEqual(composed.data.source, {
      a: items,
      b: items.map(({ id }) => ({ id, score: id * 10 })),
    });
  });
}

for (const deferred of [false, true]) {
  it(`drives a single traversal from nested streams in the ${deferred ? "deferred prefix" : "stream tail"}`, async () => {
    let traversals = 0;
    class Members extends MaterializableCollectionStep<number> {
      execute(): MaterializableCollectionSpec<number> {
        let index = 0;
        const next = () => {
          index++;
          return {
            results: [[index]],
            next: index === 3 ? (false as const) : next,
          };
        };
        return {
          getFirstPage({ requiredPrefixLength }) {
            traversals++;
            index = requiredPrefixLength;
            return { results: [index === 0 ? [] : [1]], next };
          },
        };
      }
    }
    let $members: Members;
    const schema = makeGrafastSchema({
      enableDeferStream: true,
      typeDefs:
        "type Query { members: [Member!]! } type Member { id: Int!, teammates: [Member!]! }",
      objects: {
        Query: {
          plans: {
            members() {
              $members = new Members();
              return $members.items();
            },
          },
        },
        Member: {
          plans: {
            id: ($member) => $member,
            teammates: () => $members.items(),
          },
        },
      },
    });
    const nested = "teammates @stream { id teammates @stream { id } }";
    const result = await grafast({
      schema,
      source: `{ members @stream(initialCount: ${deferred ? 1 : 0}) { id ${deferred ? `... @defer { ${nested} }` : nested} } }`,
    });
    assert.ok(Symbol.asyncIterator in result);
    const composed = new IncrementalResult();
    try {
      for await (const packet of result) {
        composed.apply(packet);
      }
      composed.assertComplete();
      assert.deepEqual(composed.errors, []);
      const members = [1, 2, 3].map((id) => ({ id }));
      const teammates = members.map(({ id }) => ({ id, teammates: members }));
      assert.deepEqual(composed.data, {
        members: members.map(({ id }) => ({ id, teammates })),
      });
      assert.equal(traversals, 1);
    } finally {
      await result.return(undefined);
    }
  });
}

it("finishes mutually nested streams sharing the same 2 source traversals", async () => {
  const reads: string[] = [];
  class Labels extends MaterializableCollectionStep<string> {
    private readonly name: string;
    constructor(name: string) {
      super();
      this.name = name;
    }
    execute(): MaterializableCollectionSpec<string> {
      const name = this.name;
      let index = 0;
      const next = () => {
        const item = name + ++index;
        return {
          results: [[item]],
          next: index === 2 ? (false as const) : next,
        };
      };
      return {
        getFirstPage() {
          reads.push(name);
          return { results: [[]], next };
        },
      };
    }
  }
  let $teams: Labels;
  let $people: Labels;
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: `
      type Query { directory: Directory! }
      type Directory { teams: [Team!]!, people: [Person!]! }
      type Team { id: String!, people: [Person!]! }
      type Person { id: String!, teams: [Team!]! }
    `,
    objects: {
      Query: {
        plans: {
          directory() {
            $teams = new Labels("t");
            $people = new Labels("p");
            return constant(true);
          },
        },
      },
      Directory: {
        plans: { teams: () => $teams.items(), people: () => $people.items() },
      },
      Team: { plans: { id: ($row) => $row, people: () => $people.items() } },
      Person: { plans: { id: ($row) => $row, teams: () => $teams.items() } },
    },
  });
  const result = await grafast({
    schema,
    source: `{ directory {
      teams @stream { id people @stream { id } }
      people @stream { id teams @stream { id } }
    } }`,
  });
  assert.ok(Symbol.asyncIterator in result);
  const composed = new IncrementalResult();
  for await (const packet of result) {
    composed.apply(packet);
  }
  composed.assertComplete();
  assert.deepEqual(composed.errors, []);
  const teams = [{ id: "t1" }, { id: "t2" }];
  const people = [{ id: "p1" }, { id: "p2" }];
  assert.deepEqual(composed.data.directory, {
    teams: teams.map(({ id }) => ({ id, people })),
    people: people.map(({ id }) => ({ id, teams })),
  });
  assert.deepEqual(reads.sort(), ["p", "t"]);
});
