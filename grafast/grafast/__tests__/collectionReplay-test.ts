import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";

import { IncrementalResult } from "@localrepo/test-helpers";
import { it } from "mocha";

import {
  CollectionExecution,
  CollectionScope,
} from "../dist/engine/CollectionExecution.js";
import type { MaterializableCollectionSpec } from "../dist/index.js";
import {
  grafast,
  makeGrafastSchema,
  MaterializableCollectionStep,
  Step,
} from "../dist/index.js";

it("finishes nested work in every active replay branch before reading another source page", async () => {
  const announced = Promise.withResolvers<void>();
  const projecting = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const events: string[] = [];
  class Records extends MaterializableCollectionStep<{ id: number }> {
    execute(): MaterializableCollectionSpec<{ id: number }> {
      return {
        onPrepare({ mode }) {
          assert.equal(mode, "streamWithReplay");
        },
        getFirstPage() {
          return {
            results: [[]],
            async next() {
              await announced.promise;
              events.push("page 1");
              return {
                results: [[{ id: 1 }]],
                next() {
                  events.push("page 2");
                  return { results: [[{ id: 2 }]], next: false };
                },
              };
            },
          };
        },
      };
    }
  }
  class Source extends Step {
    isSyncAndSafe = true;
    private readonly recordsRef = this.addRef(
      new Records(),
      "Collection shared by both aliases",
    );
    get records() {
      return this.getRef(this.recordsRef) as Records;
    }
    execute() {
      return [true];
    }
  }
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs:
      "type Query { source: Source! } type Source { records: [Record!]! } type Record { id: Int!, score: Int! }",
    objects: {
      Query: { plans: { source: () => new Source() } },
      Source: {
        plans: { records: ($source: Source) => $source.records.items() },
      },
      Record: {
        plans: {
          score: {
            async resolve({ id }: { id: number }) {
              if (id === 1) {
                projecting.resolve();
                await release.promise;
                events.push("score 1");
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
      )
        announced.resolve();
    }
    composed.assertComplete();
    assert.deepEqual(composed.errors, []);
  })();
  try {
    await Promise.race([projecting.promise, run]);
    await nextTurn();
    assert.deepEqual(events, ["page 1"]);
  } finally {
    release.resolve();
    await run;
  }
  assert.deepEqual(events, ["page 1", "score 1", "page 2"]);
  assert.deepEqual(composed.data.source, {
    a: [{ id: 1 }, { id: 2 }],
    b: [
      { id: 1, score: 10 },
      { id: 2, score: 20 },
    ],
  });
});

for (const abort of [false, true]) {
  it(`replays a cached page and wakes a waiting reader on ${abort ? "request abort" : "branch completion"}`, async () => {
    const calls: string[] = [];
    const scope = new CollectionScope();
    const controller = new AbortController();
    const execution = new CollectionExecution(
      {
        getFirstPage() {
          calls.push("prefix");
          return {
            results: [[]],
            next() {
              calls.push("first");
              return {
                results: [[1]],
                next() {
                  calls.push("second");
                  return { results: [[2]], next: false };
                },
              };
            },
          };
        },
      },
      1,
      controller.signal,
      { mode: "streamWithReplay", maxPrefixLength: 0, dataKeys: new Map() },
      [1, 2],
      scope,
      2,
    );
    const a = execution.openReader(scope);
    assert.deepEqual(a.take(0), [[]]);
    a.claim!();
    assert.deepEqual(a.nextBatch(), [[1]]);
    const b = execution.openReader(scope);
    assert.deepEqual(b.take(0), [[]]);
    b.claim!();
    const pending = a.nextBatch();
    assert.ok(pending instanceof Promise);
    assert.deepEqual(b.nextBatch(), [[1]]);
    assert.deepEqual(calls, ["prefix", "first"]);
    if (abort) {
      controller.abort();
      await pending;
      assert.deepEqual(calls, ["prefix", "first"]);
    } else {
      b.close();
      assert.deepEqual(await pending, [[2]]);
      assert.deepEqual(calls, ["prefix", "first", "second"]);
    }
    scope.finish();
  });
}
