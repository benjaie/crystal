import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";
import { queryObjects } from "node:v8";

import { it } from "mocha";

import type {
  CollectionPage,
  MaterializableCollectionSpec,
} from "../dist/index.js";
import {
  grafast,
  makeGrafastSchema,
  MaterializableCollectionStep,
  Step,
} from "../dist/index.js";

it("bounds live source items across growing exports with deferred boundary data", async function () {
  this.timeout(30_000);
  const pageSize = 200;
  for (const total of [4000, 40_000]) {
    class RecordItem {
      readonly id: number;
      constructor(id: number) {
        this.id = id;
      }
    }
    let generated = 0;
    let delivered = 0;
    let boundaryReads = 0;
    const liveCounts: number[] = [];
    function next(): CollectionPage<RecordItem> {
      const items = Array.from(
        { length: pageSize },
        () => new RecordItem(++generated),
      );
      return { results: [items], next: generated < total ? next : false };
    }
    class Records extends MaterializableCollectionStep<
      RecordItem,
      { last: number }
    > {
      execute(): MaterializableCollectionSpec<RecordItem, { last: number }> {
        return {
          onPrepare({ mode, dataKeys }) {
            assert.equal(mode, "streamOnly");
            assert.equal(dataKeys.get("last"), "afterComplete");
          },
          getFirstPage() {
            return { results: [[]], next };
          },
          getData() {
            assert.equal(generated, total);
            boundaryReads++;
            return [generated];
          },
        };
      }
    }
    class Source extends Step {
      isSyncAndSafe = true;
      private readonly recordsRef = this.addRef(
        new Records(),
        "Collection returned by the source fields",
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
        "type Query { source: Source! } type Source { records: [Record!]!, last: Int! } type Record { id: Int! }",
      objects: {
        Query: { plans: { source: () => new Source() } },
        Source: {
          plans: {
            records: ($source: Source) => $source.records.items(),
            last: ($source: Source) => $source.records.get("last"),
          },
        },
      },
    });
    const result = await grafast({
      schema,
      source: "{ source { records @stream { id } ... @defer { last } } }",
    });
    assert.ok(Symbol.asyncIterator in result);
    for await (const packet of result) {
      assert.equal(packet.errors, undefined);
      if (!("incremental" in packet)) continue;
      for (const entry of packet.incremental ?? []) {
        assert.equal(entry.errors, undefined);
        if (entry.items !== undefined) {
          for (const item of entry.items)
            assert.equal((item as { id: number }).id, ++delivered);
          if (delivered % (total / 2) === 0) {
            await nextTurn();
            // V8 performs a full GC before counting instances of this test's class.
            liveCounts.push(queryObjects(RecordItem, { format: "count" }));
          }
        }
      }
    }
    assert.equal(delivered, total);
    assert.equal(boundaryReads, 1);
    assert.equal(liveCounts.length, 2);
    // Allow the batch just delivered and the next source page to coexist.
    assert.ok(
      Math.max(...liveCounts) <= 2 * pageSize,
      `Retained source items: ${liveCounts}`,
    );
  }
});
