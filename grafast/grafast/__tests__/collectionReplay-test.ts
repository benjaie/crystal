import { strict as assert } from "node:assert";
import { setImmediate as nextTurn } from "node:timers/promises";

import { IncrementalResult } from "@localrepo/test-helpers";
import { it } from "mocha";

import {
  CollectionExecution,
  CollectionScope,
} from "../dist/engine/CollectionExecution.js";
import type { CollectionReader } from "../dist/engine/CollectionReader.js";
import type { MaterializableCollectionSpec } from "../dist/index.js";
import {
  constant,
  grafast,
  makeGrafastSchema,
  MaterializableCollectionStep,
  Step,
} from "../dist/index.js";

function readBatch<T>(reader: CollectionReader<T>) {
  const ready = reader.waitForBatch();
  return ready === undefined
    ? reader.nextBatch()
    : ready.then(() => reader.nextBatch());
}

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

for (const deferred of [false, true]) {
  it(`drives a single traversal from nested streams in the ${deferred ? "deferred prefix" : "stream tail"}`, async () => {
    const reads: number[] = [];
    let destroyed = 0;
    class Members extends MaterializableCollectionStep<number> {
      execute(): MaterializableCollectionSpec<number> {
        let index = 0;
        const next = () => {
          reads.push(++index);
          return {
            results: [[index]],
            next: index === 3 ? (false as const) : next,
          };
        };
        return {
          onPrepare({ mode }) {
            assert.equal(mode, "streamWithReplay");
          },
          getFirstPage({ requiredPrefixLength }) {
            reads.push(0);
            index = requiredPrefixLength;
            return { results: [index === 0 ? [] : [1]], next };
          },
          onDestroy() {
            destroyed++;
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
      for await (const packet of result) composed.apply(packet);
      composed.assertComplete();
      assert.deepEqual(composed.errors, []);
      const members = [1, 2, 3].map((id) => ({ id }));
      const teammates = members.map(({ id }) => ({ id, teammates: members }));
      assert.deepEqual(composed.data, {
        members: members.map(({ id }) => ({ id, teammates })),
      });
      assert.deepEqual(reads, deferred ? [0, 2, 3] : [0, 1, 2, 3]);
      assert.equal(destroyed, 1);
    } finally {
      await result.return(undefined);
    }
  });
}

it("finishes mutually nested streams sharing the same 2 source traversals", async () => {
  const reads = new Map<string, string[]>();
  class Labels extends MaterializableCollectionStep<string> {
    private readonly name: string;
    constructor(name: string) {
      super();
      this.name = name;
    }
    execute(): MaterializableCollectionSpec<string> {
      const events: string[] = [];
      assert.ok(!reads.has(this.name));
      reads.set(this.name, events);
      const name = this.name;
      let index = 0;
      const next = () => {
        const item = name + ++index;
        events.push(item);
        return {
          results: [[item]],
          next: index === 2 ? (false as const) : next,
        };
      };
      return {
        onPrepare({ mode }) {
          assert.equal(mode, "streamWithReplay");
        },
        getFirstPage() {
          events.push("prefix");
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
  for await (const packet of result) composed.apply(packet);
  composed.assertComplete();
  assert.deepEqual(composed.errors, []);
  const teams = [{ id: "t1" }, { id: "t2" }];
  const people = [{ id: "p1" }, { id: "p2" }];
  assert.deepEqual(composed.data.directory, {
    teams: teams.map(({ id }) => ({ id, people })),
    people: people.map(({ id }) => ({ id, teams })),
  });
  assert.deepEqual(reads.get("t"), ["prefix", "t1", "t2"]);
  assert.deepEqual(reads.get("p"), ["prefix", "p1", "p2"]);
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
    assert.deepEqual(readBatch(a), [[1]]);
    const b = execution.openReader(scope);
    assert.deepEqual(b.take(0), [[]]);
    b.claim!();
    const pending = readBatch(a);
    assert.ok(pending instanceof Promise);
    assert.deepEqual(readBatch(b), [[1]]);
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

it("waits for both active replay targets between item batches within a source page", async () => {
  const scope = new CollectionScope();
  const controller = new AbortController();
  const values = Array.from({ length: 2001 }, (_, i) => i);
  const source = new CollectionExecution(
    {
      getFirstPage: () => ({
        results: [[]],
        next: () => ({ results: [values], next: false }),
      }),
    },
    1,
    controller.signal,
    { mode: "streamWithReplay", maxPrefixLength: 0, dataKeys: new Map() },
    [1, 2],
    scope,
    2,
  );
  const first = source.openReader(scope);
  const delayed = source.openReader(scope);
  try {
    for (const reader of [first, delayed]) {
      assert.deepEqual(reader.take(0), [[]]);
      reader.claim!();
    }
    const initial = await Promise.all([readBatch(first), readBatch(delayed)]);
    assert.deepEqual(initial, [
      [values.slice(0, 1000)],
      [values.slice(0, 1000)],
    ]);
    const ready = readBatch(first);
    assert.ok(
      ready instanceof Promise,
      "the sibling is still projecting its first 1000 items",
    );
    const second = await Promise.all([ready, readBatch(delayed)]);
    assert.deepEqual(second, [
      [values.slice(1000, 2000)],
      [values.slice(1000, 2000)],
    ]);
    const last = await Promise.all([readBatch(first), readBatch(delayed)]);
    assert.deepEqual(last, [[[2000]], [[2000]]]);
  } finally {
    controller.abort();
    scope.finish();
  }
});

it("lets a short prefix catch up while its sibling waits for the continuation", async () => {
  const scope = new CollectionScope();
  const controller = new AbortController();
  const prefix = Array.from({ length: 1001 }, (_, i) => i);
  let calls = 0;
  const source = new CollectionExecution(
    {
      getFirstPage: () => ({
        results: [prefix],
        next() {
          calls++;
          return { results: [[1001]], next: false };
        },
      }),
    },
    1,
    controller.signal,
    { mode: "streamWithReplay", maxPrefixLength: 1001, dataKeys: new Map() },
    [1, 2],
    scope,
    2,
  );
  const a = source.openReader(scope);
  const b = source.openReader(scope);
  try {
    assert.deepEqual(a.take(1001), [prefix]);
    assert.deepEqual(b.take(0), [[]]);
    a.claim!();
    b.claim!();
    const tail = readBatch(a);
    assert.ok(tail instanceof Promise);
    assert.deepEqual(await readBatch(b), [prefix.slice(0, 1000)]);
    assert.deepEqual(await readBatch(b), [[1000]]);
    assert.equal(calls, 0);
    assert.deepEqual(await Promise.all([tail, readBatch(b)]), [
      [[1001]],
      [[1001]],
    ]);
    assert.equal(calls, 1);
  } finally {
    controller.abort();
    scope.finish();
  }
});
