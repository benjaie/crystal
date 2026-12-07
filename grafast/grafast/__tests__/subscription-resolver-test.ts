/* eslint-disable graphile-export/exhaustive-deps, graphile-export/export-methods, graphile-export/export-plans, graphile-export/export-instances, graphile-export/export-subclasses, graphile-export/no-nested */
import { setImmediate as nextTurn } from "node:timers/promises";

import { IncrementalResult } from "@localrepo/test-helpers";
import { expect } from "chai";
import { resolvePreset } from "graphile-config";
import { it } from "mocha";

import type { AsyncExecutionResult } from "../dist/index.js";
import { constant, grafast, makeGrafastSchema } from "../dist/index.js";

const resolvedPreset = resolvePreset({});
const requestContext = {};

interface SubscriptionOptions {
  resolve?: (value: number) => any;
  subscribe?: () => AsyncIterable<number>;
}

const makeSchema = ({
  resolve: resolveImpl,
  subscribe: subscribeImpl,
}: SubscriptionOptions = {}) =>
  makeGrafastSchema({
    typeDefs: /* GraphQL */ `
      type Query {
        dummy: Boolean!
      }

      type Subscription {
        counter: Int
      }
    `,
    objects: {
      Query: {
        plans: {
          dummy() {
            return constant(true);
          },
        },
      },
      Subscription: {
        plans: {
          counter: {
            subscribe() {
              if (subscribeImpl) {
                return subscribeImpl();
              }
              async function* ticker() {
                yield 1;
                yield 2;
                yield 3;
              }
              return ticker();
            },
            resolve(value: number) {
              if (resolveImpl) {
                return resolveImpl(value);
              }
              return value + 100;
            },
          },
        },
      },
    },
  });

it("subscriptions apply the field resolver to each payload", async () => {
  const source = /* GraphQL */ `
    subscription {
      counter
    }
  `;

  const stream = (await grafast({
    schema: makeSchema(),
    source,
    resolvedPreset,
    requestContext,
  })) as AsyncGenerator<AsyncExecutionResult>;

  const payloads: AsyncExecutionResult[] = [];
  for await (const payload of stream) {
    payloads.push(payload);
  }

  const counters = payloads
    .map((payload) => (payload.data as any)?.counter)
    .filter((value): value is number => typeof value === "number");

  expect(counters).to.deep.equal([101, 102, 103]);
});

it("subscriptions surface resolver errors", async () => {
  const source = /* GraphQL */ `
    subscription {
      counter
    }
  `;

  const stream = (await grafast({
    schema: makeSchema({
      resolve(value) {
        if (value === 2) {
          throw new Error("resolver exploded");
        }
        return value + 100;
      },
    }),
    source,
    resolvedPreset,
    requestContext,
  })) as AsyncGenerator<AsyncExecutionResult>;

  const payloads: AsyncExecutionResult[] = [];
  for await (const payload of stream) {
    payloads.push(payload);
  }

  expect((payloads[0].data as any)?.counter).to.equal(101);
  expect(payloads[0].errors).not.to.exist;
  expect((payloads[1].data as any)?.counter).to.equal(null);
  expect(payloads[1].errors).to.exist;
  expect(payloads[1].errors![0].message).to.equal("resolver exploded");
  expect(payloads[1].errors![0].path).to.deep.equal(["counter"]);
  expect((payloads[2].data as any)?.counter).to.equal(103);
  expect(payloads[2].errors).not.to.exist;
});

it("subscriptions surface rejected yields as errors", async () => {
  const source = /* GraphQL */ `
    subscription {
      counter
    }
  `;

  let done = false;
  const stream = (await grafast({
    schema: makeSchema({
      subscribe() {
        async function* ticker() {
          try {
            yield 1;
            yield Promise.reject(new Error("async rejection"));
            yield 3;
          } finally {
            done = true;
          }
        }
        return ticker();
      },
    }),
    source,
    resolvedPreset,
    requestContext,
  })) as AsyncGenerator<AsyncExecutionResult>;

  const payloads: AsyncExecutionResult[] = [];
  let error: Error | undefined;
  try {
    for await (const payload of stream) {
      payloads.push(payload);
    }
  } catch (e) {
    error = e;
  }
  expect(payloads).to.have.length(1);
  expect((payloads[0].data as any)?.counter).to.equal(101);
  expect(error).to.exist;
  expect(error!.message).to.equal("async rejection");
  expect((error as any).path).to.not.exist;
  expect(done).to.equal(true);
});

it("finishes a streamed event's last nested defer before pulling or executing the next event", async () => {
  const waiting = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const activity: string[] = [];
  const schema = makeGrafastSchema({
    enableDeferStream: true,
    typeDefs: `
      type Query { dummy: Boolean }
      type Subscription { event: Payload! }
      type Payload { items: [Item!]! }
      type Item { id: Int!, detail: Int! }
    `,
    objects: {
      Subscription: {
        plans: {
          event: {
            async *subscribe() {
              for (const id of [1, 2]) {
                activity.push(`pull ${id}`);
                yield id;
              }
            },
            resolve(id: number) {
              activity.push(`execute ${id}`);
              return { items: [{ id: id * 10 }, { id: id * 10 + 1 }] };
            },
          },
        },
      },
      Item: {
        plans: {
          detail: {
            async resolve({ id }: { id: number }) {
              if (id === 11) {
                waiting.resolve();
                await release.promise;
                activity.push("finished 11");
              }
              return id + 100;
            },
          },
        },
      },
    },
  });
  const response = await grafast({
    schema,
    source: `subscription {
    event { items @stream(initialCount: 1) { id ... @defer { detail } } }
  }`,
  });
  if (!(Symbol.asyncIterator in response))
    throw new Error("Expected subscription");
  const results: unknown[] = [];
  const consume = (async () => {
    let event = new IncrementalResult();
    for await (const packet of response) {
      event.apply(packet);
      if ("hasNext" in packet && packet.hasNext === false) {
        event.assertComplete();
        expect(event.errors).to.deep.equal([]);
        results.push(event.data);
        event = new IncrementalResult();
      }
    }
  })();
  try {
    await Promise.race([waiting.promise, consume]);
    await nextTurn();
    expect(activity).to.deep.equal(["pull 1", "execute 1"]);
  } finally {
    release.resolve();
    await consume;
  }
  expect(activity).to.deep.equal([
    "pull 1",
    "execute 1",
    "finished 11",
    "pull 2",
    "execute 2",
  ]);
  expect(results).to.deep.equal(
    [1, 2].map((n) => ({
      event: {
        items: [n * 10, n * 10 + 1].map((id) => ({ id, detail: id + 100 })),
      },
    })),
  );
});
