/* eslint-disable graphile-export/exhaustive-deps, graphile-export/export-methods, graphile-export/export-plans, graphile-export/export-instances, graphile-export/export-subclasses, graphile-export/no-nested */
import { rejects } from "node:assert/strict";
import { setImmediate as nextTurn } from "node:timers/promises";

import { IncrementalResult } from "@localrepo/test-helpers";
import { expect } from "chai";
import { resolvePreset } from "graphile-config";
import { parse } from "graphql";
import { it } from "mocha";

import type { AsyncExecutionResult } from "../dist/index.js";
import {
  constant,
  execute,
  grafast,
  listen,
  makeGrafastSchema,
  Step,
} from "../dist/index.js";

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

it("preserves the subscription event source when its step is replaced", async () => {
  const topics: string[] = [];
  class Subscribe extends Step {
    optimize() {
      return listen<{ counter: number }, "counter", Step<number>>(
        {
          async *subscribe(topic: string) {
            topics.push(topic);
            yield 3;
            yield 5;
          },
        },
        "counter",
      );
    }
  }
  const schema = makeGrafastSchema({
    typeDefs:
      "type Query { dummy: Boolean } type Subscription { counter: Int }",
    objects: {
      Subscription: {
        plans: {
          counter: {
            subscribePlan: () => new Subscribe(),
            plan: ($event) => $event,
          },
        },
      },
    },
  });
  const result = await grafast({ schema, source: "subscription { counter }" });
  if (!(Symbol.asyncIterator in result))
    throw new Error("Expected subscription");
  const values = [];
  for await (const packet of result) {
    expect(packet.errors).to.equal(undefined);
    values.push(packet.data?.counter);
  }
  expect(topics).to.deep.equal(["counter"]);
  expect(values).to.deep.equal([3, 5]);
});

async function subscribeToSource(source: AsyncIterator<number>) {
  return (await grafast({
    schema: makeSchema({
      subscribe: () => ({ [Symbol.asyncIterator]: () => source }),
    }),
    source: "subscription { counter }",
  })) as AsyncGenerator<AsyncExecutionResult, void>;
}

it("leaves an exhausted subscription source closed", async () => {
  let returns = 0;
  const stream = await subscribeToSource({
    next: async () => ({ done: true, value: undefined }),
    return: async () => {
      returns++;
      return { done: true, value: undefined };
    },
  });
  expect((await stream.next()).done).to.equal(true);
  expect(returns).to.equal(0);
});

for (const method of ["return", "throw"] as const) {
  it(`calls source.return() once when the client calls ${method}() during a read`, async () => {
    const pending = Promise.withResolvers<IteratorResult<number>>();
    let returns = 0;
    const stream = await subscribeToSource({
      next: () => pending.promise,
      return: async () => {
        returns++;
        pending.resolve({ done: true, value: undefined });
        return { done: true, value: undefined };
      },
    });
    const read = stream.next();
    if (method === "return") {
      await stream.return();
      expect((await read).done).to.equal(true);
    } else {
      const error = new Error("client stopped");
      await Promise.all([
        rejects(read, error),
        rejects(stream.throw(error), error),
      ]);
    }
    expect(returns).to.equal(1);
  });
}

it("forwards a client error to source.throw() when available", async () => {
  const pending = Promise.withResolvers<IteratorResult<number>>();
  const calls: unknown[] = [];
  const stream = await subscribeToSource({
    next: () => pending.promise,
    async throw(error) {
      calls.push(error);
      pending.resolve({ done: true, value: undefined });
      return { done: true, value: undefined };
    },
    async return() {
      calls.push("return");
      return { done: true, value: undefined };
    },
  });
  const error = new Error("client stopped");
  await rejects(stream.throw(error), error);
  expect(calls).to.deep.equal([error]);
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
  // Exercise event execution independently of subscription validation rules.
  const response = await execute({
    schema,
    document: parse(`subscription {
      event { items @stream(initialCount: 1) { id ... @defer { detail } } }
    }`),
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
