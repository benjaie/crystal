import * as graphql from "graphql";
import type { ExecutionResult } from "graphql/execution/execute.js";
import { isAsyncIterable, isIterable } from "iterall";

import type { Bucket, RequestTools } from "./bucket.ts";
import {
  $$contextPlanCache,
  $$eventEmitter,
  $$extensions,
  FLAG_ERROR,
  FLAG_NULL,
  NO_FLAGS,
} from "./constants.ts";
import { isDev } from "./dev.ts";
import type {
  CollectionExecution,
  CollectionScope,
} from "./engine/CollectionExecution.ts";
import {
  batchExecutionValue,
  executeBucket,
  newBucket,
  unaryExecutionValue,
} from "./engine/executeBucket.ts";
import type {
  OutputPlanContext,
  PayloadRoot,
  SubsequentPayloadSpec,
  SubsequentStreamSpec,
} from "./engine/executeOutputPlan.ts";
import { executeOutputPlan } from "./engine/executeOutputPlan.ts";
import type { OperationPlan } from "./engine/OperationPlan.ts";
import { POLYMORPHIC_ROOT_PATH } from "./engine/OperationPlan.ts";
import type { OutputPlan } from "./engine/OutputPlan.ts";
import {
  coerceError,
  getChildBucketAndIndex,
  getDirectLayerPlanChild,
  nonNullError,
} from "./engine/OutputPlan.ts";
import { isFlaggedValue, SafeError } from "./error.ts";
import type {
  AsyncExecutionResult,
  CompletedResult,
  IncrementalResult,
  PendingResult,
} from "./incrementalResult.ts";
import type {
  ErrorBehavior,
  GrafastInternalExecutionArgs,
  GrafastTimeouts,
  JSONValue,
  PromiseOrDirect,
} from "./interfaces.ts";
import { _plan } from "./plan.ts";
import { timeSource } from "./timeSource.ts";
import {
  abortable,
  asyncIteratorWithCleanup,
  consume,
  isPromiseLike,
} from "./utils.ts";

const { GraphQLError } = graphql;

export interface GrafastOperationOptions {
  /**
   * A list of 'explain' types that should be included in `extensions.explain`.
   *
   * - `plan` will cause the plan JSON to be included
   * - other values are dependent on the plugins in play
   *
   * If set to `true` then all possible explain types will be exposed.
   */
  explain?: boolean | string[];

  /**
   * If true, the result will be returned as a string rather than an object -
   * this is an optimization for returning the data over a network socket or
   * similar.
   */
  outputDataAsString?: boolean;

  timeouts?: GrafastTimeouts;

  /**
   * How many planning layers deep do we allow? Should be handled by validation.
   *
   * A planning layer can happen due to:
   *
   * - A nested selection set
   * - Planning a field return type
   * - A list position
   * - A polymorphic type
   * - A deferred/streamed response
   *
   * These reasons may each cause 1, 2 or 3 planning layers to be added, so this
   * limit should be set quite high - e.g. 6x the selection set depth.
   */
  maxPlanningDepth?: number;
}

function noop() {}

function streamForSpec(spec: SubsequentStreamSpec) {
  return spec.continuation.delivery;
}

function processRoot(
  // errors should already have been handled, and this ctx isn't suitable to be reused.
  ctx: Omit<OutputPlanContext, "errors">,
  iterator: ResultIterator,
  outputDataAsString: boolean,
): PromiseOrDirect<void> {
  const { streams, queue } = ctx.root;

  if (isDev) {
    // Cannot add to streams/queue now - we're finished. The streams/queue
    // get their own new roots where addition streams/queue can be added.
    Object.freeze(streams);
    Object.freeze(queue);
  }

  if (streams.length === 0 && queue.length === 0) return;
  const promises = new Set<PromiseLike<void>>();
  if (streams.length > 0) {
    for (const group of Map.groupBy(streams, streamForSpec).values()) {
      promises.add(
        processStream(ctx.requestContext, iterator, group, outputDataAsString),
      );
    }
  }
  for (const deferred of queue) {
    promises.add(
      processDeferred(
        ctx.requestContext,
        iterator,
        deferred,
        outputDataAsString,
      ),
    );
  }

  if (promises.size === 1) return promises.values().next().value;
  if (promises.size > 1) {
    return Promise.all(promises).then(noop);
  }
}

const finalize = (
  scope: CollectionScope,
  data: JSONValue | null | undefined,
  ctx: OutputPlanContext,
  extensions: any,
): ExecutionResult | AsyncGenerator<AsyncExecutionResult, void, void> => {
  if (ctx.root.streams.length > 0 || ctx.root.queue.length > 0) {
    // Return an async iterator
    const iterator = newIterator<AsyncExecutionResult>(noop);
    const publisher = new IncrementalPublisher(iterator);
    const payload = Object.create(null);
    if (data !== undefined) payload.data = data;
    if (ctx.root.errors.length > 0) payload.errors = ctx.root.errors;
    if (extensions != null) payload.extensions = extensions;
    payload.pending = publisher.announce(ctx.root);
    scope.finish();
    payload.hasNext = true;
    iterator.push(payload);
    const work = processRoot(ctx, publisher, false);
    if (isPromiseLike(work)) {
      work.then(
        () => iterator.finish(),
        (error) => consume(iterator.throw(error)),
      );
    } else {
      iterator.finish();
    }
    return iterator;
  } else {
    scope.finish();
    const result = Object.create(null);
    if (data !== undefined) {
      result.data = data;
    }
    const errors = ctx.root.errors;
    if (errors.length > 0) {
      result.errors = errors;
    }
    if (extensions !== undefined) {
      result.extensions = extensions;
    }
    return result;
  }
};

function outputBucket(
  outputPlan: OutputPlan,
  rootBucket: Bucket,
  rootBucketIndex: number,
  requestContext: RequestTools,
  path: readonly (string | number)[],
  variables: { [key: string]: any },
  asString: boolean,
): [ctx: OutputPlanContext, result: JSONValue | null] /*PromiseOrDirect<
  ExecutionResult | AsyncGenerator<AsyncExecutionResult, void, void>
>*/ {
  const root: PayloadRoot = {
    errorBehavior: requestContext.args.onError ?? "PROPAGATE",
    errors: [],
    queue: [],
    streams: [],
    variables,
  };
  const ctx: OutputPlanContext = {
    requestContext,
    root,
    path,
  };
  let childBucket;
  let childBucketIndex;
  if (outputPlan.layerPlan === rootBucket.layerPlan) {
    childBucket = rootBucket;
    childBucketIndex = rootBucketIndex;
  } else {
    const c = getChildBucketAndIndex(
      outputPlan.layerPlan,
      null,
      rootBucket,
      rootBucketIndex,
      null,
    );
    if (!c) {
      throw new Error(
        `GrafastInternalError<8bbf56c1-8e2a-4ee9-b5fc-724fd0ee222b>: could not find relevant bucket for output plan ${outputPlan} from ${rootBucket}[${rootBucketIndex}]`,
      );
    }
    [childBucket, childBucketIndex] = c;
  }
  try {
    const result = executeOutputPlan(
      ctx,
      outputPlan,
      childBucket,
      childBucketIndex,
      asString,
    );
    return [ctx, result ?? null];
  } catch (e) {
    const error = coerceError(e, outputPlan.locationDetails, path);
    ctx.root.errors.push(error);
    ctx.root.streams.length = 0;
    ctx.root.queue.length = 0;
    return [ctx, null];
  }
}

class RequestAbortController {
  private controller: AbortController | null = null;
  private aborted = false;
  private reason: unknown = undefined;

  get signal(): AbortSignal {
    let controller = this.controller;
    if (controller === null) {
      controller = this.controller = new AbortController();
      if (this.aborted) {
        controller.abort(this.reason);
      }
    }
    return controller.signal;
  }

  abort(reason?: unknown): void {
    if (!this.aborted) {
      this.aborted = true;
      this.reason = reason;
      this.controller?.abort(reason);
    }
  }
}

class ExecutionRequestTools implements RequestTools {
  remainingStreamRows: number;
  readonly args: GrafastInternalExecutionArgs;
  readonly variableValues: RequestTools["variableValues"];
  readonly onError: ErrorBehavior;
  readonly startTime: number;
  readonly stopTime: number | null;
  readonly eventEmitter: RequestTools["eventEmitter"];
  private readonly combinedSignal: AbortSignal | undefined;
  private readonly abortController: RequestAbortController;

  constructor(
    args: GrafastInternalExecutionArgs,
    variableValues: RequestTools["variableValues"],
    rowLimit: number,
    onError: ErrorBehavior,
    startTime: number,
    stopTime: number | null,
    abortController: RequestAbortController,
  ) {
    this.args = args;
    this.variableValues = variableValues;
    this.remainingStreamRows = rowLimit;
    this.onError = onError;
    this.startTime = startTime;
    this.stopTime = stopTime;
    this.eventEmitter = args[$$eventEmitter];
    this.abortController = abortController;
    this.combinedSignal =
      args.abortSignal == null
        ? undefined
        : AbortSignal.any([args.abortSignal, abortController.signal]);
  }

  retainStreamRows(count: number) {
    this.remainingStreamRows -= count;
    if (this.remainingStreamRows < 0) {
      throw new SafeError("Materialized stream row limit exceeded");
    }
  }

  // Keep the getter shared across requests so request tools use fast properties.
  get abortSignal(): AbortSignal {
    return this.combinedSignal ?? this.abortController.signal;
  }
}

/** @internal */
function executePreemptive(
  args: GrafastInternalExecutionArgs,
  operationPlan: OperationPlan,
  variableValues: any,
  onError: ErrorBehavior,
  outputDataAsString: boolean,
  executionTimeout: number | null,
  requestAbortController: RequestAbortController,
): PromiseOrDirect<
  ExecutionResult | AsyncGenerator<AsyncExecutionResult, void, void>
> {
  const rootBucketIndex = 0;
  const size = 1;

  const polymorphicPathList = [POLYMORPHIC_ROOT_PATH];

  const store: Bucket["store"] = new Map();
  store.set(
    operationPlan.variableValuesStep.id,
    unaryExecutionValue(variableValues),
  );
  store.set(
    operationPlan.contextStep.id,
    unaryExecutionValue(args.contextValue),
  );
  store.set(
    operationPlan.rootValueStep.id,
    unaryExecutionValue(args.rootValue),
  );

  const rootBucket = newBucket(null, {
    layerPlan: operationPlan.rootLayerPlan,
    size,
    store,
    flagUnion: NO_FLAGS,
    polymorphicPathList,
    polymorphicType: null,
  });
  const startTime = timeSource.now();
  const stopTime =
    executionTimeout !== null ? startTime + executionTimeout : null;
  const rowLimit =
    args.resolvedPreset?.grafast?.maxMaterializedStreamRows ?? 100_000;
  if (
    rowLimit !== Infinity &&
    (!Number.isSafeInteger(rowLimit) || rowLimit < 0)
  ) {
    throw new Error(
      "maxMaterializedStreamRows must be a non-negative safe integer or Infinity",
    );
  }
  const requestContext = new ExecutionRequestTools(
    args,
    variableValues,
    rowLimit,
    onError,
    startTime,
    stopTime,
    requestAbortController,
  );

  const bucketPromise = executeBucket(rootBucket, requestContext);

  const subscriptionLayerPlan = rootBucket.layerPlan.children.find(
    (c) => c.reason.type === "subscription",
  );

  function executeStreamPayload(
    payload: any,
    index: number,
  ): PromiseOrDirect<ExecutionResult | AsyncGenerator<AsyncExecutionResult>> {
    const layerPlan = subscriptionLayerPlan!;
    const { rootStep } = layerPlan;
    // PERF: we could consider batching this.
    const store: Bucket["store"] = new Map();
    const ZERO = 0;

    for (const depId of layerPlan.copyStepIds) {
      const executionVal = rootBucket.store.get(depId)!;
      // Normally this would need scaling, but not this time since we know it only represents a single entry
      store.set(depId, executionVal);
    }

    const rootExecutionValue = rootStep!._isUnary
      ? unaryExecutionValue(payload)
      : batchExecutionValue([payload]);
    store.set(rootStep!.id, rootExecutionValue);

    const subscriptionBucket = newBucket(
      rootBucket,
      {
        layerPlan,
        store,
        flagUnion: rootBucket.flagUnion,
        polymorphicPathList: [POLYMORPHIC_ROOT_PATH],
        polymorphicType: null,
        size: 1, //store.size
      },
      true,
    );
    const bucketPromise = executeBucket(subscriptionBucket, requestContext);
    function outputStreamBucket() {
      // NOTE: this is the root output plan for a subscription operation.
      const [ctx, result] = outputBucket(
        operationPlan.rootOutputPlan,
        subscriptionBucket,
        ZERO,
        requestContext,
        [],
        rootBucket.store
          .get(operationPlan.variableValuesStep.id)!
          .at(rootBucketIndex),
        outputDataAsString,
      );
      return finalize(
        subscriptionBucket.sharedState.collectionScope,
        result,
        ctx,
        index === 0 ? (args[$$extensions] ?? undefined) : undefined,
      );
    }
    if (isPromiseLike(bucketPromise)) {
      return bucketPromise.then(outputStreamBucket);
    } else {
      return outputStreamBucket();
    }
  }

  function output() {
    // Later we'll need to loop

    // If it's a subscription we need to use the stream
    const bucketRootEValue =
      rootBucket.layerPlan.rootStep != null &&
      rootBucket.layerPlan.rootStep.id != null
        ? rootBucket.store.get(rootBucket.layerPlan.rootStep.id)!
        : null;
    const bucketRootValue = bucketRootEValue?.at(rootBucketIndex);
    const bucketRootFlags =
      bucketRootEValue?._flagsAt(rootBucketIndex) ?? NO_FLAGS;
    if (bucketRootFlags & FLAG_ERROR) {
      // Something major went wrong!
      const errors = [
        new GraphQLError(bucketRootValue.message, {
          nodes: operationPlan.rootOutputPlan.locationDetails.node,
          source: undefined,
          positions: null,
          path: null,
          originalError: bucketRootValue,
          extensions: null,
        }),
      ];
      const payload = Object.create(null) as ExecutionResult;
      payload.errors = errors;
      const extensions = bucketRootValue[$$extensions];
      if (extensions != null) {
        payload.extensions = extensions;
      }
      return payload;
    }

    // NOTE: this is where we determine whether to stream or not
    if (
      bucketRootValue != null &&
      subscriptionLayerPlan != null &&
      (isAsyncIterable(bucketRootValue) || isIterable(bucketRootValue))
    ) {
      const stream = isAsyncIterable(bucketRootValue)
        ? bucketRootValue[Symbol.asyncIterator]()
        : bucketRootValue[Symbol.iterator]();
      const requestAbortSignal = requestContext.abortSignal;
      const iteratorAbortController = new AbortController();
      const abortIteratorWhenRequestAborts = () =>
        iteratorAbortController.abort();
      requestAbortSignal.addEventListener(
        "abort",
        abortIteratorWhenRequestAborts,
        { once: true },
      );
      const iteratorAbortSignal = iteratorAbortController.signal;
      const iterator = newIterator((e) => {
        iteratorAbortController.abort();
        requestAbortSignal.removeEventListener(
          "abort",
          abortIteratorWhenRequestAborts,
        );
        if (e != null) {
          try {
            consume(stream.throw?.(e));
          } catch {
            /*noop*/
          }
        } else {
          try {
            consume(stream.return?.());
          } catch {
            /*noop*/
          }
        }
      });
      (async () => {
        let i = 0;
        while (await iterator.ready()) {
          const next = await abortable(
            iteratorAbortSignal,
            undefined,
            stream.next(),
          );
          if (next === undefined) {
            consume(stream.return?.());
            break;
          }
          if (next.done) {
            // Stream already exited
            break;
          }
          const payload = await abortable(
            iteratorAbortSignal,
            undefined,
            executeStreamPayload(next.value, i),
          );
          if (payload === undefined) {
            break;
          }
          if (isAsyncIterable(payload)) {
            const payloadIterator = payload[Symbol.asyncIterator]();
            while (true) {
              if (!(await iterator.ready())) {
                await payloadIterator.return?.(undefined);
                break;
              }
              const next = await abortable(
                iteratorAbortSignal,
                undefined,
                payloadIterator.next(),
              );
              if (next === undefined) {
                consume(payloadIterator.return?.(undefined));
                break;
              }
              if (next.done) {
                // Iterator already exited
                break;
              }
              iterator.push(next.value);
            }
          } else {
            iterator.push(payload);
          }
          i++;
        }
      })()
        .then(
          () => iterator.finish(),
          (e) => iterator.throw(e),
        )
        .then(null, noop);
      return iterator;
    }

    // NOTE: this is the root output plan of a query/mutation operation
    const [ctx, result] = outputBucket(
      operationPlan.rootOutputPlan,
      rootBucket,
      rootBucketIndex,
      requestContext,
      [],
      rootBucket.store.get(operationPlan.variableValuesStep.id)!.at(0),
      outputDataAsString,
    );
    return finalize(
      rootBucket.sharedState.collectionScope,
      result,
      ctx,
      args[$$extensions],
    );
  }

  if (isPromiseLike(bucketPromise)) {
    return bucketPromise.then(output);
  } else {
    return output();
  }
}

/**
 * @internal
 */
export function grafastPrepare(
  args: GrafastInternalExecutionArgs,
): PromiseOrDirect<
  ExecutionResult | AsyncGenerator<AsyncExecutionResult, void, void>
> {
  const externalSignal = args.abortSignal;
  externalSignal?.throwIfAborted();
  const planResult = _plan(args);
  if (planResult.errors != null) {
    const { errors } = planResult;
    return { errors };
  }
  const { operationPlan, variableValues, onError } = planResult;

  if (
    args.explain === true ||
    (args.explain && args.explain.includes("plan"))
  ) {
    // Only build the plan once
    if (operationPlan[$$contextPlanCache] == null) {
      operationPlan[$$contextPlanCache] = operationPlan.generatePlanJSON();
    }
    args[$$extensions]?.explain?.operations.push({
      type: "plan",
      title: "Plan",
      plan: operationPlan[$$contextPlanCache],
    });
  }

  const executionTimeout = args.timeouts?.execution ?? null;
  const abortController = new RequestAbortController();
  try {
    const result = executePreemptive(
      args,
      operationPlan,
      variableValues,
      onError,
      args.outputDataAsString ?? false,
      executionTimeout,
      abortController,
    );
    if (isPromiseLike(result)) {
      const completion = result.then(
        (v) => handleMaybeIterator(abortController, v, externalSignal),
        (e) => {
          abortController.abort(e);
          throw e;
        },
      );
      if (externalSignal == null) return completion;
      return Promise.resolve(
        abortable(externalSignal, undefined, completion),
      ).then((value) => {
        if (value === undefined) throw externalSignal.reason;
        return value;
      });
    } else {
      return handleMaybeIterator(abortController, result, externalSignal);
    }
  } catch (e) {
    abortController.abort(e);
    throw e;
  }
}

interface PushableAsyncGenerator<T> extends AsyncGenerator<T, void, undefined> {
  push(v: T): void;
  ready(): PromiseOrDirect<boolean>;
  finish(): void;
}

type ResultIterator = IncrementalPublisher;

type IncrementalSpec = SubsequentPayloadSpec | SubsequentStreamSpec;
function isStreamSpec(spec: IncrementalSpec): spec is SubsequentStreamSpec {
  return "continuation" in spec;
}

class IncrementalPublisher {
  private nextId = 0;
  private pendingCount = 0;
  private readonly holdings = new Map<string, CollectionExecution[]>();
  private readonly ids = new WeakMap<IncrementalSpec, string>();
  readonly iterator: PushableAsyncGenerator<AsyncExecutionResult>;

  constructor(iterator: PushableAsyncGenerator<AsyncExecutionResult>) {
    this.iterator = iterator;
  }

  announce(root: Pick<PayloadRoot, "streams" | "queue">): PendingResult[] {
    const pending: PendingResult[] = [];
    for (const specs of [root.streams, root.queue]) {
      for (const spec of specs) {
        const id = String(this.nextId++);
        this.ids.set(spec, id);
        const layer = isStreamSpec(spec)
          ? getDirectLayerPlanChild(
              spec.bucket.layerPlan,
              spec.outputPlan.layerPlan,
            )
          : spec.outputPlan.layerPlan;
        if (isStreamSpec(spec)) {
          spec.continuation.delivery.claim?.();
        }
        for (const stepId of layer.collectionCopyIds) {
          const ev = spec.bucket.store.get(stepId);
          if (ev === undefined || ev._flagsAt(spec.bucketIndex) !== NO_FLAGS)
            continue;
          const source: CollectionExecution = ev.at(spec.bucketIndex).execution;
          source.retain();
          const held = this.holdings.get(id);
          if (held === undefined) this.holdings.set(id, [source]);
          else held.push(source);
        }
        pending.push(
          spec.label == null
            ? { id, path: spec.path }
            : { id, path: spec.path, label: spec.label },
        );
      }
    }
    this.pendingCount += pending.length;
    return pending;
  }

  id(spec: IncrementalSpec) {
    return this.ids.get(spec)!;
  }

  complete(
    spec: IncrementalSpec,
    errors?: readonly graphql.GraphQLError[],
  ): CompletedResult {
    const id = this.id(spec);
    this.ids.delete(spec);
    return errors?.length ? { id, errors } : { id };
  }

  publish(
    pending: PendingResult[],
    incremental: IncrementalResult[],
    completed: CompletedResult[],
  ) {
    if (pending.length + incremental.length + completed.length === 0) return;
    // Completions belong to this envelope. Another group can publish while
    // this group is still projecting a later layer in the same batch.
    this.pendingCount -= completed.length;
    const payload = {
      ...(pending.length > 0 ? { pending } : null),
      ...(incremental.length > 0 ? { incremental } : null),
      ...(completed.length > 0 ? { completed } : null),
      hasNext: this.pendingCount > 0,
    };
    for (const { id } of completed) {
      const held = this.holdings.get(id);
      if (held !== undefined) {
        this.holdings.delete(id);
        for (const source of held) source.release();
      }
    }
    this.iterator.push(payload);
  }
}

function newIterator<T = any>(
  abort: (e?: any) => void,
): PushableAsyncGenerator<T> {
  const valueQueue: any[] = [];
  const pullQueue: Array<
    [
      (
        value: IteratorResult<T, any> | PromiseLike<IteratorResult<T, any>>,
      ) => void,
      (reason?: any) => void,
    ]
  > = [];
  let done = false;
  let drained: PromiseWithResolvers<boolean> | null = null;
  let failure: { error: unknown } | null = null;
  return {
    ready() {
      if (done) {
        return false;
      }
      if (valueQueue.length === 0) {
        return true;
      }
      drained ??= Promise.withResolvers<boolean>();
      return drained.promise;
    },
    [Symbol.asyncIterator]() {
      return this;
    },
    async [Symbol.asyncDispose]() {
      await this.return();
    },
    push(v: T | PromiseLike<T>) {
      if (done) {
        // A projection already in flight can finish after the client returns.
        consume(v);
        return;
      }
      const cbs = pullQueue.shift();
      if (cbs !== undefined) {
        if (isPromiseLike(v)) {
          v.then(
            (v) => cbs[0]({ done: false, value: v }),
            (e) => {
              try {
                consume(cbs[1](e));
              } catch (e) {
                // ignore
              }
              this.throw(e).then(null, noop);
            },
          );
        } else {
          cbs[0]({ done: false, value: v });
        }
      } else {
        valueQueue.push(v);
      }
    },
    next() {
      if (valueQueue.length > 0) {
        const next = valueQueue.shift();
        if (valueQueue.length === 0) {
          drained?.resolve(true);
          drained = null;
        }
        return Promise.resolve(next).then((value) => ({
          done: false,
          value,
        }));
      } else if (failure !== null) {
        return Promise.reject(failure.error);
      } else if (done) {
        return Promise.resolve({
          done: true,
          value: undefined,
        });
      } else {
        return new Promise((resolve, reject) => {
          pullQueue.push([resolve, reject]);
        });
      }
    },
    finish() {
      if (!done) {
        done = true;
        drained?.resolve(false);
        abort();
        for (const entry of pullQueue) {
          try {
            entry[0]({ done: true, value: undefined });
          } catch (e) {
            // ignore
          }
        }
        pullQueue.length = 0;
      }
    },
    return() {
      valueQueue.length = 0;
      failure = null;
      this.finish();
      return Promise.resolve({ done: true, value: undefined });
    },
    throw(e) {
      if (!done) {
        done = true;
        drained?.resolve(false);
        valueQueue.length = 0;
        failure = { error: e };
        abort(e);
        for (const entry of pullQueue) {
          try {
            entry[1](e);
          } catch (e) {
            // ignore
          }
        }
        pullQueue.length = 0;
      }
      return Promise.reject(e);
    },
  };
}

async function processStream(
  requestContext: RequestTools,
  publisher: ResultIterator,
  specs: SubsequentStreamSpec[],
  asString: boolean,
): Promise<void> {
  const delivery = specs[0].continuation.delivery;
  const pendingBatches = new Set<Promise<void>>();
  let active = specs;
  try {
    while (active.length > 0 && (await publisher.iterator.ready())) {
      const entries = await abortable(
        requestContext.abortSignal,
        undefined,
        delivery.take(100, true),
      );
      if (entries === undefined || requestContext.abortSignal.aborted) break;
      const scopes: CollectionScope[] = [];
      const completed: CompletedResult[] = [];
      const incremental: IncrementalResult[] = [];
      const nested: PayloadRoot = {
        errorBehavior: specs[0].root.errorBehavior,
        errors: [],
        streams: [],
        queue: [],
        variables: specs[0].root.variables,
      };
      const next: SubsequentStreamSpec[] = [];
      // Each layer executes all its parents' items in a single bucket. Output
      // plans for aliases of the same parent can read the same item positions.
      for (const [parent, bucketSpecs] of Map.groupBy(
        active,
        (spec) => spec.bucket,
      )) {
        const layers = Map.groupBy(bucketSpecs, (spec) =>
          getDirectLayerPlanChild(parent.layerPlan, spec.outputPlan.layerPlan),
        );
        for (const [layer, layerSpecs] of layers) {
          const parentIndexes: number[] = [];
          const values: any[] = [];
          const flags: number[] = [];
          let union = parent.flagUnion;
          const starts = new Map<number, number>();
          for (const spec of layerSpecs) {
            const rows = entries[spec.continuation.index];
            if (!Array.isArray(rows) || starts.has(spec.bucketIndex)) continue;
            starts.set(spec.bucketIndex, values.length);
            for (const row of rows) {
              const flagged =
                row != null && typeof row === "object" && isFlaggedValue(row);
              const value = flagged ? row.value : row;
              const flag =
                (flagged ? row.flags : NO_FLAGS) |
                (value == null ? FLAG_NULL : NO_FLAGS);
              values.push(value);
              flags.push(flag);
              union |= flag;
              parentIndexes.push(spec.bucketIndex);
            }
          }
          let bucket: Bucket | undefined;
          if (values.length > 0) {
            const store: Bucket["store"] = new Map();
            for (const id of layer.copyStepIds) {
              const ev = parent.store.get(id)!;
              store.set(
                id,
                ev.isBatch
                  ? batchExecutionValue(
                      parentIndexes.map((i) => ev.at(i)),
                      parentIndexes.map((i) => ev._flagsAt(i)),
                    )
                  : ev,
              );
            }
            store.set(layer.rootStep!.id, batchExecutionValue(values, flags));
            bucket = newBucket(
              {
                sharedState: parent.sharedState,
                metaByMetaKey:
                  parent.layerPlan.operationPlan.makeMetaByMetaKey(),
              },
              {
                layerPlan: layer,
                size: values.length,
                store,
                flagUnion: union,
                polymorphicPathList: parentIndexes.map(
                  (i) => parent.polymorphicPathList[i],
                ),
                polymorphicType: null,
              },
              true,
            );
            scopes.push(bucket.sharedState.collectionScope);
            const execution = executeBucket(bucket, requestContext);
            if (isPromiseLike(execution)) await execution;
          }
          for (const spec of layerSpecs) {
            const rows = entries[spec.continuation.index];
            if (!Array.isArray(rows)) {
              const errors =
                rows == null
                  ? undefined
                  : [
                      coerceError(
                        (rows as import("./error.ts").FlaggedValue<Error>)
                          .value,
                        spec.outputPlan.locationDetails,
                        spec.path,
                      ),
                    ];
              completed.push(publisher.complete(spec, errors));
              continue;
            }
            const items: unknown[] = [];
            const errors: graphql.GraphQLError[] = [];
            const id = publisher.id(spec);
            let failed = false;
            for (let i = 0; i < rows.length; i++) {
              const path = [...spec.path, spec.startIndex + i];
              const [ctx, result] = outputBucket(
                spec.outputPlan,
                bucket!,
                starts.get(spec.bucketIndex)! + i,
                requestContext,
                path,
                spec.root.variables,
                asString,
              );
              if (result === null && spec.nonNullItem) {
                const itemErrors = ctx.root.errors;
                completed.push(
                  publisher.complete(
                    spec,
                    itemErrors.length > 0
                      ? itemErrors
                      : [nonNullError(spec.outputPlan.locationDetails, path)],
                  ),
                );
                failed = true;
                break;
              }
              items.push(result);
              errors.push(...ctx.root.errors);
              nested.streams.push(...ctx.root.streams);
              nested.queue.push(...ctx.root.queue);
            }
            if (items.length > 0)
              incremental.push(
                errors.length > 0 ? { id, items, errors } : { id, items },
              );
            if (failed) continue;
            spec.startIndex += rows.length;
            if (delivery.hasMore(spec.continuation.index)) next.push(spec);
            else completed.push(publisher.complete(spec));
          }
        }
      }
      publisher.publish(publisher.announce(nested), incremental, completed);
      for (const scope of scopes) scope.finish();
      const work = processRoot(
        { requestContext, root: nested, path: [] },
        publisher,
        asString,
      );
      if (isPromiseLike(work)) {
        const batch = Promise.resolve(work).finally(() =>
          pendingBatches.delete(batch),
        );
        batch.catch((error) => consume(publisher.iterator.throw(error)));
        pendingBatches.add(batch);
        if (pendingBatches.size >= 2)
          await abortable(
            requestContext.abortSignal,
            undefined,
            Promise.race(pendingBatches),
          );
      }
      active = next;
    }
  } finally {
    delivery.close();
  }
  if (pendingBatches.size > 0)
    await abortable(
      requestContext.abortSignal,
      undefined,
      Promise.all(pendingBatches),
    );
}

function processSingleDeferred(
  requestContext: RequestTools,
  outputPlan: OutputPlan,
  specs: Array<[ResultIterator, SubsequentPayloadSpec]>,
  asString: boolean,
) {
  const size = specs.length;
  const store: Bucket["store"] = new Map();

  const polymorphicPathList: (string | null)[] = [];

  const firstBucket = specs[0][1].bucket;

  for (const copyStepId of outputPlan.layerPlan.copyStepIds) {
    const executionValue = firstBucket.store.get(copyStepId)!;
    if (executionValue!.isBatch) {
      const values = specs.map(([, spec]) =>
        executionValue.at(spec.bucketIndex),
      );
      store.set(
        copyStepId,
        batchExecutionValue(
          values,
          specs.map(([, spec]) => executionValue._flagsAt(spec.bucketIndex)),
        ),
      );
    } else {
      store.set(copyStepId, executionValue);
    }
  }

  for (let bucketIndex = 0; bucketIndex < size; bucketIndex++) {
    const spec = specs[bucketIndex][1];
    polymorphicPathList[bucketIndex] =
      spec.bucket.polymorphicPathList[spec.bucketIndex];
  }

  // const childBucket = newBucket(spec.outputPlan.layerPlan, noDepsList, store);
  // const childBucketIndex = 0;
  // Deferred payloads continue the originating execution and share its caches.
  const rootBucket = newBucket(
    firstBucket,
    {
      layerPlan: outputPlan.layerPlan,
      size,
      store,
      flagUnion: firstBucket.flagUnion,
      polymorphicPathList,
      polymorphicType: null,
    },
    true,
  );

  const bucketPromise = executeBucket(rootBucket, requestContext);

  const output = (): void | Promise<void> => {
    const groups = new Map<
      ResultIterator,
      {
        ctx: OutputPlanContext;
        data: IncrementalResult[];
        completed: CompletedResult[];
      }
    >();
    for (let bucketIndex = 0; bucketIndex < size; bucketIndex++) {
      const [iterator, spec] = specs[bucketIndex];
      // NOTE: this is a deferred output plan, so it'll be a `defer` bucket and
      // an `object` outputPlan
      const [ctx, result] = outputBucket(
        spec.outputPlan,
        rootBucket,
        bucketIndex,
        requestContext,
        spec.path,
        spec.root.variables,
        asString,
      );
      const id = iterator.id(spec);
      const errors = ctx.root.errors;
      let group = groups.get(iterator);
      if (group === undefined) {
        group = { ctx, data: [], completed: [] };
        groups.set(iterator, group);
      } else {
        group.ctx.root.streams.push(...ctx.root.streams);
        group.ctx.root.queue.push(...ctx.root.queue);
      }
      if (result !== null)
        group.data.push(
          errors.length > 0
            ? { id, data: result, errors }
            : { id, data: result },
        );
      group.completed.push(
        iterator.complete(spec, result === null ? errors : undefined),
      );
    }
    const promises: PromiseLike<void>[] = [];
    for (const [iterator, { ctx, data, completed }] of groups) {
      iterator.publish(iterator.announce(ctx.root), data, completed);
      const promise = processRoot(ctx, iterator, asString);
      if (isPromiseLike(promise)) promises.push(promise);
    }
    rootBucket.sharedState.collectionScope.finish();
    if (promises.length !== 0) {
      return Promise.all(promises).then(noop);
    }
  };

  if (isPromiseLike(bucketPromise)) {
    return bucketPromise.then(output);
  } else {
    return output();
  }
}

interface DeferredBatch {
  entries: Array<[ResultIterator, SubsequentPayloadSpec]>;
  done: PromiseWithResolvers<void>;
}

// Unary values and shared execution state belong to the originating bucket.
const deferredBatches = new WeakMap<Bucket, Map<OutputPlan, DeferredBatch>>();

function processDeferred(
  requestContext: RequestTools,
  iterator: ResultIterator,
  spec: SubsequentPayloadSpec,
  outputDataAsString: boolean,
): PromiseLike<void> {
  let batches = deferredBatches.get(spec.bucket);
  if (batches === undefined) {
    batches = new Map();
    deferredBatches.set(spec.bucket, batches);
  }
  const existing = batches.get(spec.outputPlan);
  if (existing !== undefined) {
    existing.entries.push([iterator, spec]);
    return existing.done.promise;
  }
  const batch: DeferredBatch = {
    entries: [[iterator, spec]],
    done: Promise.withResolvers<void>(),
  };
  batches.set(spec.outputPlan, batch);
  setTimeout(() => {
    batches.delete(spec.outputPlan);
    if (requestContext.abortSignal.aborted) {
      batch.done.resolve();
      return;
    }
    try {
      batch.done.resolve(
        processSingleDeferred(
          requestContext,
          spec.outputPlan,
          batch.entries,
          outputDataAsString,
        ),
      );
    } catch (e) {
      batch.done.reject(e);
    }
  }, 1);
  return batch.done.promise;
}

/**
 * The promise has been resolved, but this may still be an AsyncGenerator.
 * If so, wrap it so that we know when the generator completes.
 */
function handleMaybeIterator(
  abortController: RequestAbortController,
  result:
    | graphql.ExecutionResult
    | AsyncGenerator<AsyncExecutionResult, void, void>,
  externalSignal?: AbortSignal,
): graphql.ExecutionResult | AsyncGenerator<AsyncExecutionResult, void, void> {
  if (Symbol.asyncIterator in result) {
    if (externalSignal != null) {
      const abort = () => consume(result.throw(externalSignal.reason));
      if (externalSignal.aborted) {
        abort();
        throw externalSignal.reason;
      }
      externalSignal.addEventListener("abort", abort, { once: true });
      return asyncIteratorWithCleanup(result, (reason) => {
        externalSignal.removeEventListener("abort", abort);
        abortController.abort(reason);
      });
    }
    return asyncIteratorWithCleanup(
      result,
      abortController.abort.bind(abortController),
    );
  } else {
    abortController.abort();
    return result;
  }
}
