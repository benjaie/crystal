import * as graphql from "graphql";
import type { ExecutionResult } from "graphql/execution/execute.js";
import { isAsyncIterable, isIterable } from "iterall";

import type { Bucket, BucketInputs, RequestTools } from "./bucket.ts";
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
  CollectionPosition,
  CollectionScope,
  ReplayTarget,
} from "./engine/CollectionExecution.ts";
import {
  batchExecutionValue,
  copyBucketInputs,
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
import type { ListDelivery, ReplayAncestors } from "./engine/ListDelivery.ts";
import type { OperationPlan } from "./engine/OperationPlan.ts";
import { POLYMORPHIC_ROOT_PATH } from "./engine/OperationPlan.ts";
import type { OutputPlan } from "./engine/OutputPlan.ts";
import {
  coerceError,
  getChildBucketAndIndex,
  nonNullError,
} from "./engine/OutputPlan.ts";
import type { StreamItemReplay } from "./engine/replayStreamItems.ts";
import { isFlaggedValue } from "./error.ts";
import type { DeferUsage } from "./graphqlCollectFields.ts";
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

/** Detach pending streams from the buckets that supplied their initial data. */
function retainStreamInputs(streams: readonly SubsequentStreamSpec[]): void {
  for (const [parent, siblings] of Map.groupBy(
    streams,
    (spec) => spec.inputs,
  )) {
    for (const [layer, specs] of Map.groupBy(
      siblings,
      (spec) => spec.plan.itemLayer,
    )) {
      // Aliases can use the same parent position. Preserve the original indices
      // when every position is used so we can share the execution values.
      let indexes: number[] | undefined;
      if (parent.size > 1) {
        const positions = new Map<number, number>();
        for (const spec of specs) {
          if (!positions.has(spec.bucketIndex)) {
            positions.set(spec.bucketIndex, positions.size);
          }
        }
        if (positions.size < parent.size) {
          indexes = Array.from(positions.keys());
          for (const spec of specs) {
            spec.bucketIndex = positions.get(spec.bucketIndex)!;
          }
        }
      }
      const store: Bucket["store"] = new Map();
      const inputs: BucketInputs = {
        size: indexes?.length ?? parent.size,
        store,
        flagUnion: copyBucketInputs(store, parent, layer.copyStepIds, indexes),
        polymorphicPathList:
          indexes === undefined
            ? parent.polymorphicPathList
            : indexes.map((i) => parent.polymorphicPathList[i]),
      };
      for (const spec of specs) {
        spec.inputs = inputs;
      }
    }
  }
}

function streamForSpec(spec: SubsequentStreamSpec) {
  return spec.continuation.delivery;
}

function processRoot(
  // errors should already have been handled, and this ctx isn't suitable to be reused.
  ctx: {
    requestContext: RequestTools;
    root: Pick<PayloadRoot, "queue" | "streams">;
  },
  iterator: IncrementalPublisher,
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
  const groups =
    streams.length > 0 ? Map.groupBy(streams, streamForSpec) : undefined;
  let prefixWork: Map<ListDelivery, Set<PromiseLike<void>>> | undefined;
  let nestedStreams: Map<ListDelivery, PromiseWithResolvers<void>> | undefined;
  function waitFor(owner: ListDelivery, work: PromiseLike<void>) {
    const waits = (prefixWork ??= new Map());
    const pending = waits.get(owner);
    if (pending === undefined) waits.set(owner, new Set([work]));
    else pending.add(work);
  }
  for (const deferred of queue) {
    const work = processDeferred(
      ctx.requestContext,
      iterator,
      deferred,
      outputDataAsString,
    );
    promises.add(work);
    const owner = deferred.prefixOwner;
    deferred.prefixOwner = undefined;
    if (owner !== undefined && groups?.has(owner)) waitFor(owner, work);
  }
  if (groups !== undefined) {
    // A shared reader can occur under several response paths. Establish its
    // completion promise before starting any group that needs to wait for it.
    for (const spec of streams) {
      const owner = spec.prefixOwner;
      if (owner === undefined) continue;
      spec.prefixOwner = undefined;
      if (!groups.has(owner)) continue;
      const reader = streamForSpec(spec);
      const completions = (nestedStreams ??= new Map());
      let done = completions.get(reader);
      if (done === undefined) {
        done = Promise.withResolvers<void>();
        completions.set(reader, done);
      }
      waitFor(owner, done.promise);
    }
    for (const [reader, group] of groups) {
      const work = processStream(
        ctx.requestContext,
        iterator,
        group,
        outputDataAsString,
        prefixWork?.get(reader),
      );
      nestedStreams?.get(reader)?.resolve(work);
      promises.add(work);
    }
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
    const publisher = new IncrementalPublisher();
    const iterator = publisher.iterator;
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
  asString: boolean,
  nonNull = false,
  replayAncestors?: ReplayAncestors,
  plannedPaths?: SubsequentStreamSpec["plan"]["itemPaths"],
): [ctx: OutputPlanContext, result: JSONValue | null] /*PromiseOrDirect<
  ExecutionResult | AsyncGenerator<AsyncExecutionResult, void, void>
>*/ {
  const root: PayloadRoot = {
    replayAncestors,
    errorBehavior: requestContext.onError,
    errors: [],
    queue: [],
    streams: [],
    variables: requestContext.variableValues,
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
      rootBucket,
      rootBucketIndex,
      plannedPaths,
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
    if (nonNull && (result == null || (asString && result === "null"))) {
      throw nonNullError(outputPlan.locationDetails, path);
    }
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

  throwIfAborted() {
    if (this.aborted) this.signal.throwIfAborted();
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
    onError: ErrorBehavior,
    startTime: number,
    stopTime: number | null,
    abortController: RequestAbortController,
  ) {
    this.args = args;
    this.variableValues = variableValues;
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

  throwIfAborted() {
    if (this.combinedSignal !== undefined) this.combinedSignal.throwIfAborted();
    else this.abortController.throwIfAborted();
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
  const requestContext = new ExecutionRequestTools(
    args,
    variableValues,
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
      let sourceDone = false;
      const iterator = newIterator((e) => {
        iteratorAbortController.abort();
        requestAbortSignal.removeEventListener(
          "abort",
          abortIteratorWhenRequestAborts,
        );
        if (!sourceDone) {
          try {
            if (e != null && stream.throw != null) {
              consume(stream.throw(e));
            } else {
              consume(stream.return?.());
            }
          } catch {
            /*noop*/
          }
        }
      });
      (async () => {
        let i = 0;
        while ((await iterator.ready()) && !iteratorAbortSignal.aborted) {
          const next = await abortable(
            iteratorAbortSignal,
            undefined,
            stream.next(),
          );
          if (next === undefined) {
            break;
          }
          if (next.done) {
            sourceDone = true;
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
  readonly queued: number;
  readonly closed: boolean;
  push(v: T): void;
  ready(): PromiseOrDirect<boolean>;
  finish(): void;
}

type IncrementalSpec = SubsequentPayloadSpec | SubsequentStreamSpec;
function isStreamSpec(spec: IncrementalSpec): spec is SubsequentStreamSpec {
  return "continuation" in spec;
}

interface DeferredValue {
  path: readonly (string | number)[];
  data: JSONValue | null;
  errors: readonly graphql.GraphQLError[];
  owners: PendingDefer[] | undefined;
  remaining: number;
  children: PayloadRoot | null;
  release: (() => void) | undefined;
}

interface DeferredDelivery {
  pending: PendingResult[];
  incremental: IncrementalResult[];
  completed: CompletedResult[];
  work: Pick<PayloadRoot, "queue" | "streams">;
}

interface PendingDefer {
  id: string | undefined;
  path: readonly (string | number)[];
  key: string;
  usage: DeferUsage;
  outstanding: number;
  discarded: boolean;
  children: PendingDefer[] | undefined;
  values: DeferredValue[];
  errors: graphql.GraphQLError[] | undefined;
}

const ROOT_DEFER_PATH: readonly (string | number)[] = [];

function deferPath(path: readonly (string | number)[], depth: number) {
  if (depth === 0) return ROOT_DEFER_PATH;
  let fields = 0;
  for (let i = 0; i < path.length; i++) {
    if (typeof path[i] === "string" && fields++ === depth) {
      return path.slice(0, i);
    }
  }
  return path;
}

// Reserve capacity for runnable batches and the payloads waiting for a pull.
// Descendants compete independently once their own prerequisites are met.
const INCREMENTAL_CAPACITY = 4;

class IncrementalPublisher {
  readonly deferredBatches = new WeakMap<
    Bucket,
    Map<OutputPlan, DeferredBatch>
  >();
  private activeBatches = 0;
  private waitingBatches: Queue<(run: boolean) => void> | undefined;
  private waitingDrains: Queue<(run: boolean) => void> | undefined;
  private nextId = 0;
  private pendingCount = 0;
  private readonly holdings = new WeakMap<
    IncrementalSpec,
    (CollectionPosition | StreamItemReplay)[]
  >();
  private readonly defers = new Map<DeferUsage, Map<string, PendingDefer>>();
  private readonly contributions = new WeakMap<
    SubsequentPayloadSpec,
    PendingDefer[]
  >();
  readonly iterator: PushableAsyncGenerator<AsyncExecutionResult>;

  constructor() {
    this.iterator = newIterator(noop, () => this.admitWaitingBatches());
  }

  acquireBatch(drain = false): PromiseOrDirect<boolean> {
    if (this.iterator.closed) return false;
    const queued = drain ? 0 : this.iterator.queued;
    if (this.activeBatches + queued < INCREMENTAL_CAPACITY) {
      this.activeBatches++;
      return true;
    }
    return new Promise((resolve) => {
      const waiting = drain
        ? (this.waitingDrains ??= new Queue())
        : (this.waitingBatches ??= new Queue());
      waiting.push(resolve);
    });
  }

  releaseBatch() {
    this.activeBatches--;
    this.admitWaitingBatches();
  }

  private admitWaitingBatches() {
    if (this.waitingDrains !== undefined) {
      this.admit(this.waitingDrains, 0);
    }
    if (this.waitingBatches !== undefined) {
      this.admit(this.waitingBatches, this.iterator.queued);
    }
  }

  private admit(waiting: Queue<(run: boolean) => void>, queued: number) {
    const run = !this.iterator.closed;
    while (waiting.length > 0) {
      if (run) {
        if (this.activeBatches + queued >= INCREMENTAL_CAPACITY) break;
        this.activeBatches++;
      }
      waiting.shift()(run);
    }
  }

  private retain(
    spec: IncrementalSpec,
    layerId: number,
    source: CollectionPosition | StreamItemReplay,
  ) {
    if ("execution" in source) source.execution.retain(layerId, source.index);
    else source.retain(layerId);
    const held = this.holdings.get(spec);
    if (held === undefined) this.holdings.set(spec, [source]);
    else held.push(source);
  }

  announce(root: Pick<PayloadRoot, "streams" | "queue">): PendingResult[] {
    const pending: PendingResult[] = [];
    if (root.streams.length > 0) retainStreamInputs(root.streams);
    const created: PendingDefer[] = [];
    for (const specs of [root.streams, root.queue]) {
      for (const spec of specs) {
        const stream = isStreamSpec(spec);
        if (stream) {
          const id = String(this.nextId++);
          spec.id = id;
          this.pendingCount++;
          pending.push(
            spec.label == null
              ? { id, path: spec.path }
              : { id, path: spec.path, label: spec.label },
          );
        } else {
          const states: PendingDefer[] = [];
          for (const usage of spec.usages) {
            const path = deferPath(spec.path, usage.depth);
            const key = usage.depth === 0 ? "" : JSON.stringify(path);
            let byPath = this.defers.get(usage);
            if (byPath === undefined) {
              byPath = new Map();
              this.defers.set(usage, byPath);
            }
            let state = byPath.get(key);
            if (state === undefined) {
              state = {
                id: undefined,
                path,
                key,
                usage,
                outstanding: 0,
                discarded: false,
                children: undefined,
                values: [],
                errors: undefined,
              };
              byPath.set(key, state);
              created.push(state);
            }
            state.outstanding++;
            states.push(state);
          }
          this.contributions.set(spec, states);
        }
        const layer = stream ? spec.plan.itemLayer : spec.outputPlan.layerPlan;
        const store = stream ? spec.inputs.store : spec.parentBucket!.store;
        if (stream) spec.continuation.delivery.claim?.();
        for (const stepId of layer.collectionCopyIds) {
          const ev = store.get(stepId);
          if (ev === undefined || ev._flagsAt(spec.bucketIndex) !== NO_FLAGS)
            continue;
          const source: CollectionPosition = ev.at(spec.bucketIndex);
          this.retain(spec, layer.id, source);
        }
        if (layer.replayCopyIds !== undefined) {
          for (const id of layer.replayCopyIds) {
            this.retain(spec, layer.id, store.get(id)!.at(spec.bucketIndex));
          }
        }
      }
    }
    // The parent directive can have work at an entirely different output
    // position. Find it after registering all contributions in this projection.
    for (const state of created) {
      let parent: PendingDefer | undefined;
      for (
        let usage = state.usage.parent;
        usage !== undefined;
        usage = usage.parent
      ) {
        const byPath = this.defers.get(usage);
        if (byPath !== undefined) {
          parent = byPath.get(
            usage.depth === 0
              ? ""
              : JSON.stringify(deferPath(state.path, usage.depth)),
          );
          if (parent !== undefined) break;
        }
      }
      if (parent === undefined) {
        this.show(state, pending);
      } else {
        (parent.children ??= []).push(state);
      }
    }
    return pending;
  }

  private show(state: PendingDefer, pending: PendingResult[]) {
    state.id = String(this.nextId++);
    this.pendingCount++;
    const {
      id,
      path,
      usage: { label },
    } = state;
    pending.push(label === undefined ? { id, path } : { id, path, label });
  }

  private schedule(
    work: Pick<PayloadRoot, "queue" | "streams">,
    delivery: DeferredDelivery,
  ) {
    for (const notice of this.announce(work)) delivery.pending.push(notice);
    for (const spec of work.queue) delivery.work.queue.push(spec);
    for (const spec of work.streams) delivery.work.streams.push(spec);
  }

  finishDefer(
    spec: SubsequentPayloadSpec,
    result: JSONValue | null,
    root: PayloadRoot,
    delivery: DeferredDelivery,
    retainScope: () => void,
    releaseScope: () => void,
  ) {
    const states = this.contributions.get(spec)!;
    this.contributions.delete(spec);
    // Work reached under a shared field can contribute to a fragment that is
    // already running. Account for it before completing the parent task.
    if (root.queue.length > 0) {
      const continued: SubsequentPayloadSpec[] = [];
      const nested: SubsequentPayloadSpec[] = [];
      for (const child of root.queue) {
        if (!child.usages.isDisjointFrom(spec.usages)) {
          continued.push(child);
        } else {
          nested.push(child);
        }
      }
      if (continued.length > 0) {
        this.schedule({ queue: continued, streams: [] }, delivery);
        root.queue = nested;
      }
    }
    const children =
      root.streams.length > 0 || root.queue.length > 0 ? root : null;
    let release: (() => void) | undefined;
    if (children !== null) {
      retainScope();
      release = () => {
        this.release(spec);
        releaseScope();
      };
    } else {
      this.release(spec);
    }
    const value: DeferredValue = {
      path: spec.path,
      data: result,
      errors: root.errors,
      owners: states.length > 1 ? states : undefined,
      remaining: states.length,
      children,
      release,
    };
    for (const state of states) {
      state.values.push(value);
      state.outstanding--;
      if (result === null) state.errors ??= root.errors;
      if (
        state.discarded
          ? state.outstanding === 0
          : state.id !== undefined &&
            (state.outstanding === 0 || state.errors !== undefined)
      ) {
        this.finishGroup(state, delivery);
      }
    }
  }

  private finishGroup(state: PendingDefer, delivery: DeferredDelivery) {
    const { key, usage, errors, discarded } = state;
    const id = state.id!; // Only visible groups emit entries.
    if (state.outstanding === 0) {
      const byPath = this.defers.get(usage)!;
      byPath.delete(key);
      if (byPath.size === 0) this.defers.delete(usage);
    }
    state.discarded = discarded || errors !== undefined;
    for (const value of state.values) {
      if (value.remaining === 0) continue;
      if (!discarded && errors === undefined) {
        // The first fragment to finish publishes the shared field, using
        // the longest announced path even if that fragment is still busy.
        let owner = state;
        if (value.owners !== undefined) {
          for (const other of value.owners) {
            if (
              other.id !== undefined &&
              !other.discarded &&
              other.path.length > owner.path.length
            ) {
              owner = other;
            }
          }
        }
        delivery.incremental.push({
          id: owner.id!,
          data: value.data,
          ...(owner.path.length < value.path.length
            ? { subPath: value.path.slice(owner.path.length) }
            : undefined),
          ...(value.errors.length > 0 ? { errors: value.errors } : undefined),
        });
        if (value.children !== null) this.schedule(value.children, delivery);
        // Another fragment can share this field, but it has already been sent.
        value.remaining = 0;
      } else {
        value.remaining--;
      }
      if (value.remaining === 0) {
        value.owners = undefined;
        value.release?.();
        value.children = null;
        value.release = undefined;
        value.data = null;
      }
    }
    state.values.length = 0;
    if (!discarded)
      delivery.completed.push(errors === undefined ? { id } : { id, errors });
    if (state.children !== undefined) {
      for (const child of state.children) {
        if (discarded || errors !== undefined) {
          child.discarded = true;
          this.finishGroup(child, delivery);
        } else {
          this.show(child, delivery.pending);
          if (child.outstanding === 0 || child.errors !== undefined)
            this.finishGroup(child, delivery);
        }
      }
      state.children = undefined;
    }
  }

  release(spec: IncrementalSpec) {
    const held = this.holdings.get(spec);
    if (held === undefined) return;
    this.holdings.delete(spec);
    const layer = isStreamSpec(spec)
      ? spec.plan.itemLayer
      : spec.outputPlan.layerPlan;
    for (const source of held) {
      if ("execution" in source)
        source.execution.release(layer.id, source.index);
      else source.release(layer.id);
    }
  }

  complete(
    spec: SubsequentStreamSpec,
    errors?: readonly graphql.GraphQLError[],
  ): CompletedResult {
    const id = spec.id!;
    spec.id = undefined;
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
    this.iterator.push(payload);
    if (!payload.hasNext) this.iterator.finish();
  }
}

// A producer or a consumer can get far ahead of its peer. Release entries
// immediately, but only move the tail when at least half has been consumed.
class Queue<T> {
  private entries: (T | undefined)[] = [];
  private head = 0;

  get length() {
    return this.entries.length - this.head;
  }

  push(value: T) {
    this.entries.push(value);
  }

  shift(): T {
    const value = this.entries[this.head]!;
    this.entries[this.head++] = undefined;
    if (this.head === this.entries.length) {
      this.clear();
    } else if (this.head >= 64 && this.head * 2 >= this.entries.length) {
      this.entries = this.entries.slice(this.head);
      this.head = 0;
    }
    return value;
  }

  clear() {
    this.entries.length = this.head = 0;
  }
}

function newIterator<T = any>(
  abort: (e?: any) => void,
  onCapacityChange?: () => void,
): PushableAsyncGenerator<T> {
  const valueQueue = new Queue<T>();
  const pullQueue = new Queue<PromiseWithResolvers<IteratorResult<T, void>>>();
  let done = false;
  let drained: PromiseWithResolvers<boolean> | null = null;
  let failure: { error: unknown } | null = null;
  return {
    get queued() {
      return valueQueue.length;
    },
    get closed() {
      return done;
    },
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
    push(value: T) {
      if (done) {
        // A projection already in flight can finish after the client returns.
        return;
      }
      if (pullQueue.length > 0) {
        pullQueue.shift().resolve({ done: false, value });
      } else {
        valueQueue.push(value);
      }
    },
    next() {
      if (valueQueue.length > 0) {
        const next = valueQueue.shift();
        onCapacityChange?.();
        if (valueQueue.length === 0) {
          drained?.resolve(true);
          drained = null;
        }
        return Promise.resolve({ done: false, value: next });
      } else if (failure !== null) {
        return Promise.reject(failure.error);
      } else if (done) {
        return Promise.resolve({
          done: true,
          value: undefined,
        });
      } else {
        const pull = Promise.withResolvers<IteratorResult<T, void>>();
        pullQueue.push(pull);
        return pull.promise;
      }
    },
    finish() {
      if (!done) {
        done = true;
        onCapacityChange?.();
        drained?.resolve(false);
        abort();
        while (pullQueue.length > 0) {
          pullQueue.shift().resolve({ done: true, value: undefined });
        }
      }
    },
    return() {
      valueQueue.clear();
      failure = null;
      this.finish();
      return Promise.resolve({ done: true, value: undefined });
    },
    throw(e) {
      if (!done) {
        done = true;
        onCapacityChange?.();
        drained?.resolve(false);
        valueQueue.clear();
        failure = { error: e };
        abort(e);
        while (pullQueue.length > 0) {
          pullQueue.shift().reject(e);
        }
      }
      return Promise.reject(e);
    },
  };
}

async function processStream(
  requestContext: RequestTools,
  publisher: IncrementalPublisher,
  specs: SubsequentStreamSpec[],
  asString: boolean,
  prefixWork: Set<PromiseLike<void>> | undefined,
): Promise<void> {
  const delivery = specs[0].continuation.delivery;
  const target = delivery.replayTarget;
  let ancestors: Map<ReplayTarget, boolean> | undefined;
  if (target !== undefined) {
    let branch: ReplayAncestors | undefined;
    for (const spec of specs) {
      const parent = spec.replayAncestors;
      if (branch === undefined || branch.parent !== parent) {
        for (let link = parent; link !== undefined; link = link.parent) {
          if (link.target !== target && !ancestors?.has(link.target)) {
            (ancestors ??= new Map()).set(
              link.target,
              link.target.waitFor(target),
            );
          }
        }
        branch = { target, parent };
      }
      spec.replayAncestors = branch;
    }
  }
  // A single page can feed many execution batches. Visit just the lists
  // represented in each batch, including any aliases at the same index.
  const byIndex =
    specs.length === 1
      ? undefined
      : Map.groupBy(specs, (spec) => spec.continuation.index);
  let remaining = specs.length;
  let admitted = false;
  try {
    if (prefixWork !== undefined) {
      await abortable(
        requestContext.abortSignal,
        undefined,
        Promise.all(prefixWork),
      );
      if (requestContext.abortSignal.aborted) return;
    }
    while (remaining > 0 && (await publisher.iterator.ready())) {
      const turn = delivery.waitForBatch?.();
      if (turn !== undefined) {
        await abortable(requestContext.abortSignal, undefined, turn);
        if (requestContext.abortSignal.aborted) break;
      }
      const slot = publisher.acquireBatch();
      admitted = isPromiseLike(slot) ? await slot : slot;
      if (!admitted || requestContext.abortSignal.aborted) break;
      const batch = delivery.nextBatch();
      const entries = isPromiseLike(batch)
        ? await abortable(requestContext.abortSignal, undefined, batch)
        : batch;
      if (entries === undefined || requestContext.abortSignal.aborted) break;
      const startIndex = delivery.batchStart;
      const endIndex = startIndex + entries.length;
      let active: SubsequentStreamSpec[];
      if (byIndex === undefined) {
        const index = specs[0].continuation.index;
        active = index >= startIndex && index < endIndex ? specs : [];
      } else {
        active = [];
        for (let i = startIndex; i < endIndex; i++) {
          const group = byIndex.get(i);
          if (group === undefined) continue;
          for (const spec of group) {
            if (spec.id !== undefined) active.push(spec);
          }
          if (!delivery.hasMore(i)) byIndex.delete(i);
        }
      }
      const scopes: CollectionScope[] = [];
      let completed: CompletedResult[] = [];
      let incremental: IncrementalResult[] = [];
      const nested: PayloadRoot = {
        replayAncestors: undefined,
        errorBehavior: requestContext.onError,
        errors: [],
        streams: [],
        queue: [],
        variables: requestContext.variableValues,
      };
      const finished: SubsequentStreamSpec[] = [];
      let layerWork: PromiseLike<void>[] | undefined;
      let announcedStreams = 0;
      let announcedQueue = 0;
      const flush = () => {
        if (incremental.length === 0 && completed.length === 0) return;
        const pending =
          announcedStreams === 0 && announcedQueue === 0
            ? publisher.announce(nested)
            : publisher.announce({
                streams: nested.streams.slice(announcedStreams),
                queue: nested.queue.slice(announcedQueue),
              });
        announcedStreams = nested.streams.length;
        announcedQueue = nested.queue.length;
        publisher.publish(pending, incremental, completed);
        incremental = [];
        completed = [];
      };
      // Each layer executes all its parents' items in a single bucket. Output
      // plans for aliases of the same parent can read the same item positions.
      for (const [inputs, layerSpecs] of Map.groupBy(
        active,
        (spec) => spec.inputs,
      )) {
        const layer = layerSpecs[0].plan.itemLayer;
        const parentIndexes: number[] = [];
        const values: any[] = [];
        const flags: number[] = [];
        let union = NO_FLAGS;
        const positions =
          layer.sharedStreamItems === undefined
            ? undefined
            : inputs.store.get(layer.sharedStreamItems.parentStep.id);
        const ranges: Bucket["streamItemRanges"] =
          positions === undefined ? undefined : [];
        const starts = new Map<number, number>();
        for (const spec of layerSpecs) {
          const rows = entries[spec.continuation.index - startIndex];
          if (
            !Array.isArray(rows) ||
            rows.length === 0 ||
            starts.has(spec.bucketIndex)
          ) {
            continue;
          }
          starts.set(spec.bucketIndex, values.length);
          if (ranges !== undefined) {
            ranges.push({
              position: positions!.at(spec.bucketIndex),
              first: spec.startIndex,
              offset: values.length,
              length: rows.length,
            });
          }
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
          // A replay can combine these positions with other parents later.
          // Otherwise a single parent's values can stay unary for this batch.
          union |= copyBucketInputs(
            store,
            inputs,
            layer.copyStepIds,
            starts.size === 1 && ranges === undefined
              ? parentIndexes[0]
              : parentIndexes,
          );
          store.set(layer.rootStep!.id, batchExecutionValue(values, flags));
          bucket = newBucket(
            null,
            {
              layerPlan: layer,
              size: values.length,
              store,
              flagUnion: union,
              polymorphicPathList: parentIndexes.map(
                (i) => inputs.polymorphicPathList[i],
              ),
              polymorphicType: null,
            },
            true,
          );
          bucket.streamItemRanges = ranges;
          scopes.push(bucket.sharedState.collectionScope);
        }
        const project = (spec: SubsequentStreamSpec) => {
          const rows = entries[spec.continuation.index - startIndex];
          if (!Array.isArray(rows)) {
            const errors =
              rows == null
                ? undefined
                : [
                    coerceError(
                      (rows as import("./error.ts").FlaggedValue<Error>).value,
                      spec.outputPlan.locationDetails,
                      spec.path,
                    ),
                  ];
            finished.push(spec);
            completed.push(publisher.complete(spec, errors));
            return;
          }
          if (rows.length === 0 && delivery.hasMore(spec.continuation.index)) {
            return;
          }
          const start = starts.get(spec.bucketIndex)!;
          const items: unknown[] = [];
          const errors: graphql.GraphQLError[] = [];
          const id = spec.id!;
          let failed = false;
          for (let i = 0; i < rows.length; i++) {
            const path = [...spec.path, spec.startIndex + i];
            const [ctx, result] = outputBucket(
              spec.outputPlan,
              bucket!,
              start + i,
              requestContext,
              path,
              asString,
              spec.nonNullItem,
              spec.replayAncestors,
              spec.plan.itemPaths,
            );
            if (
              result === null &&
              ctx.root.errors.length > 0 &&
              (ctx.root.errorBehavior === "HALT" ||
                (ctx.root.errorBehavior === "PROPAGATE" && spec.nonNullItem))
            ) {
              finished.push(spec);
              completed.push(publisher.complete(spec, ctx.root.errors));
              failed = true;
              break;
            }
            items.push(result);
            for (const error of ctx.root.errors) errors.push(error);
            for (const stream of ctx.root.streams) nested.streams.push(stream);
            for (const defer of ctx.root.queue) nested.queue.push(defer);
          }
          if (items.length > 0) {
            incremental.push(
              errors.length > 0 ? { id, items, errors } : { id, items },
            );
          }
          if (failed) return;
          spec.startIndex += rows.length;
          if (!delivery.hasMore(spec.continuation.index)) {
            finished.push(spec);
            completed.push(publisher.complete(spec));
          }
        };
        if (bucket === undefined) {
          for (const spec of layerSpecs) project(spec);
          continue;
        }
        const projections = Map.groupBy(layerSpecs, (spec) => spec.outputPlan);
        const state = bucket.sharedState;
        let waiting = false;
        const branchDepth =
          (layer.sharedStreamItems?.itemLayer ?? layer).depth + 1;
        for (const [plan, group] of projections) {
          const branch = plan.layerPlan.ancestry[branchDepth];
          if (
            branch?.reason.type !== "streamBranch" ||
            (branch.streamItemHost !== undefined &&
              branch.streamItemHost !== layer)
          )
            continue;
          (state.streamBranches ??= new Map()).set(branch.id, () => {
            projections.delete(plan);
            for (const spec of group) project(spec);
            if (waiting) flush();
          });
        }
        const execution = executeBucket(bucket, requestContext);
        if (isPromiseLike(execution)) {
          waiting = true;
          (layerWork ??= []).push(execution.then(finish));
        } else {
          finish();
        }
        function finish() {
          state.streamBranches = undefined;
          for (const group of projections.values()) {
            for (const spec of group) project(spec);
          }
          if (layerWork !== undefined) flush();
        }
      }
      flush();
      if (layerWork !== undefined) {
        await (layerWork.length === 1 ? layerWork[0] : Promise.all(layerWork));
      }
      flush();
      for (const spec of finished) publisher.release(spec);
      for (const scope of scopes) scope.finish();
      admitted = false;
      publisher.releaseBatch();
      const work = processRoot(
        { requestContext, root: nested },
        publisher,
        asString,
      );
      if (isPromiseLike(work))
        await abortable(requestContext.abortSignal, undefined, work);
      remaining -= finished.length;
    }
  } finally {
    if (admitted) publisher.releaseBatch();
    if (ancestors !== undefined) {
      for (const [ancestor, suspended] of ancestors)
        ancestor.finishWait(target!, suspended);
    }
    delivery.close();
  }
}

/** A skipped stream imposes no scheduling constraint. An actual keyed read
 * can still finish fetching if the item stream closes before its last page. */
function waitForDeferredCollections(bucket: Bucket) {
  const ids = bucket.layerPlan.waitForCollectionIds;
  if (ids === undefined) return;
  let waits: Set<Promise<void>> | undefined;
  for (const id of ids) {
    const value = bucket.store.get(id);
    if (value === undefined) continue;
    const count = value.isBatch ? bucket.size : 1;
    for (let i = 0; i < count; i++) {
      if (value._flagsAt(i) !== NO_FLAGS) continue;
      const execution: CollectionExecution = value.at(i).execution;
      const wait = execution.waitForActiveStream();
      if (wait !== undefined) (waits ??= new Set()).add(wait);
    }
  }
  if (waits !== undefined) {
    return waits.size === 1 ? waits.values().next().value : Promise.all(waits);
  }
}

/** The full-list consumer can start fetching before it has room to project
 * and publish its deferred payload. The stream uses the same reader. */
function drainDeferredCollections(
  bucket: Bucket,
  publisher: IncrementalPublisher,
) {
  const ids = bucket.layerPlan.materializeCollectionIds;
  if (ids === undefined) return;
  const executions = new Set<CollectionExecution>();
  for (const id of ids) {
    const value = bucket.store.get(id);
    if (value === undefined) continue;
    const count = value.isBatch ? bucket.size : 1;
    for (let i = 0; i < count; i++) {
      if (value._flagsAt(i) === NO_FLAGS) executions.add(value.at(i).execution);
    }
  }
  return Promise.all(
    Array.from(executions, async (execution) => {
      const slot = publisher.acquireBatch(true);
      if (!(isPromiseLike(slot) ? await slot : slot)) return;
      try {
        if (!publisher.iterator.closed) {
          await execution.fullRows(bucket.sharedState.collectionScope);
        }
      } finally {
        publisher.releaseBatch();
      }
    }),
  );
}

function newDeferredBucket(
  outputPlan: OutputPlan,
  parent: Bucket,
  specs: SubsequentPayloadSpec[],
): Bucket {
  const size = specs.length;
  const indexes = specs.map((spec) => spec.bucketIndex);
  const store: Bucket["store"] = new Map();
  const flagUnion = copyBucketInputs(
    store,
    parent,
    outputPlan.layerPlan.copyStepIds,
    indexes,
  );
  const polymorphicPathList = indexes.map((i) => parent.polymorphicPathList[i]);

  // Deferred payloads continue the originating execution and share its caches.
  return newBucket(
    parent,
    {
      layerPlan: outputPlan.layerPlan,
      size,
      store,
      flagUnion,
      polymorphicPathList,
      polymorphicType: null,
    },
    true,
  );
}

function processSingleDeferred(
  requestContext: RequestTools,
  publisher: IncrementalPublisher,
  rootBucket: Bucket,
  specs: SubsequentPayloadSpec[],
  asString: boolean,
) {
  const size = specs.length;
  const output = (): PromiseOrDirect<void> => {
    const group: DeferredDelivery = {
      pending: [],
      incremental: [],
      completed: [],
      work: { streams: [], queue: [] },
    };
    const scope = rootBucket.sharedState.collectionScope;
    let holds = 1;
    const retainScope = () => {
      holds++;
    };
    const releaseScope = () => {
      if (--holds === 0) scope.finish();
    };
    for (let bucketIndex = 0; bucketIndex < size; bucketIndex++) {
      const spec = specs[bucketIndex];
      // NOTE: this is a deferred output plan, so it'll be a `defer` bucket and
      // an `object` outputPlan
      const [ctx, result] = outputBucket(
        spec.outputPlan,
        rootBucket,
        bucketIndex,
        requestContext,
        spec.path,
        asString,
        false,
        spec.replayAncestors,
      );
      publisher.finishDefer(
        spec,
        result,
        ctx.root,
        group,
        retainScope,
        releaseScope,
      );
    }
    const { pending, incremental, completed, work } = group;
    publisher.publish(pending, incremental, completed);
    const descendants = processRoot(
      { requestContext, root: work },
      publisher,
      asString,
    );
    releaseScope();
    return descendants;
  };

  const run = async () => {
    if (requestContext.abortSignal.aborted) return;
    const slot = publisher.acquireBatch();
    if (!(isPromiseLike(slot) ? await slot : slot)) return;
    try {
      if (requestContext.abortSignal.aborted) return;
      const execution = executeBucket(rootBucket, requestContext);
      if (isPromiseLike(execution)) await execution;
      // Release admission after publishing. The caller still awaits descendants.
      return output();
    } finally {
      publisher.releaseBatch();
    }
  };
  const drain = drainDeferredCollections(rootBucket, publisher);
  const wait = waitForDeferredCollections(rootBucket);
  if (drain !== undefined) {
    return wait === undefined
      ? drain.then(run)
      : Promise.all([drain, wait]).then(run);
  }
  return wait === undefined ? run() : wait.then(run);
}

interface DeferredBatch {
  entries: SubsequentPayloadSpec[];
  done: PromiseWithResolvers<void>;
}

function processDeferred(
  requestContext: RequestTools,
  iterator: IncrementalPublisher,
  spec: SubsequentPayloadSpec,
  outputDataAsString: boolean,
): PromiseLike<void> {
  const parent = spec.parentBucket!;
  spec.parentBucket = null;
  const { deferredBatches } = iterator;
  let batches = deferredBatches.get(parent);
  if (batches === undefined) {
    batches = new Map();
    deferredBatches.set(parent, batches);
  }
  const existing = batches.get(spec.outputPlan);
  if (existing !== undefined) {
    existing.entries.push(spec);
    return existing.done.promise;
  }
  const batch: DeferredBatch = {
    entries: [spec],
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
          iterator,
          newDeferredBucket(spec.outputPlan, parent, batch.entries),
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
