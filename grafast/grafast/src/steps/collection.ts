import type { CollectionPosition } from "../engine/CollectionExecution.ts";
import { CollectionExecution } from "../engine/CollectionExecution.ts";
import {
  $$listContinuation,
  type InitialList,
} from "../engine/ListDelivery.ts";
import type {
  ExecutionDetails,
  ExecutionResultValue,
  PromiseOrDirect,
} from "../interfaces.ts";
import {
  type CollectionDataHint,
  type CollectionDataKey,
  type CollectionPageEntry,
  type CollectionPreparation,
  type MaterializableCollectionSpec,
} from "../materializableCollection.ts";
import { Step } from "../step.ts";
import { arrayOfLength, isPromiseLike } from "../utils.ts";
import { __ListDeliveryStep } from "./__listDelivery.ts";
import { AccessStep } from "./access.ts";
import { ConstantStep } from "./constant.ts";

/** Plan-time opt-in for steps that yield a single batch-wide collection. */
export class CollectionPlan<TItem, TData, TMeta> {
  readonly producer: Step & {
    dataHint?(key: CollectionDataKey<TData>): CollectionDataHint | undefined;
  };
  private preparation!: CollectionPreparation<TData>;
  private prefixLength = 0;
  private prefixVariables: Set<string> | undefined;
  private readers = 0;
  private positions!: readonly number[];

  constructor(producer: Step) {
    this.producer = producer;
  }

  items(): __RowsStep<TItem> {
    const producer = this.producer;
    return producer.operationPlan.cacheStep(
      producer,
      "collection.items",
      null,
      () => new __RowsStep<TItem>(producer),
    );
  }

  getData<TKey extends CollectionDataKey<TData>>(key: TKey): Step<TData[TKey]> {
    const producer = this.producer;
    return producer.operationPlan.cacheStep(
      producer,
      "collection.data",
      key,
      () => new __DataStep<TData[TKey]>(producer, key),
    );
  }

  getMeta(): Step<TMeta> {
    const producer = this.producer;
    return producer.withLayerPlan(() =>
      producer.operationPlan.cacheStep(
        producer,
        "collection.meta",
        null,
        () => new __MetaStep<TMeta>(producer),
      ),
    );
  }

  /** @internal */
  finalize() {
    if (
      "unbatchedExecute" in this.producer &&
      typeof this.producer.unbatchedExecute === "function"
    ) {
      throw new Error(
        `${this.producer} implements unbatchedExecute(); a collection producer must execute the whole batch`,
      );
    }
    const dataKeys = new Set<CollectionDataKey<TData>>();
    const positions = [];
    let readers = 0;
    let initialRows: __RowsStep<unknown> | undefined;
    const fullLists: __RowsStep<unknown>[] = [];
    for (const { step } of this.producer.dependents) {
      if (step instanceof __RowsStep) {
        step.deliveryStep = step.findDeliveryStep();
        const path = step.layerPlan.ancestry.slice(
          this.producer.layerPlan.depth + 1,
        );
        const repeats = path.some(
          (layer) =>
            layer.reason.type === "subscription" ||
            layer.reason.type === "combined" ||
            (layer.reason.type === "listItem" &&
              layer.reason.stream !== undefined),
        );
        readers += repeats ? Infinity : 1;
        // Directive inputs are either literals or reads of coerced operation
        // variables. A deferred target can first run long after preparation.
        for (const { step: target } of step.dependents) {
          if (!(target instanceof __ListDeliveryStep)) continue;
          for (const demand of target.demands) {
            if (demand?.initialCountStepId == null) continue;
            const input = this.producer.operationPlan.stepTracker.getStepById(
              demand.initialCountStepId,
            );
            if (input instanceof ConstantStep) {
              this.prefixLength = Math.max(this.prefixLength, input.data);
            } else if (
              input instanceof AccessStep &&
              typeof input.path[0] === "string"
            ) {
              (this.prefixVariables ??= new Set()).add(input.path[0]);
            } else {
              throw new Error("Unexpected @stream initialCount input");
            }
          }
        }
        if (
          !repeats &&
          !path.some((layer) => layer.reason.type === "mutationField")
        ) {
          if (step.deliveryStep === undefined) {
            fullLists.push(step);
          } else if (
            step.layerPlan.deferBoundaryDepth <= this.producer.layerPlan.depth
          ) {
            initialRows ??= step;
          }
        }
      } else if (step instanceof __DataStep) {
        const key = step.key as CollectionDataKey<TData>;
        dataKeys.add(key);
        step.hint = this.producer.dataHint?.(key) ?? "complete";
        const producerLayer = this.producer.layerPlan;
        step.independentDefer =
          step.layerPlan.deferBoundaryDepth > producerLayer.depth &&
          step.layerPlan.ancestry
            .slice(producerLayer.depth + 1)
            .every(
              (layer) =>
                layer.reason.type !== "listItem" ||
                layer.reason.stream === undefined,
            );
      } else if (!(step instanceof __MetaStep)) {
        throw new Error(
          `${step} depends directly on ${this.producer}; select its rows, data or meta instead`,
        );
      }
      positions.push(step.id);
    }
    // A deferred full list can drain the initial stream's reader after the
    // prefix is delivered. Only group rows steps that execute once here.
    if (initialRows !== undefined) {
      for (const step of fullLists) {
        if (step.layerPlan.deferBoundaryDepth > this.producer.layerPlan.depth) {
          initialRows.sharedRows = "stream";
          step.sharedRows = "full";
          readers--;
        }
      }
    } else if (fullLists.length > 1) {
      for (const step of fullLists) step.sharedRows = "full";
      readers -= fullLists.length - 1;
    }
    if (dataKeys.size > 0) {
      for (const { step } of this.producer.dependents) {
        if (step instanceof __RowsStep) {
          const group =
            step.layerPlan.ancestry[step.layerPlan.deferBoundaryDepth];
          step.needsFirstItem = this.producer.dependents.some(
            ({ step: data }) =>
              data instanceof __DataStep &&
              data.hint === "firstItem" &&
              data.layerPlan.ancestry[data.layerPlan.deferBoundaryDepth] ===
                group,
          );
        }
      }
    }
    this.preparation = {
      pageReaders: readers === 0 ? "none" : readers === 1 ? "one" : "many",
      dataKeys,
    };
    this.readers = readers;
    this.positions = positions;
  }

  /** @internal */
  receive(
    source: MaterializableCollectionSpec<TItem, TData, TMeta>,
    details: ExecutionDetails,
  ) {
    let prefixLength = this.prefixLength;
    if (this.prefixVariables !== undefined) {
      const variables = details.extra._requestContext.variableValues;
      for (const name of this.prefixVariables) {
        prefixLength = Math.max(
          prefixLength,
          (variables[name] as number | undefined) ?? 0,
        );
      }
    }
    const execution = new CollectionExecution(
      source,
      details.count,
      details.abortSignal,
      this.preparation,
      this.positions,
      details.extra._bucket.sharedState.collectionScope,
      prefixLength,
      this.readers,
    );
    return details.indexMap((index) => ({ execution, index }));
  }
}

export abstract class CollectionStep<
  TItem,
  TData = object,
  TMeta = undefined,
> extends Step<MaterializableCollectionSpec<TItem, TData, TMeta>> {
  static $$export = { moduleName: "grafast", exportName: "CollectionStep" };

  readonly collectionPlan: CollectionPlan<TItem, TData, TMeta> =
    new CollectionPlan(this);
  isSyncAndSafe = false;

  items() {
    return this.collectionPlan.items();
  }
  getMeta() {
    return this.collectionPlan.getMeta();
  }
  getData<TKey extends CollectionDataKey<TData>>(key: TKey) {
    return this.collectionPlan.getData(key);
  }
  dataHint?(key: CollectionDataKey<TData>): CollectionDataHint | undefined;
  abstract override execute(
    details: ExecutionDetails,
  ): PromiseOrDirect<MaterializableCollectionSpec<TItem, TData, TMeta>>;
}

// Internal base for the system-created projection steps.
// eslint-disable-next-line graphile-export/export-subclasses
abstract class CollectionSelectionStep<TValue> extends Step<TValue> {
  isSyncAndSafe = false;
  constructor(producer: Step) {
    super();
    this.addStrongDependency(producer);
  }
  deduplicate(peers: this[]) {
    return peers;
  }

  protected abstract select(
    execution: CollectionExecution,
    details: ExecutionDetails,
  ): PromiseOrDirect<readonly ExecutionResultValue<TValue>[]>;

  execute(details: ExecutionDetails<[CollectionPosition]>) {
    const positions = details.values[0];
    const first = positions.at(0).execution;
    const finishHere = this.layerPlan === this.getDepOptions(0).step.layerPlan;
    const read = (execution: CollectionExecution) => {
      try {
        const values = this.select(execution, details);
        if (isPromiseLike(values)) {
          return Promise.resolve(values).finally(() => {
            if (finishHere) execution.finish(this.id);
          });
        }
        if (finishHere) execution.finish(this.id);
        return values;
      } catch (error) {
        if (finishHere) execution.finish(this.id);
        throw error;
      }
    };
    // Normally all positions came from the same producer invocation.
    let direct = true;
    let homogeneous = true;
    for (let i = 0; i < details.count; i++) {
      const pos = positions.at(i);
      if (pos.execution !== first) {
        homogeneous = false;
        break;
      }
      if (pos.index !== i) direct = false;
    }
    if (homogeneous) {
      const values = read(first);
      if (direct && first.count === details.count) return values;
      const project = (rows: readonly ExecutionResultValue<TValue>[]) =>
        details.indexMap((i) => rows[positions.at(i).index]);
      return isPromiseLike(values) ? values.then(project) : project(values);
    }
    const reads = new Map<
      CollectionExecution,
      readonly ExecutionResultValue<TValue>[]
    >();
    const pending: PromiseLike<void>[] = [];
    details.indexForEach((i) => {
      const { execution } = positions.at(i);
      if (reads.has(execution)) return;
      const values = read(execution);
      if (isPromiseLike(values)) {
        reads.set(execution, []);
        pending.push(
          values.then((rows) => {
            reads.set(execution, rows);
          }),
        );
      } else {
        reads.set(execution, values);
      }
    });
    const project = () =>
      details.indexMap((i) => {
        const pos = positions.at(i);
        return reads.get(pos.execution)![pos.index];
      });
    return pending.length > 0 ? Promise.all(pending).then(project) : project();
  }
}

export class __MetaStep<TMeta> extends CollectionSelectionStep<TMeta> {
  protected select(execution: CollectionExecution) {
    return arrayOfLength(execution.count, execution.meta);
  }
}

export class __DataStep<TValue> extends CollectionSelectionStep<TValue> {
  hint: CollectionDataHint = "complete";
  independentDefer = false;
  readonly key: string;
  constructor(producer: Step, key: string) {
    super(producer);
    this.key = key;
  }
  toStringMeta() {
    return this.key;
  }
  deduplicate(peers: this[]) {
    return peers.filter((peer) => peer.key === this.key);
  }
  protected select(execution: CollectionExecution) {
    return execution.readData(
      this.key,
      this.hint,
      this.independentDefer,
    ) as PromiseOrDirect<readonly ExecutionResultValue<TValue>[]>;
  }
}

export class __RowsStep<TItem> extends CollectionSelectionStep<
  readonly TItem[] | null
> {
  needsFirstItem = false;
  sharedRows: "stream" | "full" | null = null;
  deliveryStep: __ListDeliveryStep | undefined = undefined;

  /** @internal Called once after step movement and output plan optimisation. */
  findDeliveryStep() {
    const step = this.dependents.length === 1 && this.dependents[0].step;
    if (!(step instanceof __ListDeliveryStep)) return undefined;
    // An ordinary list output can consume these rows without a dependent step.
    const tracker = this.operationPlan.stepTracker;
    return (tracker.outputPlansByRootStep.get(this)?.size ?? 0) > 0 ||
      (tracker.layerPlansByParentStep.get(this)?.size ?? 0) > 0
      ? undefined
      : step;
  }

  protected select(execution: CollectionExecution, details: ExecutionDetails) {
    const scope = details.extra._bucket.sharedState.collectionScope;
    if (this.sharedRows === "full") return execution.fullRows(scope);
    const reader = execution.openReader(
      scope,
      this.layerPlan.deferBoundaryDepth ===
        this.getDepOptions(0).step.layerPlan.deferBoundaryDepth,
      this.sharedRows === "stream",
    );
    const limit =
      this.deliveryStep?.initialCount(details.extra._bucket) ?? Infinity;
    const rows = reader.take(limit, this.needsFirstItem);
    if (limit === Infinity) return rows;
    const prefix = (batch: readonly CollectionPageEntry<any>[]) =>
      batch.map((entry, index) => {
        if (!Array.isArray(entry) || !reader.hasMore(index)) return entry;
        const list: InitialList = entry.slice();
        list[$$listContinuation] = { delivery: reader, index };
        return list;
      });
    return isPromiseLike(rows) ? rows.then(prefix) : prefix(rows);
  }
}
