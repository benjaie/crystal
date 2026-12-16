import type { CollectionPosition } from "../engine/CollectionExecution.ts";
import { CollectionExecution } from "../engine/CollectionExecution.ts";
import type { LayerPlan } from "../engine/LayerPlan.ts";
import {
  $$listContinuation,
  type InitialList,
} from "../engine/ListDelivery.ts";
import { flagError } from "../error.ts";
import type {
  ExecutionDetails,
  ExecutionResultValue,
  PromiseOrDirect,
} from "../interfaces.ts";
import {
  type CollectionDataHint,
  type CollectionDataKey,
  type CollectionDataPhase,
  type CollectionMode,
  type CollectionPageEntry,
  type CollectionPreparation,
  type MaterializableCollectionSpec,
  SinglePageCollection,
} from "../materializableCollection.ts";
import { Step } from "../step.ts";
import {
  arrayOfLength,
  consume,
  isPromiseLike,
  sudo,
  writeableArray,
} from "../utils.ts";
import { __ListDeliveryStep } from "./__listDelivery.ts";
import { AccessStep } from "./access.ts";
import { ConstantStep } from "./constant.ts";

/**
 * Plan-time opt-in for steps that yield a single batch-wide collection.
 * @experimental
 */
export abstract class MaterializableCollectionStep<
  TItem,
  TData = object,
  TMeta = undefined,
> extends Step<MaterializableCollectionSpec<TItem, TData, TMeta>> {
  static $$export = {
    moduleName: "grafast",
    exportName: "MaterializableCollectionStep",
  };
  isSyncAndSafe = false;
  dataHint?(key: CollectionDataKey<TData>): CollectionDataHint | undefined;
  abstract override execute(
    details: ExecutionDetails,
  ): PromiseOrDirect<MaterializableCollectionSpec<TItem, TData, TMeta>>;
  private preparation!: CollectionPreparation<TData>;
  private prefixLength = 0;
  private prefixVariables: Set<string> | undefined;
  private readers = 0;
  private readerLayers: Set<number> | undefined;
  private collectionPositions!: readonly number[];

  items(): __RowsStep<TItem> {
    return collectionRows<TItem>(this);
  }

  get<TKey extends CollectionDataKey<TData>>(key: TKey): Step<TData[TKey]> {
    return this.selection(key);
  }

  getMeta(): Step<TMeta> {
    return this.selection(null);
  }

  private selection(key: string | null): Step {
    // The tracker rewires these dependencies when producers deduplicate.
    // Reuse the existing selection without maintaining a second index of IDs.
    for (const { step } of this.dependents) {
      if (
        key === null
          ? step instanceof __MetaStep
          : step instanceof __DataStep && step.key === key
      ) {
        return step;
      }
    }
    return this.withMyLayerPlan(() =>
      key === null ? new __MetaStep<TMeta>(this) : new __DataStep(this, key),
    );
  }

  /**
   * Keep the producer available to plan-time accessors such as ObjectStep.get().
   * Once optimization is over, ordinary dependencies need a completed value,
   * and only selectors should receive the executor's private positions.
   * @internal
   */
  _materializeDirectDependencies() {
    const dependents = writeableArray(this.dependents);
    let rows: __RowsStep<unknown> | undefined;
    // Compact in place, including the rows selection appended by items().
    let keep = 0;
    for (let i = 0; i < dependents.length; i++) {
      const dependent = dependents[i];
      if (dependent.step instanceof CollectionSelectionStep) {
        if (keep !== i) dependents[keep] = dependent;
        keep++;
      } else {
        if (rows === undefined) {
          rows = this.withMyLayerPlan(() => this.items());
          rows.forDirectDependencies = true;
        }
        writeableArray(sudo(dependent.step).dependencies)[
          dependent.dependencyIndex
        ] = rows;
        writeableArray(rows.dependents).push(dependent);
      }
    }
    if (rows === undefined) return false;
    dependents.length = keep;
    return true;
  }

  /** @internal */
  finalize() {
    if (
      "unbatchedExecute" in this &&
      typeof this.unbatchedExecute === "function"
    ) {
      throw new Error(
        `${this} implements unbatchedExecute(); a collection producer must execute the whole batch`,
      );
    }
    const dataKeys = new Map<CollectionDataKey<TData>, CollectionDataPhase>();
    const deferredGroups = new Map<LayerPlan, CollectionDataPhase>();
    const dataUses = new Map<__DataStep<unknown>, Set<LayerPlan>>();
    let direct = false;
    let hasStream = false;
    let hasFull = false;
    let upfrontFull = false;
    const positions = [];
    let readers = 0;
    let initialRows: __RowsStep<unknown> | undefined;
    const fullLists: __RowsStep<unknown>[] = [];
    for (const { step } of this.dependents) {
      if (step instanceof __RowsStep) {
        if (step.forDirectDependencies) direct = true;
        step.deliveryStep = step.findDeliveryStep();
        if (step.deliveryStep === undefined) {
          hasFull = true;
          if (step.layerPlan.deferBoundaryDepth <= this.layerPlan.depth)
            upfrontFull = true;
        } else {
          hasStream = true;
        }
        const { ancestry } = step.layerPlan;
        let repeats = false;
        let crossesMutation = false;
        for (let i = this.layerPlan.depth + 1; i < ancestry.length; i++) {
          const { reason } = ancestry[i];
          if (
            reason.type === "subscription" ||
            reason.type === "combined" ||
            (reason.type === "listItem" && reason.stream !== undefined)
          ) {
            repeats = true;
            break;
          }
          if (reason.type === "mutationField") {
            crossesMutation = true;
          }
        }
        readers += repeats ? Infinity : 1;
        // Directive inputs are either literals or reads of coerced operation
        // variables. A deferred target can first run long after preparation.
        for (const { step: target } of step.dependents) {
          if (!(target instanceof __ListDeliveryStep)) continue;
          for (const demand of target.demands) {
            if (demand?.initialCountStepId == null) continue;
            const input = this.operationPlan.stepTracker.getStepById(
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
        if (!repeats && !crossesMutation) {
          if (step.deliveryStep === undefined) {
            fullLists.push(step);
          } else if (
            step.layerPlan.deferBoundaryDepth <= this.layerPlan.depth
          ) {
            initialRows ??= step;
          }
        }
      } else if (step instanceof __DataStep) {
        const key = step.key as CollectionDataKey<TData>;
        step.hint = this.dataHint?.(key) ?? "complete";
        const uses = step.planReads();
        dataUses.set(step, uses);
        for (const layer of uses) {
          if (!independentDataGroup(layer, this.layerPlan)) continue;
          const group = layer.ancestry[layer.deferBoundaryDepth];
          if (step.hint === "complete")
            deferredGroups.set(group, "afterComplete");
          else if (step.hint === "firstItem" && !deferredGroups.has(group))
            deferredGroups.set(group, "afterFirstPage");
        }
      }
      positions.push(step.id);
    }
    if (direct && readers > 1) {
      // Even streams can read the completed arrays through __ListDeliveryStep.
      for (const { step } of this.dependents) {
        if (step instanceof __RowsStep) step.sharedRows = "full";
      }
      initialRows = undefined;
      readers = 1;
    } else if (initialRows !== undefined) {
      // A deferred full list can drain the initial stream's reader after the
      // prefix is delivered. Only group rows steps that execute once here.
      for (const step of fullLists) {
        if (step.layerPlan.deferBoundaryDepth > this.layerPlan.depth) {
          initialRows.sharedRows = "stream";
          step.sharedRows = "full";
          const layer = step.layerPlan;
          if (layer.reason.type === "defer") {
            (layer.materializeCollectionIds ??= []).push(this.id);
          }
          readers--;
        }
      }
    } else if (fullLists.length > 1) {
      for (const step of fullLists) step.sharedRows = "full";
      readers -= fullLists.length - 1;
    }
    let mode: CollectionMode;
    if (readers === 0) mode = "noPages";
    else if (upfrontFull || !hasStream) mode = "materializeOnly";
    else if (hasFull) mode = "streamAndMaterialize";
    else mode = readers === 1 ? "streamOnly" : "streamWithReplay";

    // Schedule each delivery group, then keep the earliest use of each key.
    // A defer inside an item cannot wait for the stream that spawned the item.
    for (const [step, uses] of dataUses) {
      const key = step.key as CollectionDataKey<TData>;
      for (const layer of uses) {
        let phase: CollectionDataPhase = "any";
        if (initialRows !== undefined || upfrontFull) {
          if (independentDataGroup(layer, this.layerPlan)) {
            const group = layer.ancestry[layer.deferBoundaryDepth];
            phase = deferredGroups.get(group) ?? "any";
          } else if (step.hint === "firstItem") {
            phase = "afterFirstPage";
          }
        }
        const previous = dataKeys.get(key);
        if (
          previous === undefined ||
          phase === "any" ||
          previous === "afterComplete"
        )
          dataKeys.set(key, phase);
      }
    }
    // A defer can wait passively for an active sibling stream. Keep it runnable
    // if it can open another reader or start materializing this collection.
    if (initialRows !== undefined && deferredGroups.size > 0) {
      const waiting = new Set<LayerPlan>();
      for (const [step, uses] of dataUses) {
        if (
          dataKeys.get(step.key as CollectionDataKey<TData>) !== "afterComplete"
        )
          continue;
        for (const layer of uses)
          waiting.add(layer.ancestry[layer.deferBoundaryDepth]);
      }
      for (const { step } of this.dependents) {
        if (step instanceof __RowsStep) {
          for (const ancestor of step.layerPlan.ancestry)
            waiting.delete(ancestor);
        }
      }
      for (const group of waiting)
        (group.waitForCollectionIds ??= []).push(this.id);
    }
    if (this.prefixLength === 0) {
      for (const phase of dataKeys.values()) {
        if (phase === "afterFirstPage") {
          this.prefixLength = 1;
          break;
        }
      }
    }
    this.preparation = { mode, dataKeys, maxPrefixLength: this.prefixLength };
    if (readers > 1) {
      const layers = (this.readerLayers = new Set<number>());
      for (const { step } of this.dependents) {
        if (step instanceof __RowsStep) {
          recordReaderLayers(layers, step.layerPlan, this.layerPlan);
        }
      }
    }
    this.readers = readers;
    this.collectionPositions = positions;
    super.finalize();
  }

  /** @internal */
  _receiveCollection(
    source: MaterializableCollectionSpec<TItem, TData, TMeta>,
    details: ExecutionDetails,
  ) {
    if (
      !this.operationPlan.hasIncrementalDelivery &&
      source.onPrepare === undefined &&
      source.onClose === undefined &&
      source.onDestroy === undefined &&
      source instanceof SinglePageCollection &&
      source.getFirstPage === SinglePageCollection.prototype.getFirstPage &&
      source.getData === SinglePageCollection.prototype.getData
    ) {
      details.extra._requestContext.throwIfAborted();
      if (source.count !== details.count)
        throw new Error("Invalid collection batch length");
      return details.indexMap((index) => ({ execution: source, index }));
    }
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
      prefixLength === this.preparation.maxPrefixLength
        ? this.preparation
        : { ...this.preparation, maxPrefixLength: prefixLength },
      this.collectionPositions,
      details.extra._bucket.sharedState.collectionScope,
      this.readers,
      this.isSyncAndSafe ? this : undefined,
      this.readerLayers,
    );
    return details.indexMap((index) => ({ execution, index }));
  }
}

/** Identify announcements that can still lead to another rows selection.
 * A combined layer can be reached through any of its parents. */
function recordReaderLayers(
  layers: Set<number>,
  layer: LayerPlan,
  producer: LayerPlan,
): void {
  if (layer === producer || layers.has(layer.id)) return;
  layers.add(layer.id);
  const reason = layer.reason;
  if (reason.type === "combined") {
    for (const parent of reason.parentLayerPlans) {
      recordReaderLayers(layers, parent, producer);
    }
  } else if (reason.type !== "root") {
    recordReaderLayers(layers, reason.parentLayerPlan, producer);
  }
}

/** Raw list items for consumers that supply their own item plan. */
export function collectionRows<TItem>(
  producer: MaterializableCollectionStep<TItem, any, any>,
): __RowsStep<TItem> {
  return producer.operationPlan.cacheStep(
    producer,
    "collection.items",
    null,
    () => new __RowsStep<TItem>(producer),
  );
}

type SinglePage = SinglePageCollection<any, any, any, any>;
type SelectionSource = CollectionExecution | SinglePage;
type SelectionPosition = {
  readonly execution: SelectionSource;
  readonly index: number;
};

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
    execution: SelectionSource,
    details: ExecutionDetails,
  ): PromiseOrDirect<readonly ExecutionResultValue<TValue>[]>;

  private read(execution: SelectionSource, details: ExecutionDetails) {
    const producer = this.dependencies[0];
    if (execution instanceof SinglePageCollection) {
      details.extra._requestContext.throwIfAborted();
      const values = this.select(execution, details);
      if (producer.isSyncAndSafe && isPromiseLike(values)) {
        consume(values);
        throw new Error(
          `${producer} must supply its collection values synchronously`,
        );
      }
      return values;
    }
    if (details.extra._bucket.layerPlan !== producer.layerPlan) {
      return this.select(execution, details);
    }
    try {
      const values = this.select(execution, details);
      if (isPromiseLike(values)) {
        return Promise.resolve(values).finally(() => execution.finish(this.id));
      }
      execution.finish(this.id);
      return values;
    } catch (error) {
      execution.finish(this.id);
      throw error;
    }
  }

  execute(
    details: ExecutionDetails<[SelectionPosition]>,
  ): PromiseOrDirect<readonly ExecutionResultValue<TValue>[]> {
    const positions = details.values[0];
    const first = positions.at(0).execution;
    if (details.count === 1 && first.count === 1) {
      return this.read(first, details);
    }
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
      const values = this.read(first, details);
      if (direct && first.count === details.count) return values;
      const project = (rows: readonly ExecutionResultValue<TValue>[]) =>
        details.indexMap((i) => rows[positions.at(i).index]);
      return isPromiseLike(values) ? values.then(project) : project(values);
    }
    const reads = new Map<
      SelectionSource,
      readonly ExecutionResultValue<TValue>[] | undefined
    >();
    let pending: PromiseLike<void>[] | undefined;
    for (let i = 0; i < details.count; i++) {
      const { execution } = positions.at(i);
      if (reads.has(execution)) continue;
      const fail = (error: Error) => {
        reads.set(execution, arrayOfLength(execution.count, flagError(error)));
      };
      try {
        const values = this.read(execution, details);
        if (isPromiseLike(values)) {
          reads.set(execution, undefined);
          (pending ??= []).push(
            values.then((rows) => {
              reads.set(execution, rows);
            }, fail),
          );
        } else {
          reads.set(execution, values);
        }
      } catch (error) {
        fail(error);
      }
    }
    const project = () =>
      details.indexMap((i) => {
        const pos = positions.at(i);
        return reads.get(pos.execution)![pos.index];
      });
    return pending === undefined
      ? project()
      : Promise.all(pending).then(project);
  }
}

/** @internal */
export class __MetaStep<TMeta> extends CollectionSelectionStep<TMeta> {
  protected select(execution: SelectionSource) {
    return arrayOfLength(execution.count, execution.meta);
  }
}

function independentDataGroup(layer: LayerPlan, producer: LayerPlan) {
  if (
    layer.deferBoundaryDepth <= producer.depth ||
    layer.ancestry[layer.deferBoundaryDepth].reason.type !== "defer"
  ) {
    return false;
  }
  for (let i = producer.depth + 1; i < layer.ancestry.length; i++) {
    const { reason } = layer.ancestry[i];
    if (reason.type === "listItem" && reason.stream !== undefined) {
      return false;
    }
  }
  return true;
}

/** @internal */
export class __DataStep<TValue> extends CollectionSelectionStep<TValue> {
  hint: CollectionDataHint = "complete";
  /** Populate this selector in these buckets when its uses are all delayed. */
  readLayers: Set<LayerPlan> | undefined;
  planReads() {
    const layers = this.operationPlan.stepTracker.consumerLayers(this);
    if (layers.size === 0) layers.add(this.layerPlan);
    for (const layer of layers) {
      if (layer.deferBoundaryDepth <= this.layerPlan.depth) return layers;
    }
    const reads = (this.readLayers = new Set<LayerPlan>());
    for (const layer of layers) {
      // A descendant can copy its ancestor’s result. Other consumers populate
      // the selector locally, after their own bucket’s positions are known.
      if (
        layer.ancestry.some(
          (ancestor) => ancestor !== layer && layers.has(ancestor),
        )
      )
        continue;
      reads.add(layer);
      (layer.collectionDataSteps ??= []).push(this);
    }
    return layers;
  }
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
  protected select(execution: SelectionSource) {
    return (
      execution instanceof SinglePageCollection
        ? execution.getData(this.key)
        : execution.readData(this.key)
    ) as PromiseOrDirect<readonly ExecutionResultValue<TValue>[]>;
  }
}

/** @internal */
export class __RowsStep<TItem> extends CollectionSelectionStep<
  readonly TItem[] | null
> {
  forDirectDependencies = false;
  sharedRows: "stream" | "full" | null = null;
  deliveryStep: __ListDeliveryStep | undefined = undefined;

  deduplicatedWith(replacement: this) {
    if (this.forDirectDependencies) replacement.forDirectDependencies = true;
  }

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

  protected select(
    execution: SelectionSource,
    details: ExecutionDetails<[CollectionPosition]>,
  ) {
    if (execution instanceof SinglePageCollection) return execution.rows();
    const scope = details.extra._bucket.sharedState.collectionScope;
    if (this.sharedRows === "full") return execution.fullRows(scope);
    const reader = execution.openReader(
      scope,
      this.sharedRows === "stream",
      details,
    );
    const limit =
      this.deliveryStep?.initialCount(details.extra._bucket) ?? Infinity;
    const rows = reader.take(limit);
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
