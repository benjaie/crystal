import type { Bucket, BucketInputs, RequestTools } from "../bucket.ts";
import { NO_FLAGS } from "../constants.ts";
import type { PromiseOrDirect } from "../interfaces.ts";
import { consume, isPromiseLike } from "../utils.ts";
import type {
  CollectionExecution,
  CollectionScope,
} from "./CollectionExecution.ts";
import {
  batchExecutionValue,
  copyBucketInputs,
  executeBucket,
  newBucket,
} from "./executeBucket.ts";
import type { LayerPlan } from "./LayerPlan.ts";

/** Positions within a source list and within the item bucket receiving them. */
export interface StreamItemRange {
  position: StreamItemReplay;
  first: number;
  offset: number;
  length: number;
}

interface SavedRange {
  snapshot: StreamBatchInputs;
  offset: number;
  length: number;
}
/** The shared bucket can finish before a delayed branch selects data on a GMC
 * created inside it. Keep only the collections the branch needs until its
 * own scope takes over. */
class StreamBatchInputs {
  readonly values: PromiseOrDirect<BucketInputs>;
  private held: Set<CollectionExecution> | undefined;
  private released = false;

  constructor(
    work: Bucket,
    execution: PromiseOrDirect<void>,
    ids: readonly number[],
    offset: number,
    length: number,
  ) {
    const capture = (): BucketInputs => {
      const saved: Bucket["store"] = new Map();
      let flagUnion = NO_FLAGS;
      for (const id of ids) {
        const value = work.store.get(id)!;
        let ev = value;
        if (value.isBatch && length !== work.size) {
          ev = batchExecutionValue([]);
          for (let i = 0; i < length; i++) {
            flagUnion |= ev._copyResult(i, value, offset + i);
          }
        } else if (work.flagUnion !== NO_FLAGS) {
          flagUnion |= ev._getStateUnion();
        }
        saved.set(id, ev);
        if (
          !this.released &&
          work.layerPlan.sharedStreamItems!.collectionIds.has(id)
        ) {
          const count = ev.isBatch ? length : 1;
          for (let i = 0; i < count; i++) {
            if (ev._flagsAt(i) !== NO_FLAGS) continue;
            const collection: CollectionExecution = ev.at(i).execution;
            const held = (this.held ??= new Set());
            if (!held.has(collection)) {
              held.add(collection);
              collection.retain();
            }
          }
        }
      }
      return {
        size: length,
        store: saved,
        flagUnion,
        polymorphicPathList:
          length === work.size
            ? work.polymorphicPathList
            : work.polymorphicPathList.slice(offset, offset + length),
      };
    };
    this.values = isPromiseLike(execution)
      ? execution.then(capture)
      : capture();
    if (isPromiseLike(this.values)) consume(this.values);
  }

  transfer(scope: CollectionScope, finished: boolean) {
    if (this.held !== undefined) {
      for (const collection of this.held) scope.borrow(collection);
    }
    if (finished) this.release();
  }

  release() {
    this.released = true;
    if (this.held !== undefined) {
      for (const collection of this.held) collection.release();
      this.held = undefined;
    }
  }
}

type Queue = Map<number, SavedRange>;
interface Target {
  holds: number;
  queue: Queue;
}

/** Each announced path holds only the targets reachable from that path and
 * only for its original collection input. The initial bucket can still add
 * announcements until its scope finishes. */
export class StreamItemReplay {
  private preparing = true;
  private readonly targets = new Map<LayerPlan, Target>();
  private readonly targetsByLayer: ReadonlyMap<number, readonly LayerPlan[]>;
  constructor(targetsByLayer: ReadonlyMap<number, readonly LayerPlan[]>) {
    this.targetsByLayer = targetsByLayer;
  }

  target(layer: LayerPlan, create = this.preparing): Target | undefined {
    let target = this.targets.get(layer);
    if (target === undefined && create) {
      this.targets.set(layer, (target = { holds: 0, queue: new Map() }));
    }
    return target;
  }

  retain(layerId: number) {
    const targets = this.targetsByLayer.get(layerId);
    if (targets !== undefined)
      for (const layer of targets) this.target(layer, true)!.holds++;
  }

  release(layerId: number) {
    const layers = this.targetsByLayer.get(layerId);
    if (layers === undefined) return;
    for (const layer of layers) {
      const target = this.targets.get(layer)!;
      if (--target.holds === 0 && !this.preparing) this.drop(layer, target);
    }
  }

  private drop(layer: LayerPlan, target: Target) {
    this.targets.delete(layer);
    for (const range of target.queue.values()) range.snapshot.release();
  }

  finishScope() {
    this.preparing = false;
    for (const [layer, target] of this.targets) {
      if (target.holds === 0) this.drop(layer, target);
    }
  }
}

export function replayStreamItems(
  host: Bucket,
  ranges: readonly StreamItemRange[],
  request: RequestTools,
): PromiseOrDirect<void> {
  const layer = host.layerPlan;
  const {
    itemLayer: source,
    targets: consumers,
    copyStepIds,
  } = layer.sharedStreamItems!;
  host.store.set(source.rootStep!.id, host.store.get(layer.rootStep!.id)!);

  if (source.phases.length === 0) return;

  const missing: number[] = [];
  const save: StreamItemRange[] = [];
  const reads: Array<{ range: SavedRange; dest: number; length: number }> = [];
  for (const { position, first, offset, length } of ranges) {
    const queue = position.target(layer)?.queue;
    let i = 0;
    while (i < length) {
      const start = first + i;
      const cached = queue?.get(start);
      if (cached === undefined) {
        save.push({
          position,
          first: start,
          offset: missing.length,
          length: length - i,
        });
        for (; i < length; i++) missing.push(offset + i);
      } else {
        const n = Math.min(cached.length, length - i);
        queue!.delete(start);
        if (n < cached.length)
          queue!.set(start + n, {
            snapshot: cached.snapshot,
            offset: cached.offset + n,
            length: cached.length - n,
          });
        reads.push({ range: cached, dest: offset + i, length: n });
        i += n;
      }
    }
  }
  if (missing.length > 0) {
    const indexes = missing.length === host.size ? undefined : missing;
    const store: Bucket["store"] = new Map();
    const work = newBucket(host, {
      layerPlan: source,
      size: missing.length,
      store,
      flagUnion: copyBucketInputs(store, host, copyStepIds, indexes),
      polymorphicPathList:
        indexes === undefined
          ? host.polymorphicPathList
          : missing.map((i) => host.polymorphicPathList[i]),
      polymorphicType: null,
    });
    const execution = executeBucket(work, request, true);
    // Save the columns read by each target. If a batch spans several parent
    // lists, a still-pending list must not retain another list's inputs.
    for (const [target, { copyStepIds: ids }] of consumers) {
      for (const { position, first, offset, length } of save) {
        const queue =
          target === layer ? undefined : position.target(target)?.queue;
        if (target !== layer && queue === undefined) continue;
        const snapshot = new StreamBatchInputs(
          work,
          execution,
          ids,
          offset,
          length,
        );
        const range = { snapshot, offset: 0, length };
        if (queue !== undefined) queue.set(first, range);
        else reads.push({ range, dest: missing[offset], length });
      }
    }
  }
  const waits: PromiseLike<void>[] = [];
  for (const { range, dest, length } of reads) {
    const apply = (inputs: BucketInputs) => {
      for (const [id, ev] of inputs.store) {
        if (!ev.isBatch || (length === host.size && inputs.size === length)) {
          host.store.set(id, ev);
          if (inputs.flagUnion !== NO_FLAGS) {
            host.flagUnion |= ev._getStateUnion();
          }
        } else {
          let copy = host.store.get(id);
          if (copy === undefined)
            host.store.set(id, (copy = batchExecutionValue([])));
          for (let i = 0; i < length; i++) {
            host.flagUnion |= copy._copyResult(dest + i, ev, range.offset + i);
          }
        }
      }
      range.snapshot.transfer(
        host.sharedState.collectionScope,
        length === range.length,
      );
    };
    const values = range.snapshot.values;
    if (isPromiseLike(values)) waits.push(values.then(apply));
    else apply(values);
  }
  if (waits.length > 0) return Promise.all(waits).then(() => {});
}
