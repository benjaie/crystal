import type { PromiseOrDirect } from "../interfaces.ts";
import type { CollectionPageEntry } from "../materializableCollection.ts";

export const STREAM_BATCH_TARGET = 1000;
export const EMPTY_ROWS: readonly never[] = Object.freeze([]);

export const $$listContinuation = Symbol("listContinuation");

/** An active reader participating in the shared page/batch barrier. */
export interface ReplayTarget {
  readonly group: object;
  suspend(): void;
  resume(): void;
}

export interface ReplayAncestors {
  readonly target: ReplayTarget;
  readonly parent: ReplayAncestors | undefined;
}

export interface ListDelivery {
  readonly replayTarget?: ReplayTarget;
  claim?(): void;
  /** A replay target waits for its peers before reserving execution capacity. */
  waitForBatch?(): Promise<void> | undefined;
  nextBatch(): PromiseOrDirect<readonly CollectionPageEntry<any>[]>;
  hasMore(index: number): boolean;
  close(): void;
}

export interface ListContinuation {
  readonly delivery: ListDelivery;
  readonly index: number;
}

export type InitialList = any[] & { [$$listContinuation]?: ListContinuation };

/** Arrays already owned by the executor need only an offset for later pulls. */
export class ArrayDelivery implements ListDelivery {
  private readonly lists: any[][] = [];
  private readonly offsets: number[] = [];
  private readonly initialCount: number;
  constructor(initialCount: number) {
    this.initialCount = initialCount;
  }
  prefix(items: any[], index: number): InitialList {
    this.lists[index] = items;
    this.offsets[index] = this.initialCount;
    const prefix: InitialList = items.slice(0, this.initialCount);
    prefix[$$listContinuation] = { delivery: this, index };
    return prefix;
  }
  nextBatch() {
    let capacity = STREAM_BATCH_TARGET;
    return this.lists.map((list, i) => {
      const offset = this.offsets[i];
      if (capacity === 0 || offset === list.length) return EMPTY_ROWS;
      const end = Math.min(list.length, offset + capacity);
      this.offsets[i] = end;
      capacity -= end - offset;
      return list.slice(offset, end);
    });
  }
  hasMore(index: number) {
    return this.offsets[index] < this.lists[index].length;
  }
  close() {
    this.lists.length = this.offsets.length = 0;
  }
}
