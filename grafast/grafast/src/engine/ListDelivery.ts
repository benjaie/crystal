import type { PromiseOrDirect } from "../interfaces.ts";
import type { CollectionPageEntry } from "../materializableCollection.ts";
import type { ReplayTarget } from "./CollectionExecution.ts";

export const STREAM_BATCH_TARGET = Number(
  typeof process === "undefined"
    ? 1000
    : (process.env.GRAFAST_STREAM_BATCH_TARGET ?? 1000),
);
if (!Number.isSafeInteger(STREAM_BATCH_TARGET) || STREAM_BATCH_TARGET < 1) {
  throw new Error("GRAFAST_STREAM_BATCH_TARGET must be a positive integer");
}
export const EMPTY_ROWS: readonly never[] = Object.freeze([]);

export const $$listContinuation = Symbol("listContinuation");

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
