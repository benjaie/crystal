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
  /** First parent index represented in the most recent execution batch. */
  readonly batchStart: number;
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
  private readonly lists: (any[] | undefined)[] = [];
  batchStart = 0;
  private index = 0;
  private offset: number;
  private readonly initialCount: number;
  constructor(initialCount: number) {
    this.offset = this.initialCount = initialCount;
  }
  prefix(items: any[], index: number): InitialList {
    this.lists[index] = items;
    const prefix: InitialList = items.slice(0, this.initialCount);
    prefix[$$listContinuation] = { delivery: this, index };
    return prefix;
  }
  nextBatch() {
    this.batchStart = this.index;
    let capacity = STREAM_BATCH_TARGET;
    const entries: (readonly any[])[] = [];
    while (this.index < this.lists.length && capacity > 0) {
      const list = this.lists[this.index];
      if (list !== undefined) {
        const end = Math.min(list.length, this.offset + capacity);
        entries.push(list.slice(this.offset, end));
        capacity -= end - this.offset;
        if (end < list.length) {
          this.offset = end;
          break;
        }
        this.lists[this.index] = undefined;
      } else {
        entries.push(EMPTY_ROWS);
      }
      this.index++;
      this.offset = this.initialCount;
    }
    return entries;
  }
  hasMore(index: number) {
    return index >= this.index;
  }
  close() {
    this.lists.length = 0;
  }
}
