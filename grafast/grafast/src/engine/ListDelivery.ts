import type { PromiseOrDirect } from "../interfaces.ts";
import type { CollectionPageEntry } from "../materializableCollection.ts";

export const $$listContinuation = Symbol("listContinuation");

export interface ListDelivery {
  claim?(): void;
  take(
    limit: number,
    partial?: boolean,
  ): PromiseOrDirect<readonly CollectionPageEntry<any>[]>;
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
  private offset: number;
  constructor(initialCount: number) {
    this.offset = initialCount;
  }
  prefix(items: any[], index: number): InitialList {
    this.lists[index] = items;
    const prefix: InitialList = items.slice(0, this.offset);
    prefix[$$listContinuation] = { delivery: this, index };
    return prefix;
  }
  take(limit: number) {
    const offset = this.offset;
    this.offset += limit;
    return this.lists.map((list) => list.slice(offset, this.offset));
  }
  hasMore(index: number) {
    return this.offset < this.lists[index].length;
  }
  close() {
    this.lists.length = 0;
  }
}
