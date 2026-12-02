import type { FlaggedValue } from "../error.ts";
import { flagError, isFlaggedValue } from "../error.ts";
import type { ExecutionResultValue, PromiseOrDirect } from "../interfaces.ts";
import type {
  CollectionPage,
  CollectionPageEntry,
  CollectionPages,
} from "../materializableCollection.ts";
import { arrayOfLength, isPromiseLike } from "../utils.ts";
import { EMPTY_ROWS, STREAM_BATCH_TARGET } from "./ListDelivery.ts";

const AWAITING_FIRST = 0;
const HAS_FIRST = 1;
const CLOSED = 2;
type ListState = typeof AWAITING_FIRST | typeof HAS_FIRST | typeof CLOSED;

/** A single traversal. Buffer a source page until every row has been handed off. */
export class CollectionReader<TItem> {
  private source: CollectionPages<TItem> | null;
  private readonly states: ListState[];
  private open: number;
  private buffered: readonly CollectionPageEntry<TItem>[] | null = null;
  private readonly offsets: number[];
  private started = false;
  private missingFirst: number;
  private firstReady: PromiseWithResolvers<void> | undefined;
  private complete: PromiseWithResolvers<void> | undefined;

  /** The caller has established that this sibling traversal can advance
   * independently of the deferred data selection. */
  whenCheap(hint: "firstItem" | "complete") {
    if (this.source === null) return null;
    if (hint === "firstItem") {
      return this.missingFirst === 0
        ? null
        : (this.firstReady ??= Promise.withResolvers<void>()).promise;
    }
    return this.open === 0
      ? null
      : (this.complete ??= Promise.withResolvers<void>()).promise;
  }

  pending: PromiseLike<unknown> | null = null;
  pendingLimit: number | null = 0;

  private onClose: (() => void) | undefined;

  claim: (() => void) | undefined;

  constructor(
    source: CollectionPages<TItem>,
    count: number,
    onClose?: () => void,
    claim?: () => void,
  ) {
    this.onClose = onClose;
    this.claim = claim;
    this.source = source;
    this.states = arrayOfLength(count, AWAITING_FIRST);
    this.open = this.missingFirst = count;
    this.offsets = arrayOfLength(count, 0);
  }

  hasMore(index: number): boolean {
    if (this.source === null) return false;
    const entry = this.buffered?.[index];
    return (
      this.states[index] !== CLOSED ||
      (Array.isArray(entry) && this.offsets[index] < entry.length)
    );
  }

  close(): void {
    const source = this.source;
    if (source !== null) {
      this.source = null;
      this.firstReady?.resolve();
      this.complete?.resolve();
      this.claim = undefined;
      this.buffered = null;
      try {
        source.close?.();
      } catch (error) {
        console.error("Error closing collection reader", error);
      } finally {
        const onClose = this.onClose;
        this.onClose = undefined;
        onClose?.();
      }
    }
  }

  /** Deliver the buffered remainder or one source-chosen page. */
  nextBatch() {
    return this.take(null);
  }

  /** Zero checks presence, a finite limit fills the prefix, and Infinity drains. */
  take(
    limit: number | null,
    needsFirstItem = false,
  ): PromiseOrDirect<readonly CollectionPageEntry<TItem>[]> {
    const count = this.states.length;
    const result: CollectionPageEntry<TItem>[] = arrayOfLength(
      count,
      EMPTY_ROWS,
    );
    const prefixLength =
      limit === null || limit === Infinity
        ? null
        : Math.max(limit, needsFirstItem ? 1 : 0);

    const failOpen = (error: Error) => {
      const failure = flagError(error);
      for (let i = 0; i < count; i++) {
        if (this.states[i] !== CLOSED) {
          result[i] = failure;
          this.states[i] = CLOSED;
        }
      }
      this.open = 0;
      this.close();
      return result;
    };

    const accept = (page: CollectionPage<TItem>) => {
      if (this.source === null) return;
      const { done, results } = page;
      if (
        typeof done !== "boolean" ||
        !Array.isArray(results) ||
        results.length !== count
      )
        throw new Error("Invalid collection page or batch length");
      let contributed = false;
      for (let i = 0; i < count; i++) {
        const entry = results[i];
        if (this.states[i] === CLOSED) {
          this.offsets[i] = Array.isArray(entry) ? entry.length : 0;
          continue;
        }
        this.offsets[i] = 0;
        if (
          this.states[i] === AWAITING_FIRST &&
          (done ||
            !Array.isArray(entry) ||
            entry.length > 0 ||
            (!this.started && prefixLength !== null && prefixLength > 0))
        ) {
          this.states[i] = HAS_FIRST;
          if (--this.missingFirst === 0) this.firstReady?.resolve();
        }
        if (Array.isArray(entry)) {
          if (entry.length > 0) contributed = true;
          if (
            !done &&
            (this.started ||
              prefixLength === null ||
              entry.length >= prefixLength)
          )
            continue;
        } else if (entry === null) {
          if (!this.started) result[i] = null;
        } else if (isFlaggedValue(entry as FlaggedValue)) {
          result[i] = entry;
        } else {
          throw new Error("Invalid collection page entry");
        }
        this.states[i] = CLOSED;
        this.open--;
      }
      if (!contributed && this.open > 0 && (this.started || prefixLength !== 0))
        throw new Error("Collection page made no progress");
      if (this.open === 0) this.complete?.resolve();
      this.buffered = results;
      this.started = true;
    };

    const advance = (): PromiseOrDirect<CollectionPageEntry<TItem>[]> => {
      try {
        while (this.source !== null) {
          if (this.buffered !== null) {
            let capacity = limit === null ? STREAM_BATCH_TARGET : Infinity;
            let surplus = false;
            for (let i = 0; i < count; i++) {
              const entry = this.buffered[i];
              const offset = this.offsets[i];
              if (!Array.isArray(entry) || offset === entry.length) continue;
              const length = Math.min(
                entry.length - offset,
                capacity,
                limit ?? Infinity,
              );
              if (length > 0) {
                const end = offset + length;
                if (result[i] === EMPTY_ROWS) {
                  result[i] =
                    offset === 0 &&
                    end === entry.length &&
                    (limit !== Infinity || this.states[i] === CLOSED)
                      ? entry
                      : entry.slice(offset, end);
                } else {
                  const dest = result[i] as ExecutionResultValue<TItem>[];
                  for (let j = offset; j < end; j++) dest.push(entry[j]);
                }
                this.offsets[i] = end;
                capacity -= length;
              }
              if (this.offsets[i] < entry.length) surplus = true;
            }
            if (!surplus) {
              this.buffered = null;
              if (this.open === 0) this.close();
            }
            if (limit !== Infinity || this.source === null) break;
          }
          const page = this.source.getNextPage({
            requiredPrefixLength: this.started ? null : prefixLength,
            targetItemCount: limit === Infinity ? Infinity : null,
          });
          if (isPromiseLike(page)) {
            return Promise.resolve(page)
              .then(accept)
              .then(advance)
              .catch(failOpen);
          }
          accept(page);
        }
        return result;
      } catch (error) {
        return failOpen(error as Error);
      }
    };
    const resultOrPromise = advance();
    if (!isPromiseLike(resultOrPromise)) return resultOrPromise;
    this.pendingLimit = prefixLength ?? limit;
    const pending = Promise.resolve(resultOrPromise).finally(() => {
      this.pending = null;
    });
    this.pending = pending;
    return pending;
  }
}
