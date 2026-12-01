import type { FlaggedValue } from "../error.ts";
import { flagError, isFlaggedValue } from "../error.ts";
import type { ExecutionResultValue, PromiseOrDirect } from "../interfaces.ts";
import type {
  CollectionPage,
  CollectionPageEntry,
  CollectionPages,
} from "../materializableCollection.ts";
import { arrayOfLength, isPromiseLike } from "../utils.ts";

const EMPTY_ROWS: readonly never[] = Object.freeze([]);

/** A single traversal. All open parents advance together, including when a
 * producer supplies several delivery batches in one page. */
export class CollectionReader<TItem> {
  private source: CollectionPages<TItem> | null;
  private readonly done: boolean[];
  private open: number;
  private buffered: readonly CollectionPageEntry<TItem>[] | null = null;
  private offset = 0;
  private available = 0;
  private started = false;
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
    this.done = Array<boolean>(count).fill(false);
    this.open = count;
  }

  hasMore(index: number): boolean {
    if (this.source === null) return false;
    const entry = this.buffered?.[index];
    return (
      !this.done[index] || (Array.isArray(entry) && this.offset < entry.length)
    );
  }

  close(): void {
    const source = this.source;
    if (source !== null) {
      this.source = null;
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
  ): PromiseOrDirect<readonly CollectionPageEntry<TItem>[]> {
    const count = this.done.length;
    const result: CollectionPageEntry<TItem>[] = arrayOfLength(
      count,
      EMPTY_ROWS,
    );
    let remaining = limit ?? Infinity;

    const failOpen = (error: Error) => {
      const failure = flagError(error);
      for (let i = 0; i < count; i++) {
        if (!this.done[i]) {
          result[i] = failure;
          this.done[i] = true;
        }
      }
      this.open = 0;
      this.close();
      return result;
    };

    const accept = (page: CollectionPage<TItem>) => {
      if (this.source === null) return;
      const { size, items } = page;
      if (
        items.length !== count ||
        (size !== Infinity && (!Number.isSafeInteger(size) || size < 0)) ||
        (size === 0 && remaining !== 0)
      ) {
        throw new Error("Invalid collection page size or batch length");
      }
      let longest = 0;
      for (let i = 0; i < count; i++) {
        if (this.done[i]) continue;
        const entry = items[i];
        if (Array.isArray(entry)) {
          if (entry.length > size) {
            throw new Error("Collection page entry exceeds its declared size");
          }
          longest = Math.max(longest, entry.length);
        } else if (entry !== null && !isFlaggedValue(entry as FlaggedValue)) {
          throw new Error("Invalid collection page entry");
        }
      }
      // Exclude previously completed indexes even if the source returned
      // additional rows there. Copy only when such rows actually exist.
      let filtered: CollectionPageEntry<TItem>[] | undefined;
      for (let i = 0; i < count; i++) {
        const entry = items[i];
        if (this.done[i]) {
          if (Array.isArray(entry) && entry.length > 0) {
            (filtered ??= items.slice())[i] = null;
          }
          continue;
        }
        if (Array.isArray(entry) && entry.length === size) continue;
        this.done[i] = true;
        this.open--;
        if (entry === null) {
          if (!this.started) result[i] = null;
        } else if (!Array.isArray(entry)) {
          result[i] = entry;
        }
      }
      this.buffered = filtered ?? items;
      this.available = longest;
      this.offset = 0;
      this.started = true;
    };

    const advance = (): PromiseOrDirect<CollectionPageEntry<TItem>[]> => {
      try {
        while (this.source !== null) {
          if (this.buffered !== null) {
            const length = Math.min(this.available - this.offset, remaining);
            const end = this.offset + length;
            for (let i = 0; i < count; i++) {
              const entry = this.buffered[i];
              if (!Array.isArray(entry) || this.offset >= entry.length)
                continue;
              const stop = Math.min(end, entry.length);
              if (stop === this.offset) continue;
              if (result[i] === EMPTY_ROWS) {
                // Return a complete segment directly when nothing else can
                // append to it during this take.
                result[i] =
                  this.offset === 0 &&
                  stop === entry.length &&
                  (this.done[i] || limit === null || remaining === length)
                    ? entry
                    : entry.slice(this.offset, stop);
              } else {
                const dest = result[i] as ExecutionResultValue<TItem>[];
                for (let j = this.offset; j < stop; j++) dest.push(entry[j]);
              }
            }
            remaining -= length;
            this.offset = end;
            if (end === this.available) this.buffered = null;
            if (this.buffered === null && this.open === 0) this.close();
            if (
              remaining === 0 ||
              this.source === null ||
              (limit === null && length > 0)
            )
              break;
          }
          const page = this.source.getNextPage({
            sizeHint: limit === null ? null : remaining,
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
    this.pendingLimit = limit;
    const pending = Promise.resolve(resultOrPromise).finally(() => {
      this.pending = null;
    });
    this.pending = pending;
    return pending;
  }
}
