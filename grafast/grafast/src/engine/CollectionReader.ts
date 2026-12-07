import type { FlaggedValue } from "../error.ts";
import { flagError, isFlaggedValue } from "../error.ts";
import type { ExecutionResultValue, PromiseOrDirect } from "../interfaces.ts";
import type {
  CollectionPage,
  CollectionPageEntry,
  MaterializableCollectionSpec,
} from "../materializableCollection.ts";
import { arrayOfLength, isPromiseLike } from "../utils.ts";
import { EMPTY_ROWS, STREAM_BATCH_TARGET } from "./ListDelivery.ts";

const AWAITING_FIRST = 0;
const HAS_FIRST = 1;
const CLOSED = 2;
type ListState =
  | typeof AWAITING_FIRST
  | typeof HAS_FIRST
  | typeof CLOSED
  | null
  | FlaggedValue<Error>;

type Rows<T> = readonly ExecutionResultValue<T>[];

/** One source traversal with a delivery offset per parent. Stream-only reads
 * keep one page. A full-list selection retains rows across pages. */
export class CollectionReader<TItem> {
  private source: Pick<
    MaterializableCollectionSpec<TItem>,
    "getFirstPage"
  > | null;
  private closed = false;
  private continuation: CollectionPage<TItem>["next"] = false;
  private readonly minimumPrefix: number;
  private readonly observe:
    | (<T>(result: PromiseOrDirect<T>) => PromiseOrDirect<T>)
    | undefined;
  private readonly states: ListState[];
  private rows: Rows<TItem>[];
  // A negative offset means the stream has consumed the terminal null or error.
  private readonly offsets: number[];
  private open: number;
  private started = false;
  // A stream can deliver something without waiting for the next source page.
  private buffered = false;
  private collecting = false;
  private shared = false;
  private full:
    | PromiseOrDirect<readonly CollectionPageEntry<TItem>[]>
    | undefined;
  private pagePending: PromiseWithResolvers<void> | null = null;
  private pageLimit: number | null = null;
  private missingFirst: number;
  private firstReady: PromiseWithResolvers<void> | undefined;
  private complete: PromiseWithResolvers<void> | undefined;
  private onClose: (() => void) | undefined;
  claim: (() => void) | undefined;

  constructor(
    source: Pick<MaterializableCollectionSpec<TItem>, "getFirstPage">,
    count: number,
    onClose?: () => void,
    claim?: () => void,
    minimumPrefix = 0,
    observe?: <T>(result: PromiseOrDirect<T>) => PromiseOrDirect<T>,
  ) {
    this.minimumPrefix = minimumPrefix;
    this.observe = observe;
    this.onClose = onClose;
    this.claim = claim;
    this.source = source;
    this.states = arrayOfLength(count, AWAITING_FIRST);
    this.rows = arrayOfLength(count, EMPTY_ROWS);
    this.offsets = arrayOfLength(count, 0);
    this.open = this.missingFirst = count;
  }

  get pending() {
    if (this.closed) return null;
    return isPromiseLike(this.full)
      ? this.full
      : (this.pagePending?.promise ?? null);
  }

  get pendingLimit() {
    return this.full === undefined ? this.pageLimit : Infinity;
  }

  whenCheap(hint: "firstItem" | "complete") {
    if (this.closed) return null;
    if (hint === "firstItem") {
      return this.missingFirst === 0
        ? null
        : (this.firstReady ??= Promise.withResolvers<void>()).promise;
    }
    return (this.complete ??= Promise.withResolvers<void>()).promise;
  }

  hasMore(index: number): boolean {
    const offset = this.offsets[index];
    return (
      this.rows.length > 0 &&
      offset >= 0 &&
      (this.states[index] !== CLOSED || offset < this.rows[index].length)
    );
  }

  private closeSource() {
    if (this.closed) return;
    this.closed = true;
    this.continuation = false;
    this.source = null;
    this.firstReady?.resolve();
    this.complete?.resolve();
  }

  /** The list item layer finished consuming. A shared full read can continue. */
  close() {
    if (!this.shared) {
      this.closeSource();
      this.rows = [];
      this.buffered = false;
    }
    this.firstReady?.resolve();
    this.complete?.resolve();
    this.claim = undefined;
    const onClose = this.onClose;
    this.onClose = undefined;
    onClose?.();
  }

  retainRows() {
    this.shared = this.collecting = true;
  }

  releaseRows() {
    this.closeSource();
    this.close();
    this.rows = [];
    this.buffered = false;
    this.full = undefined;
    // Wake both consumers on cancellation even if the source is still doing I/O.
    this.pagePending?.resolve();
  }

  private accept(page: CollectionPage<TItem>, prefix: number | null) {
    if (this.closed) return;
    const { next, results } = page;
    const done = next === false;
    if (
      (!done && typeof next !== "function") ||
      !Array.isArray(results) ||
      results.length !== this.states.length
    )
      throw new Error("Invalid collection page or batch length");
    let progressed = false;
    for (let i = 0; i < results.length; i++) {
      const state = this.states[i];
      if (state !== AWAITING_FIRST && state !== HAS_FIRST) continue;
      const entry = results[i];
      if (!this.collecting) {
        this.rows[i] = EMPTY_ROWS;
        this.offsets[i] = 0;
      }
      if (Array.isArray(entry)) {
        if (entry.length === 0 && !this.started && done) this.rows[i] = entry;
        if (entry.length > 0) {
          progressed = true;
          const rows = this.rows[i];
          if (!this.collecting || rows === EMPTY_ROWS) {
            this.rows[i] = this.collecting && !done ? entry.slice() : entry;
          } else {
            const dest = rows as ExecutionResultValue<TItem>[];
            for (const row of entry) dest.push(row);
          }
        }
        if (done || (prefix !== null && entry.length < prefix)) {
          this.states[i] = CLOSED;
        } else if (entry.length > 0) {
          this.states[i] = HAS_FIRST;
        }
      } else if (entry === null) {
        this.states[i] = this.started ? CLOSED : null;
      } else if (isFlaggedValue(entry as FlaggedValue)) {
        this.states[i] = entry as FlaggedValue<Error>;
      } else {
        throw new Error("Invalid collection page entry");
      }
      const next = this.states[i];
      if (state === AWAITING_FIRST && next !== AWAITING_FIRST) {
        if (--this.missingFirst === 0) this.firstReady?.resolve();
      }
      if (next !== AWAITING_FIRST && next !== HAS_FIRST) {
        this.open--;
        progressed = true;
      }
    }
    if (!progressed && this.open > 0 && prefix !== 0)
      throw new Error("Collection page made no progress");
    this.continuation = next;
    this.buffered = this.started = true;
    if (this.open === 0) this.closeSource();
  }

  private fail(error: Error) {
    if (this.closed) return;
    const failure = flagError(error);
    for (let i = 0; i < this.states.length; i++) {
      if (this.states[i] === AWAITING_FIRST || this.states[i] === HAS_FIRST)
        this.states[i] = failure;
    }
    this.open = 0;
    this.buffered = true;
    this.closeSource();
  }

  private readPage(prefix: number | null, target: number | null) {
    if (this.pagePending !== null) return this.pagePending.promise;
    try {
      const source = this.source;
      const requiredPrefix =
        source === null ? null : Math.max(prefix ?? 0, this.minimumPrefix);
      const next = this.continuation;
      this.source = null;
      this.continuation = false;
      let page: PromiseOrDirect<CollectionPage<TItem>>;
      if (source !== null) {
        page = source.getFirstPage({
          requiredPrefixLength: requiredPrefix!,
          targetItemCount: target,
        });
      } else if (next !== false) {
        page = next({ targetItemCount: target });
      } else {
        throw new Error("Collection continuation already consumed");
      }
      if (this.observe !== undefined) page = this.observe(page);
      if (isPromiseLike(page)) {
        this.pageLimit =
          target === Infinity ? Infinity : (requiredPrefix ?? target);
        const pending = (this.pagePending = Promise.withResolvers<void>());
        void Promise.resolve(page)
          .then((result) => this.accept(result, requiredPrefix))
          .catch((error) => this.fail(error))
          .then(() => {
            this.pagePending = null;
            pending.resolve();
          }, pending.reject);
        return pending.promise;
      }
      this.accept(page, requiredPrefix);
    } catch (error) {
      this.fail(error as Error);
    }
  }

  /** Read synchronous pages inline; stop at the first outstanding I/O. */
  private drainAvailablePages() {
    while (!this.closed) {
      const pending = this.readPage(null, Infinity);
      if (pending !== undefined) return pending;
    }
  }

  private completedLists(): readonly CollectionPageEntry<TItem>[] {
    if (this.open !== 0 || this.rows.length !== this.states.length)
      throw new Error("Collection rows have been released");
    let result: CollectionPageEntry<TItem>[] | undefined;
    for (let i = 0; i < this.states.length; i++) {
      const state = this.states[i];
      if (typeof state !== "number") {
        (result ??= this.rows.slice())[i] = state;
      }
    }
    return result ?? this.rows;
  }

  private async finishDrain(firstPage: Promise<void>) {
    let pending: Promise<void> | undefined = firstPage;
    do {
      await pending;
      pending = this.drainAvailablePages();
    } while (pending !== undefined);
    return this.completedLists();
  }

  fullRows() {
    if (this.full === undefined) {
      this.collecting = true;
      const page = this.drainAvailablePages();
      this.full =
        page === undefined ? this.completedLists() : this.finishDrain(page);
    }
    return this.full;
  }

  nextBatch() {
    return this.take(null);
  }

  take(
    limit: number | null,
    needsFirstItem = false,
  ): PromiseOrDirect<readonly CollectionPageEntry<TItem>[]> {
    if (limit === Infinity) {
      const rows = this.fullRows();
      if (isPromiseLike(rows))
        return rows.then((result) => {
          this.close();
          return result;
        });
      this.close();
      return rows;
    }

    const deliver = () => {
      const result: CollectionPageEntry<TItem>[] = arrayOfLength(
        this.states.length,
        EMPTY_ROWS,
      );
      this.buffered = false;
      let capacity = limit === null ? STREAM_BATCH_TARGET : Infinity;
      for (let i = 0; i < result.length; i++) {
        const offset = this.offsets[i];
        if (offset < 0) continue;
        const rows = this.rows[i];
        const state = this.states[i];
        if (rows !== undefined && offset < rows.length) {
          const end = Math.min(
            rows.length,
            offset + Math.min(limit ?? Infinity, capacity),
          );
          if (end > offset) {
            result[i] =
              offset === 0 &&
              end === rows.length &&
              (!this.collecting || this.open === 0)
                ? rows
                : rows.slice(offset, end);
            capacity -= end - offset;
            this.offsets[i] = end;
          }
          if (end === rows.length && !this.collecting) {
            this.rows[i] = EMPTY_ROWS;
            this.offsets[i] = 0;
          }
          if (end < rows.length || typeof state !== "number")
            this.buffered = true;
        } else if (typeof state !== "number") {
          result[i] = state;
          this.offsets[i] = -1;
        }
      }
      if (!this.buffered && this.open === 0) this.close();
      return result;
    };

    if (!this.buffered && !this.closed) {
      const prefix =
        this.started || limit === null
          ? null
          : Math.max(limit, needsFirstItem ? 1 : 0);
      const pending = this.readPage(prefix, null);
      if (pending !== undefined) return pending.then(deliver);
    }
    return deliver();
  }
}
