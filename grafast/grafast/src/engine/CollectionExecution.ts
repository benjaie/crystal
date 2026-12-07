import { flagError } from "../error.ts";
import type { PromiseOrDirect } from "../interfaces.ts";
import type {
  CollectionDataHint,
  CollectionFirstPageDemand,
  CollectionPage,
  CollectionPreparation,
  MaterializableCollectionSpec,
} from "../materializableCollection.ts";
import { arrayOfLength, isPromiseLike } from "../utils.ts";
import { CollectionReader } from "./CollectionReader.ts";

export interface CollectionPosition {
  readonly execution: CollectionExecution;
  readonly index: number;
}

const executionsBySignal = new WeakMap<AbortSignal, Set<CollectionExecution>>();

/** Temporary ownership while one batch is being projected. After output
 * planning, only the announced stream and defer positions can still run. */
export class CollectionScope {
  owned: Set<CollectionExecution> | undefined;
  readers: Set<CollectionReader<any>> | undefined;

  finish() {
    if (this.readers !== undefined) {
      for (const reader of this.readers) reader.close();
    }
    if (this.owned !== undefined) {
      for (const execution of this.owned) execution.finishScope();
    }
  }
}

export class CollectionExecution {
  readonly count: number;
  private source: MaterializableCollectionSpec<any, any, any> | null;
  private readonly live: Set<CollectionExecution>;
  private readonly readers = new Set<CollectionReader<any>>();
  private readonly data = new Map<
    string,
    PromiseOrDirect<readonly unknown[]>
  >();
  // Undefined until the first traversal opens, null after it closes.
  private primary: CollectionReader<any> | null | undefined;
  private primaryClaimed = false;
  private sharedRows: CollectionReader<any> | undefined;
  private holds = 0;
  private firstPage:
    | ((
        options: CollectionFirstPageDemand,
      ) => PromiseOrDirect<CollectionPage<any>>)
    | undefined;
  private readonly minimumPrefix: number;
  private prepared = false;
  private closed = false;
  private pendingCalls = 0;
  private readonly scope: CollectionScope;
  private readonly pending: Set<number>;

  constructor(
    source: MaterializableCollectionSpec<any, any, any>,
    count: number,
    signal: AbortSignal,
    preparation: CollectionPreparation<any>,
    positions: readonly number[],
    scope: CollectionScope,
    minimumPrefix = 0,
    replayReaders = preparation.pageReaders === "many" ? Infinity : 1,
  ) {
    this.scope = scope;
    this.count = count;
    this.source = source;
    this.minimumPrefix = minimumPrefix;
    const readFirst = (options: CollectionFirstPageDemand) =>
      source.getFirstPage(options);
    if (replayReaders > 1) {
      const replay = this.sharePage(readFirst);
      let remaining = replayReaders;
      this.firstPage = (options) => {
        if (--remaining === 0) this.firstPage = undefined;
        return replay(options);
      };
    } else if (preparation.pageReaders !== "none") {
      this.firstPage = (options) => {
        this.firstPage = undefined;
        return readFirst(options);
      };
    }
    this.pending = new Set(positions);
    let live = executionsBySignal.get(signal);
    if (live === undefined) {
      live = new Set();
      executionsBySignal.set(signal, live);
      signal.addEventListener(
        "abort",
        () => {
          for (const execution of live!) execution.destroy();
        },
        { once: true },
      );
    }
    this.live = live;
    if (signal.aborted) {
      this.destroy();
      signal.throwIfAborted();
    }
    live.add(this);
    (scope.owned ??= new Set()).add(this);
    try {
      if (source.onPrepare !== undefined) {
        this.prepared = true;
        source.onPrepare(preparation);
      }
      signal.throwIfAborted();
      if (positions.length === 0) this.close();
    } catch (error) {
      this.destroy();
      throw error;
    }
  }

  private observe<T>(result: PromiseOrDirect<T>): PromiseOrDirect<T> {
    if (!isPromiseLike(result)) return result;
    this.pendingCalls++;
    return Promise.resolve(result).finally(() => {
      this.pendingCalls--;
      if (this.closed && this.pendingCalls === 0) this.destroy();
    });
  }

  /** Each reader advances over the same pages. A continuation caches its own
   * result, so consuming it never retains the page that supplied it. */
  private sharePage<TOptions>(
    read: (options: TOptions) => PromiseOrDirect<CollectionPage<any>>,
  ): (options: TOptions) => PromiseOrDirect<CollectionPage<any>> {
    let cached: PromiseOrDirect<CollectionPage<any>> | undefined;
    const share = ({
      results,
      next,
    }: CollectionPage<any>): CollectionPage<any> => ({
      results,
      next: next === false ? false : this.sharePage(next),
    });
    return (options) => {
      if (cached !== undefined) return cached;
      try {
        const result = read(options);
        return (cached = isPromiseLike(result)
          ? result.then(share)
          : share(result));
      } catch (error) {
        return (cached = {
          results: arrayOfLength(this.count, flagError(error as Error)),
          next: false,
        });
      }
    };
  }

  get meta() {
    return this.source!.meta;
  }

  readData(
    key: string,
    hint: CollectionDataHint,
    independentDefer = false,
  ): PromiseOrDirect<readonly unknown[]> {
    const cached = this.data.get(key);
    if (cached !== undefined) return cached;
    const primary = this.primary;
    if (
      independentDefer &&
      this.primaryClaimed &&
      primary != null &&
      (hint === "complete" || hint === "firstItem")
    ) {
      const ready = primary.whenCheap(hint);
      if (ready !== null)
        return ready.then(() => this.readData(key, "immediate"));
    }
    const validate = (values: readonly unknown[]) => {
      if (!Array.isArray(values) || values.length !== this.count) {
        throw new Error(
          "Collection data must have one entry per execution input",
        );
      }
      return values;
    };
    const failure = (error: Error) =>
      arrayOfLength(this.count, flagError(error));
    let result: PromiseOrDirect<readonly unknown[]>;
    try {
      let ready: PromiseLike<unknown> | null = null;
      if (hint !== "immediate") {
        if (
          primary?.pending != null &&
          (hint !== "firstItem" || primary.pendingLimit !== 0) &&
          (hint !== "complete" || primary.pendingLimit === Infinity)
        ) {
          ready = primary.pending;
        }
      }
      const read = () => {
        const source = this.source;
        if (this.closed || source === null)
          throw new Error("Collection is closed");
        return source.getData === undefined
          ? arrayOfLength(this.count, undefined)
          : this.observe(source.getData(key));
      };
      const values = ready === null ? read() : ready.then(read);
      result = isPromiseLike(values)
        ? Promise.resolve(values).then(validate).catch(failure)
        : validate(values);
    } catch (error) {
      result = failure(error as Error);
    }
    this.data.set(key, result);
    return result;
  }

  openReader(
    scope: CollectionScope,
    inProducerGroup = true,
    retainRows = false,
  ): CollectionReader<any> {
    const reader = new CollectionReader(
      {
        getFirstPage: (options) => {
          if (this.firstPage === undefined)
            throw new Error("Collection first page unavailable");
          return this.firstPage(options);
        },
      },
      this.count,
      () => {
        scope.readers?.delete(reader);
        this.readers.delete(reader);
        if (this.primary === reader) this.primary = null;
        this.checkFinished();
      },
      () => {
        scope.readers?.delete(reader);
        if (inProducerGroup && this.primary === reader)
          this.primaryClaimed = true;
      },
      this.minimumPrefix,
      (result) => this.observe(result),
    );
    if (retainRows) {
      reader.retainRows();
      this.sharedRows = reader;
    }
    if (this.primary === undefined) this.primary = reader;
    this.readers.add(reader);
    (scope.readers ??= new Set()).add(reader);
    return reader;
  }

  fullRows(scope: CollectionScope) {
    // The stream can have been skipped before its rows step ran.
    const reader = this.sharedRows ?? this.openReader(scope, false, true);
    return reader.fullRows();
  }

  finish(position: number) {
    this.pending.delete(position);
    this.checkFinished();
  }

  retain() {
    this.holds++;
  }

  release() {
    this.holds--;
    this.checkFinished();
  }

  finishScope() {
    this.pending.clear();
    this.scope.owned?.delete(this);
    this.checkFinished();
  }

  private checkFinished() {
    if (this.holds === 0 && this.pending.size === 0 && this.readers.size === 0)
      this.close();
  }

  private notifyClose() {
    if (this.closed) return;
    this.closed = true;
    if (this.prepared) {
      try {
        this.source?.onClose?.();
      } catch (error) {
        console.error("Error closing materializable collection", error);
      }
    }
  }

  private close() {
    this.notifyClose();
    if (this.pendingCalls === 0) this.destroy();
  }

  destroy() {
    this.notifyClose();
    const source = this.source;
    if (source === null) return;
    this.source = null;
    this.firstPage = undefined;
    this.scope.owned?.delete(this);
    this.live.delete(this);
    this.data.clear();
    this.sharedRows?.releaseRows();
    this.sharedRows = undefined;
    for (const reader of this.readers) reader.releaseRows();
    try {
      source.onDestroy?.();
    } catch (error) {
      console.error("Error destroying materializable collection", error);
    }
  }
}
