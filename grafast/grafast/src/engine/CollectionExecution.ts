import { flagError } from "../error.ts";
import type { PromiseOrDirect } from "../interfaces.ts";
import type {
  CollectionFirstPageDemand,
  CollectionPage,
  CollectionPreparation,
  MaterializableCollectionSpec,
} from "../materializableCollection.ts";
import type { Step } from "../step.ts";
import { arrayOfLength, consume, isPromiseLike } from "../utils.ts";
import { CollectionReader, DISCARDED_ITEMS } from "./CollectionReader.ts";
import type { StreamItemReplay } from "./replayStreamItems.ts";

export interface CollectionPosition {
  readonly execution: CollectionExecution;
  readonly index: number;
}

const executionsBySignal = new WeakMap<AbortSignal, Set<CollectionExecution>>();

/** Temporary ownership while one batch is being projected. After output
 * planning, only the announced stream and defer positions can still run. */
export class CollectionScope {
  owned: Set<CollectionExecution> | undefined;
  replayParents: StreamItemReplay[] | undefined;
  private borrowed: Set<CollectionExecution> | undefined;

  borrow(collection: CollectionExecution) {
    const borrowed = (this.borrowed ??= new Set());
    if (!borrowed.has(collection)) {
      collection.retain();
      borrowed.add(collection);
    }
  }
  readers: Set<CollectionReader<any>> | undefined;

  finish() {
    if (this.replayParents !== undefined) {
      for (const parent of this.replayParents) parent.finishScope();
      this.replayParents = undefined;
    }
    if (this.readers !== undefined) {
      for (const reader of this.readers) reader.close();
    }
    if (this.borrowed !== undefined) {
      for (const collection of this.borrowed) collection.release();
      this.borrowed = undefined;
    }
    if (this.owned !== undefined) {
      for (const execution of this.owned) execution.finishScope();
    }
  }
}

/** A promised spec can arrive after execution has already failed or aborted. */
export function destroyCollection(
  source: MaterializableCollectionSpec<unknown, any, any>,
) {
  try {
    const result = source.onDestroy?.();
    if (isPromiseLike(result)) {
      consume(result);
      throw new Error("Collection onDestroy() must be synchronous");
    }
  } catch (error) {
    console.error("Error destroying materializable collection", error);
  }
}

interface ReplayPosition {
  page: number;
  batch: number;
}

function compareReplayPosition(a: ReplayPosition, b: ReplayPosition): number {
  return a.page === b.page ? a.batch - b.batch : a.page - b.page;
}

/** A target can catch up independently. Beyond the furthest shared batch,
 * every active target must finish projecting before any target advances. A
 * target waiting for a new page has already finished every batch of the old
 * page, including when another target received a smaller initial prefix. */
class CollectionReplay {
  private readonly active = new Set<ReplayPosition>();
  private readonly waiting = new Map<
    ReplayPosition,
    PromiseWithResolvers<void>
  >();
  private readonly latest: ReplayPosition = { page: 0, batch: 0 };
  private ready = 0;

  activate(target: ReplayPosition) {
    if (this.active.has(target)) return;
    this.active.add(target);
    if (compareReplayPosition(target, this.latest) > 0) this.ready++;
  }

  advance(target: ReplayPosition, newPage: boolean): Promise<void> | undefined {
    const wasAhead = compareReplayPosition(target, this.latest) > 0;
    if (newPage) {
      target.page++;
      target.batch = 0;
    } else {
      target.batch++;
    }
    if (compareReplayPosition(target, this.latest) <= 0) return;
    if (!wasAhead && this.active.has(target)) this.ready++;
    if (this.ready === this.active.size) this.advanceReady(target);
    if (compareReplayPosition(target, this.latest) <= 0) return;
    const pending = Promise.withResolvers<void>();
    this.waiting.set(target, pending);
    return pending.promise;
  }

  release(target: ReplayPosition) {
    if (
      this.active.delete(target) &&
      compareReplayPosition(target, this.latest) > 0
    )
      this.ready--;
    this.waiting.get(target)?.resolve();
    this.waiting.delete(target);
    if (this.waiting.size > 0 && this.ready === this.active.size)
      this.advanceReady();
  }

  private advanceReady(request?: ReplayPosition) {
    let next: ReplayPosition | undefined;
    if (this.active.size > 0) {
      for (const position of this.active) {
        if (next === undefined || compareReplayPosition(position, next) < 0)
          next = position;
      }
    } else {
      next = request;
      for (const position of this.waiting.keys()) {
        if (next === undefined || compareReplayPosition(position, next) > 0)
          next = position;
      }
    }
    if (next === undefined) return;
    this.latest.page = next.page;
    this.latest.batch = next.batch;
    this.ready = 0;
    for (const position of this.active) {
      if (compareReplayPosition(position, next) > 0) this.ready++;
    }
    for (const [position, pending] of this.waiting) {
      if (compareReplayPosition(position, next) <= 0) {
        this.waiting.delete(position);
        pending.resolve();
      }
    }
  }
}

export class CollectionExecution {
  readonly count: number;
  private source: MaterializableCollectionSpec<any, any, any> | null;
  private readonly live: Set<CollectionExecution>;
  private readonly readers = new Map<CollectionReader<any>, CollectionScope>();
  private readonly data = new Map<
    string,
    PromiseOrDirect<readonly unknown[]>
  >();
  // Undefined until the first traversal opens, null after it closes.
  private primary: CollectionReader<any> | null | undefined;
  private primaryClaimed = false;
  private readonly replay: CollectionReplay | undefined;
  private reserved: CollectionReader<any> | undefined;
  private readonly preparation: CollectionPreparation<any>;
  private sharedRows: CollectionReader<any> | undefined;
  private holds = 0;
  private pageHolds = 0;
  private anonymousHolds = 0;
  private readonly replayHolds: number[] | undefined;
  private readonly readerLayers: ReadonlySet<number> | undefined;
  private firstPage:
    | ((
        options: CollectionFirstPageDemand,
      ) => PromiseOrDirect<CollectionPage<any>>)
    | undefined;
  private prepared = false;
  private closed = false;
  private pendingCalls = 0;
  private readonly scope: CollectionScope;
  private readonly synchronousProducer: Step | undefined;
  private readonly pending: Set<number>;

  constructor(
    source: MaterializableCollectionSpec<any, any, any>,
    count: number,
    signal: AbortSignal,
    preparation: CollectionPreparation<any>,
    positions: readonly number[],
    scope: CollectionScope,
    replayReaders = 1,
    synchronousProducer?: Step,
    readerLayers?: ReadonlySet<number>,
  ) {
    this.readerLayers = readerLayers;
    this.replayHolds =
      count > 1 &&
      preparation.mode === "streamWithReplay" &&
      readerLayers !== undefined &&
      replayReaders > 1 &&
      replayReaders !== Infinity
        ? arrayOfLength(count, 0)
        : undefined;
    this.scope = scope;
    this.synchronousProducer = synchronousProducer;
    this.count = count;
    this.source = source;
    this.preparation = preparation;
    this.replay =
      preparation.mode === "streamWithReplay"
        ? new CollectionReplay()
        : undefined;
    const readFirst = (options: CollectionFirstPageDemand) => {
      const result = source.getFirstPage(options);
      if (
        synchronousProducer !== undefined &&
        !isPromiseLike(result) &&
        result.next !== false
      )
        throw new Error(
          `${synchronousProducer}.getFirstPage() must return a terminal page when isSyncAndSafe`,
        );
      return result;
    };
    if (replayReaders > 1) {
      const replay = this.sharePage(readFirst);
      let remaining = replayReaders;
      this.firstPage = (options) => {
        if (--remaining === 0) this.firstPage = undefined;
        return replay(options);
      };
    } else if (preparation.mode !== "noPages") {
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
        const result = source.onPrepare(preparation);
        if (isPromiseLike(result)) {
          consume(result);
          throw new Error("Collection onPrepare() must be synchronous");
        }
      }
      signal.throwIfAborted();
      if (positions.length === 0) this.close();
    } catch (error) {
      this.destroy();
      throw error;
    }
  }

  private observe<T>(
    result: PromiseOrDirect<T>,
    method: string,
  ): PromiseOrDirect<T> {
    if (!isPromiseLike(result)) return result;
    this.pendingCalls++;
    const pending = Promise.resolve(result).finally(() => {
      this.pendingCalls--;
      if (this.closed && this.pendingCalls === 0) this.destroy();
    });
    if (this.synchronousProducer !== undefined) {
      consume(pending);
      throw new Error(
        `${this.synchronousProducer}.${method}() must be synchronous when isSyncAndSafe`,
      );
    }
    return pending;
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

  waitForActiveStream() {
    if (this.primaryClaimed) return this.primary!.waitForStream();
  }

  readData(key: string): PromiseOrDirect<readonly unknown[]> {
    const cached = this.data.get(key);
    if (cached !== undefined) return cached;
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
      const phase = this.preparation.dataKeys.get(key);
      if (phase === undefined)
        throw new Error(`Unplanned collection data key: ${key}`);
      let ready: PromiseOrDirect<void> = undefined;
      if (phase !== "any") {
        let reader = this.primary;
        if (reader == null) {
          // A keyed selection can run before the rows step opens its reader.
          reader = this.reserved = this.createReader();
        }
        if (phase === "afterFirstPage") {
          ready = reader.firstPageForData(
            this.preparation.mode === "materializeOnly" ? Infinity : null,
          );
        } else {
          if (
            this.reserved === reader &&
            this.preparation.mode !== "streamOnly"
          )
            reader.retainRows();
          ready = reader.completeForData(this.primaryClaimed);
        }
      }
      const read = () => {
        const source = this.source;
        if (this.closed || source === null)
          throw new Error("Collection is closed");
        return source.getData === undefined
          ? arrayOfLength(this.count, undefined)
          : this.observe(source.getData(key), "getData");
      };
      const values = ready === undefined ? read() : ready.then(read);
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
    retainRows = false,
  ): CollectionReader<any> {
    const reader = this.reserved ?? this.createReader();
    this.reserved = undefined;
    this.readers.set(reader, scope);
    (scope.readers ??= new Set()).add(reader);
    if (retainRows) {
      reader.retainRows();
      this.sharedRows = reader;
    }
    return reader;
  }

  private createReader() {
    const replay = this.replay;
    const target = replay === undefined ? undefined : { page: 0, batch: 0 };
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
        this.readers.get(reader)?.readers?.delete(reader);
        this.readers.delete(reader);
        if (target !== undefined) replay!.release(target);
        if (this.primary === reader) this.primaryClaimed = false;
        this.checkFinished();
      },
      () => {
        this.readers.get(reader)?.readers?.delete(reader);
        if (target !== undefined) replay!.activate(target);
        if (this.primary === reader) this.primaryClaimed = true;
      },
      this.preparation.maxPrefixLength,
      (result) => this.observe(result, "getFirstPage"),
      target === undefined
        ? undefined
        : (newPage) => replay!.advance(target, newPage),
      this.primary === undefined && this.replayHolds !== undefined
        ? (page) => this.discardSkippedItems(page)
        : undefined,
    );
    if (this.primary === undefined) {
      this.primary = reader;
      for (const phase of this.preparation.dataKeys.values()) {
        if (phase === "afterComplete") {
          reader.keepContinuationForData();
          break;
        }
      }
    }
    return reader;
  }

  fullRows(scope: CollectionScope) {
    // The stream can have been skipped before its rows step ran.
    const reader = this.sharedRows ?? this.openReader(scope, true);
    return reader.fullRows();
  }

  finish(position: number) {
    this.pending.delete(position);
    this.checkFinished();
  }

  /** The primary has its own references to the accepted items. A delayed
   * target at another input position only needs its part of this replay page. */
  private discardSkippedItems(page: {
    results: CollectionPage<any>["results"];
  }) {
    if (
      this.firstPage === undefined ||
      this.anonymousHolds > 0 ||
      this.readers.size !== 1 ||
      !this.readers.has(this.primary!) ||
      this.scope.owned?.has(this)
    )
      return;
    const { results } = page;
    let kept: (typeof results)[number][] | undefined;
    for (let i = 0; i < results.length; i++) {
      const entry = results[i];
      if (
        this.replayHolds![i] === 0 &&
        Array.isArray(entry) &&
        entry.length > 0
      ) {
        (kept ??= results.slice())[i] = DISCARDED_ITEMS;
      }
    }
    // sharePage owns the wrapper. The producer retains ownership of its arrays.
    if (kept !== undefined) page.results = kept;
  }

  retain(layerId?: number, index?: number) {
    this.holds++;
    if (layerId === undefined) this.anonymousHolds++;
    else if (this.readerLayers?.has(layerId)) {
      this.pageHolds++;
      if (this.replayHolds !== undefined) this.replayHolds[index!]++;
    }
  }

  release(layerId?: number, index?: number) {
    this.holds--;
    if (layerId === undefined) this.anonymousHolds--;
    else if (this.readerLayers?.has(layerId)) {
      this.pageHolds--;
      if (this.replayHolds !== undefined) this.replayHolds[index!]--;
    }
    this.checkFinished();
  }

  finishScope() {
    this.pending.clear();
    this.scope.owned?.delete(this);
    this.checkFinished();
  }

  private checkFinished() {
    if (
      this.holds === 0 &&
      this.pending.size === 0 &&
      this.readers.size === 0
    ) {
      this.close();
    } else if (
      this.firstPage !== undefined &&
      this.readerLayers !== undefined &&
      this.pageHolds === 0 &&
      this.primary?.hasReadFirstPage &&
      !this.scope.owned?.has(this)
    ) {
      // Deferred keyed data can still use the primary reader. Only a future
      // item target needs the replay chain starting at the first page.
      this.firstPage = undefined;
    }
  }

  private notifyClose() {
    if (this.closed) return;
    this.closed = true;
    if (this.prepared) {
      try {
        const result = this.source?.onClose?.();
        if (isPromiseLike(result)) {
          consume(result);
          throw new Error("Collection onClose() must be synchronous");
        }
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
    this.primary?.releaseRows();
    this.primary = null;
    this.reserved = undefined;
    this.sharedRows?.releaseRows();
    this.sharedRows = undefined;
    for (const reader of this.readers.keys()) reader.releaseRows();
    destroyCollection(source);
  }
}
