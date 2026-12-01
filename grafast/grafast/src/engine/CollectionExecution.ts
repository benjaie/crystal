import { flagError } from "../error.ts";
import type { PromiseOrDirect } from "../interfaces.ts";
import type {
  CollectionDataHint,
  CollectionPreparation,
  MaterializableCollection,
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
  private source: MaterializableCollection<any, any, any> | null;
  private readonly live: Set<CollectionExecution>;
  private readonly readers = new Set<CollectionReader<any>>();
  private readonly data = new Map<
    string,
    PromiseOrDirect<readonly unknown[]>
  >();
  private holds = 0;
  private readonly scope: CollectionScope;
  private readonly pending: Set<number>;

  constructor(
    source: MaterializableCollection<any, any, any>,
    count: number,
    signal: AbortSignal,
    preparation: CollectionPreparation<any>,
    positions: readonly number[],
    scope: CollectionScope,
  ) {
    this.scope = scope;
    this.count = count;
    this.source = source;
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
      source.onPrepare?.(preparation);
      if (positions.length === 0) this.destroy();
    } catch (error) {
      this.destroy();
      throw error;
    }
  }

  get meta() {
    return this.source!.meta;
  }

  readData(
    key: string,
    hint: CollectionDataHint,
  ): PromiseOrDirect<readonly unknown[]> {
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
      let ready: PromiseLike<unknown> | null = null;
      if (hint !== "immediate") {
        for (const reader of this.readers) {
          if (reader.pending === null) continue;
          if (hint === "firstItem" && reader.pendingLimit === 0) continue;
          if (hint === "complete" && reader.pendingLimit !== Infinity) continue;
          ready = reader.pending;
          break;
        }
      }
      const read = () => this.source!.getData(key);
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

  openReader(scope: CollectionScope): CollectionReader<any> {
    const reader = new CollectionReader(
      this.source!.pages(),
      this.count,
      () => {
        scope.readers?.delete(reader);
        this.readers.delete(reader);
        this.checkFinished();
      },
      () => {
        scope.readers?.delete(reader);
      },
    );
    this.readers.add(reader);
    (scope.readers ??= new Set()).add(reader);
    return reader;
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
      this.destroy();
  }

  destroy() {
    const source = this.source;
    if (source === null) return;
    this.source = null;
    this.scope.owned?.delete(this);
    this.live.delete(this);
    this.data.clear();
    for (const reader of this.readers) reader.close();
    try {
      source.onDestroy?.();
    } catch (error) {
      console.error("Error destroying materializable collection", error);
    }
  }
}
