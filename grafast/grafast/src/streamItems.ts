import type { RequestTools } from "./bucket.ts";
import type { Step } from "./step.ts";
import { consume, terminateIterable } from "./utils.ts";

export function listStreamRequested(step: Step, request: RequestTools) {
  const conditions = step._listStreamConditions;
  return (
    conditions === true ||
    (conditions !== null &&
      conditions.some((name) => request.variableValues[name] !== false))
  );
}

class MaterializedList {
  private result: Promise<unknown[]> | null = null;
  private iterator: AsyncIterator<unknown> | Iterator<unknown> | null = null;
  private closing: Promise<void> | null = null;
  private readonly cancel: () => void;
  private readonly source: AsyncIterable<unknown> | Iterable<unknown>;
  private readonly request: RequestTools;
  private readonly chargeRows: boolean;
  constructor(
    source: AsyncIterable<unknown> | Iterable<unknown>,
    request: RequestTools,
    chargeRows: boolean,
  ) {
    this.source = source;
    this.request = request;
    this.chargeRows = chargeRows;
    this.cancel = () => consume(this.close());
    if (request.abortSignal.aborted) {
      this.cancel();
    } else {
      request.abortSignal.addEventListener("abort", this.cancel, {
        once: true,
      });
    }
  }

  read() {
    return (this.result ??= this.collect());
  }

  private close() {
    return (this.closing ??= (async () => {
      if (this.iterator === null) {
        terminateIterable(this.source);
      } else {
        await this.iterator.return?.();
      }
    })());
  }

  private async collect() {
    const rows: unknown[] = [];
    const { abortSignal } = this.request;
    try {
      abortSignal.throwIfAborted();
      const iterator = (this.iterator =
        Symbol.asyncIterator in this.source
          ? this.source[Symbol.asyncIterator]()
          : this.source[Symbol.iterator]());
      for (;;) {
        const result = await iterator.next();
        abortSignal.throwIfAborted();
        if (result.done) {
          break;
        }
        if (this.chargeRows) {
          this.request.retainStreamRows(1);
        }
        rows.push(result.value);
      }
    } catch (e) {
      await this.close();
      throw e;
    } finally {
      abortSignal.removeEventListener("abort", this.cancel);
    }
    return rows;
  }
}

// Batch caches may return the same loader result for several parent indices,
// including in later buckets. Retain one replayable result per source.
const cachedLists = new WeakMap<
  RequestTools,
  WeakMap<AsyncIterable<unknown>, MaterializedList>
>();

export function readCachedList(
  source: AsyncIterable<unknown>,
  request: RequestTools,
  chargeRows: boolean,
) {
  let lists = cachedLists.get(request);
  if (lists === undefined) {
    lists = new WeakMap();
    cachedLists.set(request, lists);
  }
  let list = lists.get(source);
  if (list === undefined) {
    list = new MaterializedList(source, request, chargeRows);
    lists.set(source, list);
  }
  return list.read();
}
