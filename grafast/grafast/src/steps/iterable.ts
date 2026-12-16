import { getAsyncIterator, getIterator } from "iterall";

import { EMPTY_ROWS, STREAM_BATCH_TARGET } from "../engine/ListDelivery.ts";
import { flagError, type FlaggedValue } from "../error.ts";
import type {
  ExecutionDetails,
  ExecutionResultValue,
  PromiseOrDirect,
} from "../interfaces.ts";
import type {
  CollectionFirstPageDemand,
  CollectionPage,
  CollectionPageDemand,
  CollectionPageEntry,
  MaterializableCollectionSpec,
} from "../materializableCollection.ts";
import type { Step } from "../step.ts";
import { timeSource } from "../timeSource.ts";
import {
  appendListItem,
  arrayOfLength,
  isPromiseLike,
  resolveListArray,
} from "../utils.ts";
import { MaterializableCollectionStep } from "./collection.ts";

type IterableInput<T> =
  | readonly PromiseOrDirect<T>[]
  | Iterable<PromiseOrDirect<T>>
  | AsyncIterable<PromiseOrDirect<T>>
  | null
  | undefined;
type SourceIterator<T> =
  | Iterator<PromiseOrDirect<T>>
  | AsyncIterator<PromiseOrDirect<T>>;
type Positions = number | number[];

function storeEntry<T>(
  results: CollectionPageEntry<T>[],
  positions: Positions,
  entry: CollectionPageEntry<T>,
) {
  if (typeof positions === "number") {
    results[positions] = entry;
  } else {
    for (const i of positions) {
      results[i] = entry;
    }
  }
}

function closeIterator<T>(iterator: SourceIterator<T>) {
  try {
    const result = iterator.return?.();
    if (isPromiseLike(result))
      void Promise.resolve(result).catch(reportCloseError);
  } catch (error) {
    reportCloseError(error);
  }
}

function reportCloseError(error: unknown) {
  console.error("Error closing iterable collection source", error);
}

/**
 * Adapt ordinary iterable values to a batch-wide collection at a list position.
 * @experimental
 */
export class IterableStep<T> extends MaterializableCollectionStep<T> {
  static $$export = { moduleName: "grafast", exportName: "IterableStep" };

  constructor(source: Step<IterableInput<T>>) {
    super();
    this.addDependency(source);
  }

  deduplicate(peers: this[]) {
    return peers;
  }

  execute({
    count,
    values: [inputs],
    abortSignal,
  }: ExecutionDetails<[IterableInput<T>]>): MaterializableCollectionSpec<T> {
    let active: Map<SourceIterator<T>, Positions> | undefined;
    let sources: typeof inputs | undefined = inputs;
    let closed = false;
    let stream: ReturnType<typeof streamIterators<T>> | undefined;

    function read(
      iterator: SourceIterator<T>,
      size: number,
    ): PromiseOrDirect<readonly ExecutionResultValue<T>[]> {
      const items: ExecutionResultValue<T>[] = [];
      let promises: PromiseLike<void>[] | undefined;
      while (!closed && items.length < size) {
        const entry = iterator.next();
        if (isPromiseLike(entry)) return readAsync(entry);
        if (entry.done) {
          active!.delete(iterator);
          break;
        }
        promises = appendListItem(items, entry.value, promises);
      }
      return promises === undefined
        ? items
        : Promise.all(promises).then(() => items);

      async function readAsync(
        pending: PromiseLike<IteratorResult<PromiseOrDirect<T>>>,
      ) {
        let entry = await pending;
        for (;;) {
          if (entry.done) {
            active!.delete(iterator);
            break;
          }
          promises = appendListItem(items, entry.value, promises);
          if (closed || items.length >= size) break;
          entry = await iterator.next();
        }
        if (promises !== undefined) await Promise.all(promises);
        return items;
      }
    }

    function getFirstPage({
      requiredPrefixLength,
      targetItemCount,
    }: CollectionFirstPageDemand): PromiseOrDirect<CollectionPage<T>> {
      abortSignal.throwIfAborted();
      const size =
        targetItemCount === Infinity ? Infinity : requiredPrefixLength;
      const results: CollectionPageEntry<T>[] = arrayOfLength(count, null);
      let pending: PromiseLike<void>[] | undefined;
      for (let i = 0; i < count; i++) {
        const value = sources!.at(i);
        if (value == null) continue;
        try {
          if (Array.isArray(value)) {
            const items = resolveListArray<T>(value);
            if (isPromiseLike(items)) {
              (pending ??= []).push(
                items.then((rows) => {
                  results[i] = rows;
                }),
              );
            } else {
              results[i] = items;
            }
          } else {
            const iterator =
              typeof value === "object"
                ? (getAsyncIterator(value) ?? getIterator(value))
                : undefined;
            if (iterator == null) {
              throw new Error("Expected an array for list completion.");
            }
            active ??= new Map();
            const positions = active.get(iterator);
            if (positions === undefined) {
              active.set(iterator, i);
            } else if (typeof positions === "number") {
              active.set(iterator, [positions, i]);
            } else {
              positions.push(i);
            }
            if (size === 0) results[i] = EMPTY_ROWS;
          }
        } catch (error) {
          results[i] = flagError(error as Error);
        }
      }
      sources = undefined;
      if (size > 0 && active !== undefined) {
        const fail = (
          iterator: SourceIterator<T>,
          positions: Positions,
          error: Error,
        ) => {
          if (active!.delete(iterator)) closeIterator(iterator);
          storeEntry(results, positions, flagError(error));
        };
        for (const [iterator, positions] of active) {
          try {
            const items = read(iterator, size);
            if (isPromiseLike(items)) {
              (pending ??= []).push(
                items.then(
                  (rows) => storeEntry(results, positions, rows),
                  (error) => fail(iterator, positions, error),
                ),
              );
            } else {
              storeEntry(results, positions, items);
            }
          } catch (error) {
            fail(iterator, positions, error as Error);
          }
        }
      }
      const finish = (): CollectionPage<T> => ({
        results,
        next: active === undefined || active.size === 0 ? false : next,
      });
      return pending === undefined
        ? finish()
        : Promise.all(pending).then(finish);
    }

    function next(demand: CollectionPageDemand) {
      stream = streamIterators(count, active!);
      active = undefined;
      return stream.next(demand);
    }

    return {
      getFirstPage,
      onDestroy() {
        closed = true;
        sources = undefined;
        stream?.destroy();
        if (active !== undefined) {
          for (const iterator of active.keys()) closeIterator(iterator);
          active.clear();
        }
      },
    };
  }
}

const STREAM_BATCH_MS = 100;

interface Source<T> {
  iterator: SourceIterator<T> | undefined;
  positions: Positions;
  reading: boolean;
  items: ExecutionResultValue<T>[] | undefined;
  error: FlaggedValue<Error> | undefined;
}

/**
 * A single deadline covers all iterators. Each pending read belongs to its
 * source, so a slow iterator can span many pages without accumulating listeners.
 */
function streamIterators<T>(
  count: number,
  active: Map<SourceIterator<T>, Positions>,
) {
  const sources = new Set<Source<T>>();
  for (const [iterator, positions] of active) {
    sources.add({
      iterator,
      positions,
      reading: false,
      items: undefined,
      error: undefined,
    });
  }
  let deadline = 0;
  let target = 0;
  let size = 0;
  let progressed = false;
  let pendingReads = 0;
  let waiting: PromiseWithResolvers<CollectionPage<T>> | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;

  function ready() {
    return size >= target || (progressed && timeSource.now() >= deadline);
  }

  async function pull(source: Source<T>) {
    const { positions } = source;
    const copies = typeof positions === "number" ? 1 : positions.length;
    pendingReads++;
    source.reading = true;
    try {
      do {
        const read = source.iterator!.next();
        const entry = isPromiseLike(read) ? await read : read;
        if (entry.done) {
          source.iterator = undefined;
          progressed = true;
          break;
        }
        let item: ExecutionResultValue<T>;
        try {
          const value = entry.value;
          item = isPromiseLike(value) ? await value : value;
        } catch (error) {
          item = flagError(error as Error);
        }
        if (source.iterator === undefined) break;
        (source.items ??= []).push(item);
        size += copies;
        progressed = true;
      } while (!ready());
    } catch (error) {
      if (source.iterator !== undefined) {
        const iterator = source.iterator;
        source.iterator = undefined;
        source.error = flagError(error as Error);
        closeIterator(iterator);
        progressed = true;
      }
    }
    source.reading = false;
    pendingReads--;
    if (waiting !== undefined && (pendingReads === 0 || ready())) {
      finish();
    }
  }

  function finish(): CollectionPage<T> {
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    // A read that completes between pages can buffer its item, but must stop.
    target = 0;
    size = 0;
    progressed = false;
    const results: CollectionPageEntry<T>[] = arrayOfLength(count, null);
    for (const source of sources) {
      const { positions, items, error } = source;
      const done = source.iterator === undefined;
      const entry = items ?? error ?? (done ? null : EMPTY_ROWS);
      storeEntry(results, positions, entry);
      source.items = undefined;
      if (done) {
        // The items take this page. The next page can report closure (the
        // default null entry) or the saved failure even if no sibling advances.
        if (items !== undefined) progressed = true;
        if (items === undefined || error === undefined) sources.delete(source);
      }
    }
    const page: CollectionPage<T> = {
      results,
      next: sources.size === 0 ? false : next,
    };
    waiting?.resolve(page);
    waiting = undefined;
    return page;
  }

  function timeout() {
    deadline = 0;
    if (progressed) finish();
  }

  function next({
    targetItemCount,
  }: CollectionPageDemand): PromiseOrDirect<CollectionPage<T>> {
    target = targetItemCount ?? STREAM_BATCH_TARGET;
    deadline = timeSource.now() + STREAM_BATCH_MS;
    for (const source of sources) {
      if (ready()) break;
      if (!source.reading && source.iterator !== undefined) void pull(source);
    }
    if (pendingReads === 0 || sources.size === 0 || ready()) {
      return finish();
    }
    waiting = Promise.withResolvers<CollectionPage<T>>();
    timer = setTimeout(timeout, deadline - timeSource.now());
    return waiting.promise;
  }

  function destroy() {
    for (const source of sources) {
      const iterator = source.iterator;
      source.iterator = undefined;
      source.items = undefined;
      if (iterator !== undefined) closeIterator(iterator);
    }
    sources.clear();
    if (waiting !== undefined) finish();
  }

  return { next, destroy };
}

/** @experimental */
export function iterable<T>(source: Step<IterableInput<T>>) {
  return new IterableStep(source);
}
