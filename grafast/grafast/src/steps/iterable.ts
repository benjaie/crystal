import { getAsyncIterator, getIterator } from "iterall";

import { STREAM_BATCH_TARGET } from "../engine/ListDelivery.ts";
import { flagError } from "../error.ts";
import type {
  ExecutionDetails,
  ExecutionResultValue,
  PromiseOrDirect,
} from "../interfaces.ts";
import type {
  CollectionPage,
  CollectionPageDemand,
  CollectionPageEntry,
  MaterializableCollectionSpec,
} from "../materializableCollection.ts";
import type { Step } from "../step.ts";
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

/** Adapt ordinary iterable values to a batch-wide collection at a list position. */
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
    const active = new Map<SourceIterator<T>, Positions>();
    let sources: typeof inputs | undefined = inputs;
    let closed = false;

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
          active.delete(iterator);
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
            active.delete(iterator);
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

    function page(
      first: boolean,
      size: number,
    ): PromiseOrDirect<CollectionPage<T>> {
      abortSignal.throwIfAborted();
      const results: CollectionPageEntry<T>[] = arrayOfLength(count, null);
      let pending: PromiseLike<void>[] | undefined;
      if (first) {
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
              if (typeof value !== "object")
                throw new Error("Expected an array for list completion.");
              const iterator = getAsyncIterator(value) ?? getIterator(value);
              if (iterator == null)
                throw new Error("Expected an array for list completion.");
              const positions = active.get(iterator);
              if (positions === undefined) active.set(iterator, i);
              else if (typeof positions === "number")
                active.set(iterator, [positions, i]);
              else positions.push(i);
            }
          } catch (error) {
            results[i] = flagError(error as Error);
          }
        }
        sources = undefined;
      }
      for (const [iterator, positions] of active) {
        const store = (entry: CollectionPageEntry<T>) => {
          if (typeof positions === "number") results[positions] = entry;
          else for (const i of positions) results[i] = entry;
        };
        const accept = (items: readonly ExecutionResultValue<T>[]) =>
          store(!first && items.length === 0 ? null : items);
        const fail = (error: Error) => {
          if (active.delete(iterator)) closeIterator(iterator);
          store(flagError(error));
        };
        try {
          const items = read(iterator, size);
          if (isPromiseLike(items))
            (pending ??= []).push(items.then(accept, fail));
          else accept(items);
        } catch (error) {
          fail(error as Error);
        }
      }
      const finish = (): CollectionPage<T> => ({
        results,
        next: active.size === 0 ? false : next,
      });
      return pending === undefined
        ? finish()
        : Promise.all(pending).then(finish);
    }

    function next({ targetItemCount }: CollectionPageDemand) {
      return page(
        false,
        Math.max(
          1,
          Math.floor(
            (targetItemCount ?? STREAM_BATCH_TARGET) / Math.max(active.size, 1),
          ),
        ),
      );
    }

    return {
      getFirstPage: ({ requiredPrefixLength, targetItemCount }) =>
        page(
          true,
          targetItemCount === Infinity ? Infinity : requiredPrefixLength,
        ),
      onDestroy() {
        closed = true;
        for (const iterator of active.keys()) closeIterator(iterator);
        active.clear();
      },
    };
  }
}

export function iterable<T>(source: Step<IterableInput<T>>) {
  return new IterableStep(source);
}
