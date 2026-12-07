import type { FlaggedValue } from "./error.ts";
import type { ExecutionResultValue, PromiseOrDirect } from "./interfaces.ts";

export type CollectionDataKey<TData> = keyof TData & string;
export type CollectionDataHint = "immediate" | "firstItem" | "complete";

export type CollectionDataPhase = "any" | "afterFirstPage" | "afterComplete";
export type CollectionMode =
  | "noPages"
  | "materializeOnly"
  | "streamOnly"
  | "streamWithReplay"
  | "streamAndMaterialize";

export interface CollectionPreparation<TData> {
  readonly mode: CollectionMode;
  readonly dataKeys: ReadonlyMap<CollectionDataKey<TData>, CollectionDataPhase>;
  /** Upper bound on the first page's requiredPrefixLength for this invocation. */
  readonly maxPrefixLength: number;
}

/** The page can arrive asynchronously. Its item arrays must contain resolved values. */
export type CollectionPageEntry<TItem> =
  | readonly ExecutionResultValue<TItem>[]
  | null
  | FlaggedValue<Error>;

export interface CollectionPage<TItem> {
  readonly results: readonly CollectionPageEntry<TItem>[];
  /** Called detached, at most once for this page. */
  readonly next:
    | false
    | ((
        this: void,
        options: CollectionPageDemand,
      ) => PromiseOrDirect<CollectionPage<TItem>>);
}

export interface CollectionPageDemand {
  /** Advisory total across every list. Infinity asks to finish before dependents execute. */
  readonly targetItemCount: number | null;
}

export interface CollectionFirstPageDemand extends CollectionPageDemand {
  /** Minimum per open list. Zero requests presence. */
  readonly requiredPrefixLength: number;
}

export interface MaterializableCollectionSpec<
  TItem,
  TData = object,
  TMeta = undefined,
> {
  readonly meta?: TMeta;
  getFirstPage(
    options: CollectionFirstPageDemand,
  ): PromiseOrDirect<CollectionPage<TItem>>;
  getData?<TKey extends CollectionDataKey<TData>>(
    key: TKey,
  ): PromiseOrDirect<readonly ExecutionResultValue<TData[TKey]>[]>;
  onPrepare?(options: CollectionPreparation<TData>): void;
  onClose?(): void;
  onDestroy?(): void;
}
