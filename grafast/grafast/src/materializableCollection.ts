import type { FlaggedValue } from "./error.ts";
import type { ExecutionResultValue, PromiseOrDirect } from "./interfaces.ts";

export type CollectionDataKey<TData> = keyof TData & string;
export type CollectionDataHint = "immediate" | "firstItem" | "complete";

export interface CollectionPreparation<TData> {
  readonly pageReaders: "none" | "one" | "many";
  readonly dataKeys: ReadonlySet<CollectionDataKey<TData>>;
}

/** The page can arrive asynchronously. Its item arrays must contain resolved values. */
export type CollectionPageEntry<TItem> =
  | readonly ExecutionResultValue<TItem>[]
  | null
  | FlaggedValue<Error>;

export interface CollectionPage<TItem> {
  /** Close every open list after appending this page. */
  readonly done: boolean;
  readonly results: readonly CollectionPageEntry<TItem>[];
}

export interface CollectionPages<TItem> {
  getNextPage(options: {
    /** Minimum per list on the first read. Zero requests presence. */
    readonly requiredPrefixLength: number | null;
    /** Soft aggregate target. Infinity requests full materialization now. */
    readonly targetItemCount: number | null;
  }): PromiseOrDirect<CollectionPage<TItem>>;
  close?(): void;
}

export interface MaterializableCollectionSpec<
  TItem,
  TData = object,
  TMeta = undefined,
> {
  readonly meta?: TMeta;
  pages(): CollectionPages<TItem>;
  getData?<TKey extends CollectionDataKey<TData>>(
    key: TKey,
  ): PromiseOrDirect<readonly ExecutionResultValue<TData[TKey]>[]>;
  onPrepare?(options: CollectionPreparation<TData>): void;
  onClose?(): void;
  onDestroy?(): void;
}
