import type { FlaggedValue } from "./error.ts";
import type { ExecutionResultValue, PromiseOrDirect } from "./interfaces.ts";

export const $$materializableCollection = Symbol("materializableCollection");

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

interface MaterializableCollectionOptions<TItem, TData, TMeta> {
  readonly meta: TMeta;
  pages(): CollectionPages<TItem>;
  getData<TKey extends CollectionDataKey<TData>>(
    key: TKey,
  ): PromiseOrDirect<readonly ExecutionResultValue<TData[TKey]>[]>;
  onPrepare?(options: CollectionPreparation<TData>): void;
  onDestroy?(): void;
}

/** One collection per successful invocation of a collection-producing step. */
export class MaterializableCollection<
  TItem,
  TData = object,
  TMeta = undefined,
> {
  static $$export = {
    moduleName: "grafast",
    exportName: "MaterializableCollection",
  };
  readonly [$$materializableCollection] = true;
  readonly meta: TMeta;
  readonly pages: MaterializableCollectionOptions<TItem, TData, TMeta>["pages"];
  readonly getData: MaterializableCollectionOptions<
    TItem,
    TData,
    TMeta
  >["getData"];
  readonly onPrepare: MaterializableCollectionOptions<
    TItem,
    TData,
    TMeta
  >["onPrepare"];
  readonly onDestroy: MaterializableCollectionOptions<
    TItem,
    TData,
    TMeta
  >["onDestroy"];

  constructor(options: MaterializableCollectionOptions<TItem, TData, TMeta>) {
    this.meta = options.meta;
    this.pages = options.pages;
    this.getData = options.getData;
    this.onPrepare = options.onPrepare;
    this.onDestroy = options.onDestroy;
  }
}
