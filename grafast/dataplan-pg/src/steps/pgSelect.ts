import { createHash } from "crypto";
import debugFactory from "debug";
import type {
  CollectionMode,
  CollectionPage,
  CollectionPageEntry,
  ConnectionHandlingResult,
  ConnectionHandlingStep,
  ExecutionDetails,
  ExecutionResultValue,
  MaterializableCollectionSpec,
  Maybe,
  UnbatchedExecutionExtra,
} from "grafast";
import {
  __DataStep,
  __InputListStep,
  __InputObjectStep,
  __InputStaticLeafStep,
  __ItemStep,
  __MetaStep,
  __RowsStep,
  __TrackedValueStep,
  access,
  arrayOfLength,
  ConnectionStep,
  ConstantStep,
  consume,
  DEFAULT_ACCEPT_FLAGS,
  exportAs,
  first,
  flagError,
  inspect,
  isCurrentFieldStreamed,
  isDev,
  isPromiseLike,
  lambda,
  MaterializableCollectionStep,
  reverseArray,
  SafeError,
  SinglePageCollection,
  Step,
  stepAMayDependOnStepB,
  stepAShouldTryAndInlineIntoStepB,
  UnbatchedStep,
} from "grafast";
import type { SQL, SQLable, SQLRawValue } from "pg-sql2";
import sql, { $$symbolToIdentifier, $$toSQL, arraysMatch } from "pg-sql2";

import type { PgCodecAttributes } from "../codecs.ts";
import { listOfCodec, sqlValueWithCodec, TYPES } from "../codecs.ts";
import type {
  PgResource,
  PgResourceParameter,
  PgResourceUnique,
} from "../datasource.ts";
import type { PgExecutorContext } from "../executor.ts";
import { PgExecutor } from "../executor.ts";
import type {
  GetPgResourceAttributes,
  GetPgResourceCodec,
  GetPgResourceRelations,
  PgCodec,
  PgCodecRelation,
  PgGroupSpec,
  PgOrderSpec,
  PgQueryBuilder,
  PgSelectQueryBuilderCallback,
  PgSQLCallbackOrDirect,
  PgTypedStep,
  ReadonlyArrayOrDirect,
} from "../interfaces.ts";
import { parseArray } from "../parseArray.ts";
import { PgLocker } from "../pgLocker.ts";
import type {
  PlantimeEmbeddable,
  RuntimeEmbeddable,
  RuntimeSQLThunk,
} from "../utils.ts";
import {
  getSameLengthArraysMatchFunction,
  runtimeScopedSQL,
} from "../utils.ts";
import { PgClassExpressionStep } from "./pgClassExpression.ts";
import type {
  PgHavingConditionSpec,
  PgWhereConditionSpec,
} from "./pgCondition.ts";
import { PgCondition } from "./pgCondition.ts";
import type { PgCursorDetails } from "./pgCursor.ts";
import { PgCursorStep } from "./pgCursor.ts";
import type { PgSelectSinglePlanOptions } from "./pgSelectSingle.ts";
import { PgSelectSingleStep } from "./pgSelectSingle.ts";
import { pgStepBatchExecutor, pgStepBatchOptions } from "./pgStepBatch.ts";
import type {
  MutablePgStmtCommonQueryInfo,
  PgCollectionData,
  PgStmtCommonQueryInfo,
  PgStmtCompileQueryInfo,
  PgStmtDeferredPlaceholder,
  PgStmtDeferredSQL,
  ResolvedPgStmtCommonQueryInfo,
} from "./pgStmt.ts";
import {
  applyCommonPaginationStuff,
  calculateLimitAndOffsetSQL,
  getUnary,
  makeValues,
  pgDataValue,
  PgStmtBaseStep,
} from "./pgStmt.ts";
import { validateParsedCursor } from "./pgValidateParsedCursor.ts";

// Joins are a combinatorics problem, they're faster in small doses, but as
// they add up they become more expensive. Let's cap it at something
// reasonable.
const AUTO_MAX_INLINE_LEFT_JOINS = 3;
const ALWAYS_ALLOWED = true;
function pageTarget(name: string, fallback: number) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isSafeInteger(value) || value < 1)
    throw new Error(`${name} must be a positive integer`);
  return value;
}
const FIRST_PAGE_ROW_TARGET = pageTarget("DATAPLAN_PG_FIRST_PAGE_ROWS", 10_000);
const CONTINUATION_ROW_TARGET = pageTarget(
  "DATAPLAN_PG_CONTINUATION_PAGE_ROWS",
  50_000,
);

export type PgSelectParsedCursorStep = Step<null | readonly any[]>;

// Maximum identifier length in Postgres is 63 chars, so trim one off. (We
// could do base64... but meh.)
const hash = (text: string): string =>
  createHash("sha256").update(text).digest("hex").slice(0, 63);

const debugPlan = debugFactory("@dataplan/pg:PgSelectStep:plan");
// const debugExecute = debugFactory("@dataplan/pg:PgSelectStep:execute");
const debugPlanVerbose = debugPlan.extend("verbose");
// const debugExecuteVerbose = debugExecute.extend("verbose");

const EMPTY_ARRAY: ReadonlyArray<any> = Object.freeze([]);
type PgSelectPlanJoin =
  | {
      type: "cross";
      from: SQL;
      alias: SQL;
      attributeNames?: SQL;
      lateral?: boolean;
      single?: boolean;
    }
  | {
      type: "inner" | "left" | "right" | "full";
      from: SQL;
      alias: SQL;
      attributeNames?: SQL;
      conditions: SQL[];
      lateral?: boolean;
      single?: boolean;
    };

type PgSelectScopedPlanJoin<TEmbed> = PgSQLCallbackOrDirect<
  PgSelectPlanJoin,
  TEmbed
>;

export type PgSelectIdentifierSpec =
  | {
      step: Step;
      codec: PgCodec;
      matches: (alias: SQL) => SQL;
    }
  | {
      step: PgTypedStep<any>;
      codec?: PgCodec;
      matches: (alias: SQL) => SQL;
    };

export type PgSelectArgumentSpec =
  | {
      step: Step;
      pgCodec: PgCodec<any, any, any, any>;
      name?: string;
    }
  | {
      step: PgTypedStep<any>;
      pgCodec?: never;
      name?: string;
    };

export interface PgSelectArgumentDigest {
  position?: number;
  name?: string;
  placeholder: SQL;
  step?: never;
}

interface PgSelectArgumentBasics {
  position?: number;
  name?: string;
}
interface PgSelectArgumentPlaceholder extends PgSelectArgumentBasics {
  placeholder: SQL;
  step?: never;
  depId?: never;
}
interface PgSelectArgumentUnaryStep extends PgSelectArgumentBasics {
  placeholder?: never;
  step: Step;
}
interface PgSelectArgumentDepId extends PgSelectArgumentBasics {
  placeholder?: never;
  depId: number;
}
export interface PgSelectArgumentRuntimeValue extends PgSelectArgumentBasics {
  placeholder?: never;
  value: unknown;
}

interface QueryValue {
  dependencyIndex: number;
  codec: PgCodec;
  alreadyEncoded: boolean;
}

function assertSensible(step: Step): void {
  if (step instanceof PgSelectStep) {
    throw new Error(
      "You passed a PgSelectStep as an identifier, perhaps you forgot to add `.record()`?",
    );
  }
  if (step instanceof PgSelectSingleStep) {
    throw new Error(
      "You passed a PgSelectSingleStep as an identifier, perhaps you forgot to add `.record()`?",
    );
  }
}

export type PgSelectMode = "normal" | "aggregate" | "mutation";

/**
 * The SQL strategy to use when a PgSelectStep is inlined into its parent, or
 * when a PgSelectStep's children are inlined into it.
 *
 * - `"auto"` - dealers choice (PostGraphile will decide for you - this is the default)
 * - `"forbidden"` - do not inline
 * - `"preferLeftJoin"` - uses a left join for singular records where
 *   possible (does not use it for bulk requests, otherwise the number of rows
 *   returned could multiply up to unmanageable levels)
 * - `"preferSubquery"` - uses a subquery within `SELECT`
 */
// Future strategies could include:
// - innerJoinPreferred (**unsafe** but potentially faster than
//   preferLeftJoin, only use when row is guaranteed to exist - not just by
//   FK, but by RLS also)
export type PgSelectInliningStrategy =
  | "auto"
  | "forbidden"
  | "preferLeftJoin"
  | "preferSubquery";

/**
 * Something that's placeholder/deferredSQL capable; typically a PgSelectStep
 * but not guaranteed.
 */
export type PgRootStep = Step & {
  placeholder(step: PgTypedStep): SQL;
  placeholder(step: Step, codec: PgCodec): SQL;
  deferredSQL($step: Step<SQL>): SQL;
};

export type PgSelectFromOption =
  | SQL
  | { callback: ($select: PgRootStep) => SQL }
  | ((...args: PgSelectArgumentDigest[]) => SQL);

export interface PgSelectOptions<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
> {
  /**
   * Tells us what we're dealing with - data type, columns, where to get it
   * from, what it's called, etc. Many of these details can be overridden
   * below.
   */
  resource: TResource;

  /**
   * The identifiers to limit the results down to just the row(s) you care
   * about.
   *
   * NOTE: this is required because it's a big footgun to omit it by accident,
   * if you truly do not need it (e.g. if you're calling a function with
   * limited results or you really want everything) then you can specify it as
   * an empty array `[]`.
   */
  identifiers: Array<PgSelectIdentifierSpec>;

  /**
   * Set this true if your query includes any `VOLATILE` function (including
   * seemingly innocuous things such as `random()`) otherwise we might only
   * call the relevant function once and re-use the result.
   */
  forceIdentity?: boolean;

  parameters?: readonly PgResourceParameter[];

  /**
   * If your `from` (or resource.from if omitted) is a function, the arguments
   * to pass to the function.
   */
  args?: ReadonlyArray<PgSelectArgumentSpec>;

  /**
   * If you want to build the data in a custom way (e.g. calling a function,
   * selecting from a view, building a complex query, etc) then you can
   * override the `resource.from` here with your own from code. Defaults to
   * `resource.from`.
   */
  from?: PgSelectFromOption;
  /** @internal Used when reconstructing an individual resource row or cloning its select. */
  _fromPreservesResourceKeys?: boolean;
  /**
   * You should never rely on implicit order - use explicit `ORDER BY` (via
   * `$select.orderBy(...)`) instead. However, if you _are_ relying on implicit
   * order in your `from` result (e.g. a subquery or function call that has its
   * own internal ordering), setting this to `true` will prevent PgSelect from
   * inlining some queries (joins) that it thinks might impact the order of
   * results. Setting this to `true` does NOT guarantee that you can rely on
   * your order being maintained, but it does increase the chances.
   */
  hasImplicitOrder?: false;

  /**
   * If you pass a custom `from` (or otherwise want to aid in debugging),
   * passing a custom name can make it easier to follow the SQL/etc that is
   * generated.
   */
  name?: string;

  mode?: PgSelectMode;

  /**
   * If true and this turns into a join it should be a lateral join.
   */
  joinAsLateral?: boolean;

  /** @internal @experimental */
  context?: Step<PgExecutorContext<any>>;
  /** @internal */
  _internalCloneSymbol?: symbol | string;
  /** @internal */
  _internalCloneExecutionAffinity?: symbol | undefined;
  /** @internal */
  _internalCloneAlias?: SQL;
}

type MakeSelectQuery = (options: {
  pageOffset?: number;
  pageSize?: number;
  readKeys?: boolean;
  resume?: boolean;
}) => {
  text: string;
  rawSqlValues: SQLRawValue[];
  identifierIndex: number | null;
};

interface QueryBuildResult {
  meta: Record<string, unknown>;

  // Compile once the execution mode and the batch's row limit are known.
  // Null when pagination metadata alone fully determines the result.
  makeQuery: MakeSelectQuery | null;
  usesIdentifiers: boolean;
  keyStart: number;
  keyLength: number;
  /** The order supports forward keyset pagination across independent reads. */
  canPaginate: boolean;
  visibleBoundaryCount: number | null;

  // If last but not first, reverse order.
  shouldReverseOrder: boolean;

  queryValues: Array<QueryValue>;

  first: Maybe<number>;
  last: Maybe<number>;
  offset: Maybe<number>;
  cursorDetails: PgCursorDetails | undefined;
  groupDetails: PgGroupDetails | undefined;
}

interface PgSelectStepResult extends ConnectionHandlingResult<unknown> {
  hasNextPage: boolean;
  hasPreviousPage: boolean;
  /** a tuple based on what is selected at runtime */
  items: ReadonlyArray<unknown[]>;
  cursorDetails: PgCursorDetails | undefined;
  groupDetails: PgGroupDetails | undefined;
  m: Record<string, unknown>;
}

type PgCollectionMeta = Pick<
  PgSelectStepResult,
  "cursorDetails" | "groupDetails" | "m"
>;
type PgCollection = MaterializableCollectionSpec<
  unknown[],
  PgCollectionData,
  PgCollectionMeta
>;

export interface PgGroupDetails {
  readonly indicies: ReadonlyArray<{
    index: number;
    codec: PgCodec;
  }>;
}

/**
 * This represents selecting from a class-like entity (table, view, etc); i.e.
 * it represents `SELECT <attributes>, <cursor?> FROM <table>`. You can also add
 * `JOIN`, `WHERE`, `ORDER BY`, `LIMIT`, `OFFSET`. You cannot add `GROUP BY`
 * because that would invalidate the identifiers; and as such you can't use
 * `HAVING` or functions that implicitly turn the query into an aggregate. We
 * don't allow `UNION`/`INTERSECT`/`EXCEPT`/`FOR UPDATE`/etc at this time,
 * purely because it hasn't been sufficiently considered.
 */
export class PgSelectStep<
    TResource extends PgResource<
      any,
      any,
      any,
      any,
      any,
      any,
      any
    > = PgResource,
  >
  extends PgStmtBaseStep<PgCollectionMeta>
  implements
    ConnectionHandlingStep<
      any,
      PgSelectSingleStep<TResource> | PgClassExpressionStep<any, TResource>,
      any,
      null | readonly any[]
    >,
    /**
     * @internal PgSelectStep might not always implement PgSelectQueryBuilder;
     * we only use it for internal optimizations (specifically around
     * `.apply(...)`).
     */
    PgSelectQueryBuilder<TResource>
{
  static $$export = {
    moduleName: "@dataplan/pg",
    exportName: "PgSelectStep",
  };

  isSyncAndSafe = false;

  private upfrontRows = false;
  private finalizedQueryInfo!: Omit<
    PgSelectQueryInfo<TResource>,
    "executionDetails"
  >;

  // FROM
  private readonly from: SQL;
  private readonly fromPreservesResourceKeys: boolean;
  private readonly hasImplicitOrder: boolean;

  /**
   * This defaults to the name of the resource but you can override it. Aids
   * in debugging.
   */
  public readonly name: string;
  /**
   * To be used as the table alias, we always use a symbol unless the calling
   * code specifically indicates a string to use.
   */
  private readonly symbol: symbol | string;
  /**
   * Used to indicate that clones and related queries should execute via the
   * same connection to encourage data consistency.
   */
  private executionAffinity: symbol | undefined;
  /**
   * When SELECTs get merged, symbols also need to be merged. The keys in this
   * map are the symbols of PgSelects that don't exist any more, the values are
   * symbols of the PgSelects that they were replaced with (which might also not
   * exist in future, but we follow the chain so it's fine).
   */
  private readonly _symbolSubstitutes = new Map<symbol, symbol>();

  /** = sql.identifier(this.symbol) */
  public readonly alias: SQL;

  /**
   * The resource from which we are selecting: table, view, etc
   */
  public readonly resource: TResource;

  // JOIN

  private relationJoins = new Map<
    keyof GetPgResourceRelations<TResource>,
    SQL
  >();
  private joins: Array<PgSelectPlanJoin> = [];

  // WHERE

  private conditions: SQL[] = [];

  // GROUP BY

  private groups: Array<PgGroupSpec> = [];

  // HAVING

  private havingConditions: SQL[] = [];

  // ORDER BY

  private orders: Array<PgOrderSpec> = [];
  private isOrderUnique: boolean | "resource" = false;

  // LIMIT

  protected firstStepId: number | null = null;
  protected lastStepId: number | null = null;
  protected fetchOneExtra = false;
  /** When using natural pagination, this index is the lower bound (and should be excluded) */
  protected lowerIndexStepId: number | null = null;
  /** When using natural pagination, this index is the upper bound (and should be excluded) */
  protected upperIndexStepId: number | null = null;

  // OFFSET

  protected offsetStepId: number | null = null;

  // CURSORS

  protected beforeStepId: number | null = null;
  protected afterStepId: number | null = null;

  // Connection
  private connectionDepId: number | null = null;

  private applyDepIds: number[] = [];

  // --------------------

  /**
   * Set this true if your query includes any `VOLATILE` function (including
   * seemingly innocuous things such as `random()`) otherwise we might only
   * call the relevant function once and re-use the result.
   */
  public forceIdentity: boolean;

  protected placeholders: Array<PgStmtDeferredPlaceholder> = [];
  protected deferreds: Array<PgStmtDeferredSQL> = [];
  /** Dependency indexes for the equality predicates created from identifiers. */
  private identifierDepIds: number[] = [];
  private fixedPlaceholderValues = new Map<symbol, SQL>();

  /**
   * If true, we don't need to add any of the security checks from the
   * resource; otherwise we must do so. Default false.
   */
  private isTrusted = false;

  /**
   * If true, we know at most one result can be matched for each identifier, so
   * it's safe to do a `LEFT JOIN` without risk of returning duplicates. Default false.
   */
  private isUnique = false;

  /** The SQL strategy we'll use when inlining into our parent. */
  private inliningStrategy: PgSelectInliningStrategy = "auto";

  /** The SQL strategy we'll suggest when child PgSelectSteps inline into us. */
  private childInliningStrategy: PgSelectInliningStrategy = "auto";

  /**
   * If true and this becomes a join during optimisation then it should become
   * a lateral join; e.g. in the following query, the left join must be
   * lateral.
   *
   * ```sql
   * select *
   * from foo
   * left join lateral (
   *   select (foo.col).*
   * ) t
   * on true
   * ```
   */
  private joinAsLateral: boolean;

  /**
   * The list of things we're selecting.
   */
  private selects: Array<SQL> = [];

  /**
   * The id for the PostgreSQL context plan.
   */
  private contextId: number;

  // --------------------

  public readonly mode: PgSelectMode;

  protected locker: PgLocker<this> = new PgLocker(this);

  private _meta: Record<string, any> = Object.create(null);

  /**
   * Hints that **ARE NOT COMPARED FOR DEDUPLICATE** and so can be thrown away
   * completely. Write stuff here at your own risk.
   *
   * @internal
   * @experimental
   */
  public hints: {
    isPgSelectFromRecordOf?: {
      parentId: number;
      expression: SQL;
    };
  } = Object.create(null);

  static clone<TResource extends PgResource<any, any, any, any, any, any, any>>(
    cloneFrom: PgSelectStep<TResource>,
    mode: PgSelectMode = cloneFrom.mode,
  ): PgSelectStep<TResource> {
    // Associate cloned steps to the same connection
    cloneFrom.executionAffinity ??= Symbol(cloneFrom.name);

    const cloneFromMatchingMode = cloneFrom?.mode === mode ? cloneFrom : null;
    const $clone = new PgSelectStep({
      identifiers: [], //We'll overwrite teh result of this in a moment
      args: undefined, // We'll overwrite the result of this in a moment
      context: cloneFrom.getDep(cloneFrom.contextId),

      resource: cloneFrom.resource,
      from: cloneFrom.from,
      _fromPreservesResourceKeys: cloneFrom.fromPreservesResourceKeys,
      ...(cloneFrom.hasImplicitOrder === false
        ? { hasImplicitOrder: cloneFrom.hasImplicitOrder }
        : {}),
      name: cloneFrom.name,
      mode,
      joinAsLateral: cloneFrom.joinAsLateral,
      forceIdentity: cloneFrom.forceIdentity,

      _internalCloneSymbol: cloneFrom.symbol,
      _internalCloneAlias: cloneFrom.alias,
      _internalCloneExecutionAffinity: cloneFrom.executionAffinity,
    });

    if ($clone.dependencyCount !== 1) {
      throw new Error(
        "Should not have any dependencies other than context yet",
      );
    }

    for (let idx = 1; idx < cloneFrom.dependencyCount; idx++) {
      const myIdx = $clone.addDependency({
        ...cloneFrom.getDepOptions(idx),
        skipDeduplication: true,
      });
      if (myIdx !== idx) {
        throw new Error(
          `Failed to clone ${cloneFrom}; dependency indexes did not match: ${myIdx} !== ${idx}`,
        );
      }
    }

    $clone.applyDepIds = [...cloneFrom.applyDepIds];
    $clone.isTrusted = cloneFrom.isTrusted;
    // TODO: should `isUnique` only be set if mode matches?
    $clone.isUnique = cloneFrom.isUnique;
    $clone.inliningStrategy = cloneFrom.inliningStrategy;
    $clone.childInliningStrategy = cloneFrom.childInliningStrategy;

    for (const [k, v] of cloneFrom._symbolSubstitutes) {
      $clone._symbolSubstitutes.set(k, v);
    }

    for (const v of cloneFrom.placeholders) {
      $clone.placeholders.push(v);
    }
    $clone.identifierDepIds = [...cloneFrom.identifierDepIds];
    for (const v of cloneFrom.deferreds) {
      $clone.deferreds.push(v);
    }
    for (const [k, v] of cloneFrom.fixedPlaceholderValues) {
      $clone.fixedPlaceholderValues.set(k, v);
    }
    for (const [k, v] of cloneFrom.relationJoins) {
      $clone.relationJoins.set(k, v);
    }
    for (const v of cloneFrom.joins) {
      $clone.joins.push(v);
    }
    for (const v of cloneFrom.conditions) {
      $clone.conditions.push(v);
    }
    if (cloneFromMatchingMode) {
      for (const v of cloneFromMatchingMode.selects) {
        $clone.selects.push(v);
      }
      for (const v of cloneFromMatchingMode.groups) {
        $clone.groups.push(v);
      }
      for (const v of cloneFromMatchingMode.havingConditions) {
        $clone.havingConditions.push(v);
      }
      for (const v of cloneFromMatchingMode.orders) {
        $clone.orders.push(v);
      }

      $clone.isOrderUnique = cloneFromMatchingMode.isOrderUnique;
      $clone.firstStepId = cloneFromMatchingMode.firstStepId;
      $clone.lastStepId = cloneFromMatchingMode.lastStepId;
      $clone.fetchOneExtra = cloneFromMatchingMode.fetchOneExtra;
      $clone.offsetStepId = cloneFromMatchingMode.offsetStepId;

      // dependencies were already added, so we can just copy the dependency references
      $clone.beforeStepId = cloneFromMatchingMode.beforeStepId;
      $clone.afterStepId = cloneFromMatchingMode.afterStepId;
      $clone.lowerIndexStepId = cloneFromMatchingMode.lowerIndexStepId;
      $clone.upperIndexStepId = cloneFromMatchingMode.upperIndexStepId;
    }

    return $clone;
  }

  _fieldMightStream: boolean;

  constructor(options: PgSelectOptions<TResource>) {
    super();
    this.metaKey = PgExecutor.metaKey;
    if (!options.resource) {
      throw new Error(
        `Resource passed to \`pgSelect(...)\` was ${inspect(options.resource)} - perhaps you used the wrong resource name when looking it up in the registry?`,
      );
    }
    const {
      resource,
      parameters = resource.parameters,
      identifiers,
      args: inArgs,
      from: inFrom = null,
      hasImplicitOrder: inHasImplicitOrder,
      name,
      mode,
      joinAsLateral: inJoinAsLateral = false,
      forceIdentity: inForceIdentity = false,
      context: inContext,

      // Clone only details
      _internalCloneSymbol,
      _internalCloneAlias,
      _internalCloneExecutionAffinity,
    } = options;

    this._fieldMightStream =
      isCurrentFieldStreamed() && !resource.isMutation && !resource.isUnique;

    this.mode = mode ?? "normal";

    this.resource = resource;

    // Since we're applying this to the original it doesn't make sense to
    // also apply it to the clones.
    if (_internalCloneSymbol === undefined) {
      if (this.mode === "aggregate") {
        this.locker.beforeLock("orderBy", () =>
          this.locker.lockParameter("groupBy"),
        );
      }
    }

    this.contextId = this.addUnaryDependency(
      inContext ?? resource.executor.context(),
    );

    this.name = name ?? resource.name;
    this.symbol = _internalCloneSymbol ?? Symbol(this.name);
    this.executionAffinity = _internalCloneExecutionAffinity;
    this.alias = _internalCloneAlias ?? sql.identifier(this.symbol);
    this.hasImplicitOrder = inHasImplicitOrder ?? resource.hasImplicitOrder;
    this.joinAsLateral = inJoinAsLateral ?? !!this.resource.parameters;
    this.forceIdentity = inForceIdentity;

    {
      if (!identifiers) {
        throw new Error("Invalid construction of PgSelectStep");
      }
      identifiers.forEach((identifier) => {
        if (isDev) {
          assertSensible(identifier.step);
        }
        const { step, matches } = identifier;
        const codec =
          identifier.codec || (identifier.step as PgTypedStep<any>).pgCodec;
        const expression = matches(this.alias);
        const placeholder = this.placeholder(step, codec);
        this.identifierDepIds.push(
          this.placeholders[this.placeholders.length - 1].dependencyIndex,
        );
        this.where(sql`${expression} = ${placeholder}`);
      });

      const ourFrom = inFrom ?? resource.from;
      this.fromPreservesResourceKeys =
        options._fromPreservesResourceKeys ?? ourFrom === resource.from;
      this.from = pgFromExpression(this, ourFrom, parameters, inArgs);
    }

    this.peerKey = this.resource.name;

    // Must be the last thing to happen
    this.hasSideEffects = this.mode === "mutation";

    debugPlanVerbose(`%s (%s) constructor (%s)`, this, this.name, this.mode);

    return this;
  }

  public toStringMeta(): string {
    return (
      this.name +
      (this.fetchOneExtra ? "+1" : "") +
      (this.mode === "normal" ? "" : `(${this.mode})`)
    );
  }

  public lock(): void {
    this.locker.lock();
  }

  /** @deprecated Use `setInliningStrategy("forbidden")` */
  public setInliningForbidden(newInliningForbidden = true): this {
    if (newInliningForbidden) {
      this.inliningStrategy = "forbidden";
    } else if (this.inliningStrategy === "forbidden") {
      this.inliningStrategy = "auto";
    }
    return this;
  }

  /** @deprecated Use `getInliningStrategy()` */
  public inliningForbidden(): boolean {
    return this.inliningStrategy === "forbidden";
  }

  public setInliningStrategy(
    newInliningStrategy: PgSelectInliningStrategy,
  ): this {
    this.inliningStrategy = newInliningStrategy;
    return this;
  }

  public getInliningStrategy(): PgSelectInliningStrategy {
    return this.inliningStrategy;
  }

  public setChildInliningStrategy(
    newChildInliningStrategy: PgSelectInliningStrategy,
  ): this {
    this.childInliningStrategy = newChildInliningStrategy;
    return this;
  }

  public getChildInliningStrategy(): PgSelectInliningStrategy {
    return this.childInliningStrategy;
  }

  public setTrusted(newIsTrusted = true): this {
    if (this.locker.locked) {
      throw new Error(`${this}: cannot toggle trusted once plan is locked`);
    }
    this.isTrusted = newIsTrusted;
    return this;
  }

  public trusted(): boolean {
    return this.isTrusted;
  }

  /**
   * Set this true ONLY if there can be at most one match for each of the
   * identifiers. If you set this true when this is not the case then you may
   * get unexpected results during inlining; if in doubt leave it at the
   * default.
   */
  public setUnique(newUnique = true): this {
    if (this.locker.locked) {
      throw new Error(`${this}: cannot toggle unique once plan is locked`);
    }
    this.isUnique = newUnique;
    return this;
  }

  public unique(): boolean {
    return this.isUnique;
  }

  /**
   * Join to a named relationship and return the alias that can be used in
   * SELECT, WHERE and ORDER BY.
   */
  public singleRelation<
    TRelationName extends keyof GetPgResourceRelations<TResource> & string,
  >(relationIdentifier: TRelationName): SQL {
    const relation = this.resource.getRelation(
      relationIdentifier,
    ) as PgCodecRelation;
    if (!relation) {
      throw new Error(
        `${this.resource} does not have a relation named '${String(
          relationIdentifier,
        )}'`,
      );
    }
    if (!relation.isUnique) {
      throw new Error(
        `${this.resource} relation '${String(
          relationIdentifier,
        )}' is not unique so cannot be used with singleRelation`,
      );
    }
    const { remoteResource, localAttributes, remoteAttributes } = relation;

    // Join to this relation if we haven't already
    const cachedAlias = this.relationJoins.get(relationIdentifier);
    if (cachedAlias) {
      return cachedAlias;
    }
    const alias = sql.identifier(Symbol(relationIdentifier as string));
    if (typeof remoteResource.from === "function") {
      throw new Error(
        "Callback sources not currently supported via singleRelation",
      );
    }
    this.joins.push({
      type: "left",
      single: true,
      from: remoteResource.from,
      alias,
      conditions: localAttributes.map(
        (col, i) =>
          sql`${this.alias}.${sql.identifier(
            col as string,
          )} = ${alias}.${sql.identifier(remoteAttributes[i] as string)}`,
      ),
    });
    this.relationJoins.set(relationIdentifier, alias);
    return alias;
  }

  /**
   * @experimental Please use `singleRelation` or `manyRelation` instead.
   */
  public join(spec: PgSelectScopedPlanJoin<this | PlantimeEmbeddable>): void {
    this.joins.push(this.scopedSQL(spec));
  }

  /**
   * Select an SQL fragment, returning the index the result will have.
   *
   * @internal
   */
  public selectAndReturnIndex(
    fragmentOrCb: PgSQLCallbackOrDirect<SQL, this | PlantimeEmbeddable>,
  ): number {
    const fragment = this.scopedSQL(fragmentOrCb);
    if (!this.isArgumentsFinalized) {
      throw new Error("Select added before arguments were finalized");
    }
    // NOTE: it's okay to add selections after the plan is "locked" - lock only
    // applies to which rows are being selected, not what is being queried
    // about the rows.

    // Optimisation: if we're already selecting this fragment, return the existing one.
    const options = {
      symbolSubstitutes: this._symbolSubstitutes,
    };
    // PERF: performance of this sucks at planning time
    const index = this.selects.findIndex((frag) =>
      sql.isEquivalent(frag, fragment, options),
    );
    if (index >= 0) {
      return index;
    }

    return this.selects.push(fragment) - 1;
  }

  private nullCheckIndex: Maybe<number> = undefined;
  /** @internal */
  public getNullCheckIndex(): number | null {
    // PERF: if this isn't coming from a function _and_ it's not being inlined
    // via a left-join or similar then we shouldn't need this and should be
    // able to drop it.
    if (this.nullCheckIndex !== undefined) {
      return this.nullCheckIndex;
    }
    const nullCheckExpression = this.resource.getNullCheckExpression(
      this.alias,
    );
    if (nullCheckExpression) {
      this.nullCheckIndex = this.selectAndReturnIndex(nullCheckExpression);
    } else {
      this.nullCheckIndex = null;
    }
    return this.nullCheckIndex;
  }

  /**
   * Finalizes this instance and returns a mutable clone; useful for
   * connections/etc (e.g. copying `where` conditions but adding more, or
   * pagination, or grouping, aggregates, etc)
   */
  clone(mode?: PgSelectMode): PgSelectStep<TResource> {
    // Prevent any changes to our original to help avoid programming
    // errors.
    this.lock();

    return PgSelectStep.clone(this, mode);
  }

  connectionClone(mode?: PgSelectMode): PgSelectStep<TResource> {
    return this.clone(mode);
  }

  where(
    rawCondition: PgWhereConditionSpec<
      keyof GetPgResourceAttributes<TResource> & string,
      this | PlantimeEmbeddable
    >,
  ): void {
    if (this.locker.locked) {
      throw new Error(
        `${this}: cannot add conditions once plan is locked ('where')`,
      );
    }
    const condition = this.scopedSQL(rawCondition);
    if (sql.isSQL(condition)) {
      this.conditions.push(condition);
    } else {
      switch (condition.type) {
        case "attribute": {
          this.conditions.push(
            this.scopedSQL((sql) =>
              condition.callback(
                sql`${this.alias}.${sql.identifier(condition.attribute)}`,
              ),
            ),
          );
          break;
        }
        default: {
          const never: never = condition.type;
          console.error("Unsupported condition: ", never);
          throw new Error(`Unsupported condition`);
        }
      }
    }
  }

  groupBy(
    group: PgSQLCallbackOrDirect<PgGroupSpec, this | PlantimeEmbeddable>,
  ): void {
    this.locker.assertParameterUnlocked("groupBy");
    if (this.mode !== "aggregate") {
      throw new SafeError(`Cannot add groupBy to a non-aggregate query`);
    }
    this.groups.push(this.scopedSQL(group));
  }

  having(
    rawCondition: PgHavingConditionSpec<
      keyof GetPgResourceAttributes<TResource> & string,
      this | PlantimeEmbeddable
    >,
  ): void {
    if (this.locker.locked) {
      throw new Error(
        `${this}: cannot add having conditions once plan is locked ('having')`,
      );
    }
    if (this.mode !== "aggregate") {
      throw new SafeError(`Cannot add having to a non-aggregate query`);
    }
    const condition = this.scopedSQL(rawCondition);
    if (sql.isSQL(condition)) {
      this.havingConditions.push(condition);
    } else {
      const never: never = condition;
      console.error("Unsupported condition: ", never);
      throw new Error(`Unsupported condition`);
    }
  }

  orderBy(
    order: PgSQLCallbackOrDirect<
      PgOrderSpec<GetPgResourceAttributes<TResource>>,
      this | PlantimeEmbeddable
    >,
  ): void {
    this.locker.assertParameterUnlocked("orderBy");
    this.orders.push(validateOrderSpec(this.scopedSQL(order)));
  }

  setOrderIsUnique(scope?: "resource"): void {
    if (this.locker.locked) {
      throw new Error(`${this}: cannot set order unique once plan is locked`);
    }
    if (this.isOrderUnique !== true) this.isOrderUnique = scope ?? true;
  }

  /**
   * Ordering matters, and reading this at the right time is a real challenge.
   * If you have arg plans, strongly encourage not reading this until they have
   * been applied (e.g. via `fieldArgs.autoApply(...)`). Even then, some orders
   * are applied at runtime, so you shouldn't use this method - instead use
   * `.apply(...)` and check the runtime query builder itself. Kept purely for
   * consistency with query builder.
   *
   * @deprecated Not really deprecated, just you probably don't want this...
   * it's very hard to use correctly. You should probably use `.apply(...)` to
   * get access to the runtime query builder instead.
   *
   * @experimental
   */
  getOrderIsUnique(): boolean {
    return this.isOrderUnique !== false;
  }

  apply(
    $step: Step<
      ReadonlyArrayOrDirect<Maybe<PgSelectQueryBuilderCallback<TResource>>>
    >,
  ) {
    if ($step instanceof ConstantStep) {
      ($step.data as PgSelectQueryBuilderCallback<TResource>)(this);
    } else {
      this.applyDepIds.push(this.addUnaryDependency($step));
    }
  }

  protected assertCursorPaginationAllowed(): void {
    if (this.mode === "aggregate") {
      throw new SafeError(
        "Cannot use cursor pagination on an aggregate PgSelectStep",
      );
    }
  }

  dataHint(key: keyof PgCollectionData) {
    return key === "hasPreviousPage"
      ? "immediate"
      : key === "firstItem"
        ? "firstItem"
        : "complete";
  }

  public items() {
    return this.operationPlan.cacheStep(
      this,
      "items",
      "",
      () => new PgSelectRowsStep(this),
    );
  }

  private getCursorDetails(): Step<PgCursorDetails> {
    this.needsCursor = true;
    return access(super.getMeta(), "cursorDetails");
  }

  /**
   * When selecting a connection we need to be able to get the cursor. The
   * cursor is built from the values of the `ORDER BY` clause so that we can
   * find nodes before/after it.
   */
  public cursorForItem(
    $item: Step<readonly [...(readonly any[])] | null>,
  ): PgCursorStep {
    return new PgCursorStep($item, this.getCursorDetails());
  }

  private needsGroups = false;
  public getGroupDetails(): Step<PgGroupDetails> {
    this.needsGroups = true;
    return access(super.getMeta(), "groupDetails");
  }

  /**
   * `execute` will always run as a root-level query. In future we'll implement a
   * `toSQL` method that allows embedding this plan within another SQL plan...
   * But that's a problem for later.
   *
   * This runs the query for every entry in the values, and then returns an
   * array of results where each entry in the results relates to the entry in
   * the incoming values.
   *
   * NOTE: we don't know what the values being fed in are, we must feed them to
   * the plans stored in this.identifiers to get actual values we can use.
   */
  execute(
    executionDetails: ExecutionDetails,
  ): PgCollection | PromiseLike<PgCollection> {
    const {
      batch,
      indexMap,
      count,
      values,
      extra: { eventEmitter, meta: store },
    } = executionDetails;
    const {
      meta,
      makeQuery,
      usesIdentifiers,
      keyStart,
      keyLength,
      canPaginate,
      visibleBoundaryCount,
      queryValues: rawQueryValues,
      shouldReverseOrder,
      first,
      last,
      offset,
      cursorDetails,
      groupDetails,
    } = buildTheQuery(this.finalizedQueryInfo, { count, values });
    const queryValuesLength = rawQueryValues.length;
    const context = values[this.contextId].unaryValue();

    const incremental = this.operationPlan.hasIncrementalDelivery;
    // Ordinary reads only poll for cancellation. A native signal is needed for
    // incremental work that can continue after the initial response.
    const cancellation = incremental
      ? executionDetails.abortSignal
      : executionDetails.extra._requestContext;
    const isMutation = this.mode === "mutation" || this.hasSideEffects;
    /**
     * If we know one of the identifiers is `null`, can we skip execution?
     *
     * @remarks "aggregate" is not skippable, because it always returns at
     * least one row (rather than zero) and the expressions may be null or
     * non-null (e.g. `count(*)` is `0` even over the empty set).
     */
    const isSkippable = this.mode === "normal" && !this.hasSideEffects;

    const keysets: (readonly unknown[])[] = [];
    let resultIndexes: ReadonlyArray<number | null>;
    if (!usesIdentifiers) {
      if (isMutation) {
        // Run them all
        resultIndexes = indexMap((_i) => keysets.push(EMPTY_ARRAY) - 1);
      } else {
        // We'll add at most one keyset
        let keysetIndex: null | number = null;
        resultIndexes = indexMap((i) => {
          if (
            isSkippable &&
            this.identifierDepIds.some(
              (dependencyIndex) => values[dependencyIndex].at(i) == null,
            )
          ) {
            // Skip!
            return null;
          } else {
            if (keysetIndex === null) {
              keysetIndex = keysets.push(EMPTY_ARRAY) - 1;
            }
            return keysetIndex;
          }
        });
      }
    } else {
      let hasKeyset = false;
      const queryValuesMatch =
        getSameLengthArraysMatchFunction(queryValuesLength);
      resultIndexes = indexMap<number | null>((i) => {
        const queryValues: unknown[] = [];
        for (const { dependencyIndex, codec } of rawQueryValues) {
          let result: unknown;
          const val = values[dependencyIndex].at(i);
          if (val == null) {
            if (
              isSkippable &&
              this.identifierDepIds.includes(dependencyIndex)
            ) {
              // We're using `WHERE foo = $1` and we know `$1` is null, so we know the result
              // will yield no rows.
              return null;
            }
            result = null;
          } else {
            result = codec.toPg(val);
          }
          queryValues.push(result);
        }
        if (!isMutation && hasKeyset) {
          // Dedupe
          const existingIdx = keysets.findIndex((keyset) =>
            queryValuesMatch(queryValues, keyset),
          );
          if (existingIdx !== -1) {
            return existingIdx;
          }
        }
        const keysetIndex = keysets.push(queryValues) - 1;
        hasKeyset = true;
        return keysetIndex;
      });
    }
    // Only the JSON identifier values change across full continuation pages.
    let resumeSize: number | undefined;
    let resumeQuery: ReturnType<MakeSelectQuery> | undefined;
    const fetch = async ({
      pageOffset,
      sliceSize,
      keys,
    }: {
      pageOffset?: number;
      sliceSize?: number;
      keys?: (readonly unknown[] | null)[];
    }) => {
      cancellation.throwIfAborted();
      if (
        keysets.length === 0 ||
        first === 0 ||
        last === 0 ||
        makeQuery === null
      ) {
        return arrayOfLength(count, EMPTY_ARRAY) as CollectionPageEntry<
          unknown[]
        >[];
      }
      const resume = keys !== undefined && keys.length > 0;
      let query = resume && resumeSize === sliceSize ? resumeQuery : undefined;
      if (query === undefined) {
        query = makeQuery({
          pageOffset,
          pageSize: sliceSize,
          readKeys: keys !== undefined,
          resume,
        });
        if (resume) {
          resumeQuery = query;
          resumeSize = sliceSize;
        }
      }
      const { text, rawSqlValues, identifierIndex } = query;
      const common = {
        store,
        text,
        rawSqlValues,
        identifierIndex,
        name: hash(text),
        affinity: this.executionAffinity,
        eventEmitter,
        useTransaction: isMutation,
      };
      const values =
        isMutation || keys !== undefined || sliceSize !== undefined
          ? (
              await this.resource.executeWithoutCache(
                keysets.map((values, i) => ({
                  context,
                  queryValues: resume
                    ? [
                        ...values,
                        ...(keys![i] ?? arrayOfLength(keyLength, null)),
                        keys![i] !== null,
                      ]
                    : values,
                })),
                common,
              )
            ).values
          : await batch(
              pgStepBatchExecutor,
              keysets,
              pgStepBatchOptions(this.resource.executor, context, common),
            );
      // Observe each keyset failure even if the request was cancelled.
      const rowsByKey = values.some(isPromiseLike)
        ? await Promise.all(
            values.map((value) =>
              isPromiseLike(value)
                ? Promise.resolve(value).catch(flagError)
                : value,
            ),
          )
        : values;
      cancellation.throwIfAborted();

      if (keys !== undefined) {
        for (let i = 0; i < rowsByKey.length; i++) {
          const rows = rowsByKey[i];
          keys[i] = null;
          if (!Array.isArray(rows) || rows.length === 0) continue;
          const last = rows[rows.length - 1] as unknown[];
          keys[i] = last.slice(keyStart, keyStart + keyLength);
          for (const entry of rows) {
            const row = entry as unknown[];
            if (usesIdentifiers) row[keyStart] = row[keyStart + keyLength];
            row.length = usesIdentifiers ? keyStart + 1 : keyStart;
          }
        }
      }
      return indexMap((i) =>
        resultIndexes[i] === null ? EMPTY_ARRAY : rowsByKey[resultIndexes[i]!],
      ) as CollectionPageEntry<unknown[]>[];
    };

    const metadata = { m: meta, cursorDetails, groupDetails };
    const readAll = () => {
      const bounds = {
        first,
        last,
        offset,
        fetchOneExtra: this.fetchOneExtra,
        visibleBoundaryCount,
        shouldReverseOrder,
        meta,
        cursorDetails,
        groupDetails,
      };
      return fetch({}).then((rows) =>
        rows.map((entry) => createSelectResult(entry, bounds)),
      );
    };
    if (!incremental) {
      const source = new SinglePageCollection<
        PgSelectStepResult,
        unknown[],
        PgCollectionData,
        PgCollectionMeta
      >(count, metadata, readAll, pgPageProjections);
      if (isMutation) {
        return Promise.resolve(source.loadEntries()).then(() => source);
      }
      if (this.upfrontRows) consume(source.loadEntries());
      return source;
    }
    let all: Promise<PgSelectStepResult[]> | undefined;
    const materialize = () => (all ??= readAll());
    const usePages = canPaginate && !isMutation && !this.forceIdentity;

    let wantFirst = false;
    let wantLast = false;
    let wantMore = false;
    let firstRows: readonly unknown[] | undefined;
    let lastRows: readonly unknown[] | undefined;
    let more: readonly unknown[] | undefined;
    // A keyset page fills each open list independently. Once every open
    // parent has had its first SQL read, firstRows is complete for the batch.
    let opened = false;
    let collectionMode: CollectionMode = "noPages";
    let prefixCeiling = 0;
    let firstProbe:
      | {
          size: number;
          keys: (readonly unknown[] | null)[];
          rows: ReturnType<typeof fetch>;
        }
      | undefined;
    function probeFirst(size: number) {
      if (firstProbe === undefined) {
        const keys: (readonly unknown[] | null)[] = [];
        firstProbe = {
          size,
          keys,
          rows: fetch({ sliceSize: size, keys }),
        };
      }
      return firstProbe;
    }
    let finishPrimary: (() => Promise<void>) | undefined;
    const collection = {
      meta: metadata,
      onPrepare: ({ mode, dataKeys, maxPrefixLength }) => {
        collectionMode = mode;
        prefixCeiling = maxPrefixLength;
        wantFirst = dataKeys.has("firstItem");
        wantLast = dataKeys.has("lastItem");
        wantMore = dataKeys.has("hasNextPage");
        // Queue ordinary sibling reads together. Page and data consumers
        // observe the same promise, including a failure after cancellation.
        if (this.upfrontRows && mode === "materializeOnly") {
          consume(materialize());
        }
      },
      getFirstPage({ requiredPrefixLength, targetItemCount }) {
        opened = true;
        if (collectionMode === "materializeOnly") {
          return materialize().then((entries) => ({
            results: entries.map(materializedItems),
            next: false as const,
          }));
        }
        let offset = 0;
        let keys: (readonly unknown[] | null)[] = [];
        const closed = arrayOfLength(count, false);
        let open = count;
        const lastSeen = wantLast ? arrayOfLength(count, null) : null;
        const moreSeen = wantMore ? arrayOfLength(count, false) : null;
        type Page = CollectionPage<unknown[]>;
        let pending: Promise<Page> | undefined;
        let buffered: Promise<Page> | undefined;

        const page = (
          results: CollectionPageEntry<unknown[]>[],
          size: number,
          terminal: boolean,
          lookahead = false,
        ): Page => {
          if (open === 0)
            return { results: arrayOfLength(count, null), next: false };
          for (let i = 0; i < count; i++) {
            if (closed[i]) {
              results[i] = null;
              continue;
            }
            let entry = results[i];
            if (Array.isArray(entry)) {
              if (lookahead && entry.length > size) {
                moreSeen![i] = true;
                entry = results[i] = entry.slice(0, size);
              }
              if (lastSeen !== null && entry.length > 0) {
                lastSeen[i] = entry[entry.length - 1];
              }
              if (!terminal && entry.length === size) continue;
            } else {
              if (lastSeen !== null) lastSeen[i] = entry;
              if (moreSeen !== null) moreSeen[i] = entry;
            }
            closed[i] = true;
            open--;
          }
          if (open === 0) {
            if (lastSeen !== null) lastRows = lastSeen;
            if (moreSeen !== null) more ??= moreSeen;
          }
          return { results, next: open === 0 ? false : next };
        };
        const failOpen = (error: Error) => {
          if (open === 0) return;
          const failure = flagError(error);
          if (wantFirst)
            firstRows ??= indexMap((i) => (closed[i] ? null : failure));
          if (moreSeen !== null) {
            more ??= indexMap((i) =>
              closed[i] || first == null || first === 0 ? moreSeen[i] : failure,
            );
          }
          if (lastSeen !== null)
            lastRows ??= indexMap((i) => (closed[i] ? lastSeen[i] : failure));
          open = 0;
        };
        const read = (
          prefix: number | null,
          target: number | null,
        ): Promise<Page> => {
          const drain = target === Infinity;
          if (
            !usePages ||
            (offset === 0 &&
              (all !== undefined || (drain && firstProbe === undefined)))
          ) {
            return materialize().then((results) => {
              if (wantMore)
                more ??= results.map((r) => pgDataValue(r, "hasNextPage"));
              if (wantFirst)
                firstRows ??= results.map((r) => pgDataValue(r, "firstItem"));
              return page(results.map(materializedItems), Infinity, true);
            });
          }
          const remaining = (first ?? Infinity) - offset;
          // The SQL limit applies per parent, but the target covers the batch.
          const rowTarget =
            target ??
            (offset === 0 ? FIRST_PAGE_ROW_TARGET : CONTINUATION_ROW_TARGET);
          // A keyed read may already have started the prepared prefix. Hand
          // all its visible rows to Grafast before resuming from its last key.
          const probeSize = offset === 0 ? firstProbe?.size : undefined;
          const size = Math.min(
            probeSize ?? prefix ?? Math.max(1, Math.ceil(rowTarget / count)),
            remaining,
          );
          if (size === 0)
            return Promise.resolve(
              page(arrayOfLength(count, EMPTY_ARRAY), 0, true),
            );
          const terminal =
            size === remaining || (drain && probeSize === undefined);
          const start = offset;
          offset += size;
          const lookahead =
            terminal &&
            first != null &&
            wantMore &&
            (probeSize === undefined ? more === undefined : probeSize > size);
          const sliceSize =
            size === Infinity ? undefined : size + (lookahead ? 1 : 0);
          let rows: ReturnType<typeof fetch>;
          if (start === 0 && wantFirst && sliceSize !== undefined) {
            const probe = probeFirst(sliceSize);
            keys = probe.keys;
            rows = probe.rows;
          } else {
            rows = fetch({ sliceSize, keys });
          }
          return rows.then((entries) => {
            if (start === 0) firstProbe = undefined;
            // SQL applies the limit separately to every keyset, so this read
            // establishes the first row (or exhaustion) for every parent.
            if (start === 0 && wantFirst)
              firstRows ??= entries.map((entry) =>
                Array.isArray(entry) ? (entry[0] ?? null) : entry,
              );
            const prefixPage = page(entries, size, terminal, lookahead);
            if (drain && prefixPage.next !== false) {
              // Graceful materialization can join an already-issued prefix.
              return read(null, Infinity).then((tail) => ({
                results: prefixPage.results.map((head, i) => {
                  const rest = tail.results[i];
                  return Array.isArray(head) && Array.isArray(rest)
                    ? head.concat(rest)
                    : (rest ?? head);
                }),
                next: false as const,
              }));
            }
            return prefixPage;
          });
        };
        if (wantLast) {
          finishPrimary = async () => {
            try {
              if (pending !== undefined) await pending;
              if (open > 0 && buffered === undefined)
                buffered = read(null, Infinity);
              await buffered;
            } catch (error) {
              // Preserve previously closed parents' last items. A page
              // consumer still observes the rejection from its own read.
              failOpen(error as Error);
            }
          };
        }
        function next(options: { readonly targetItemCount: number | null }) {
          return fetchPage(null, options.targetItemCount);
        }
        function fetchPage(
          prefix: number | null,
          target: number | null,
        ): Page | Promise<Page> {
          if (buffered !== undefined) return buffered;
          if (prefix === 0 && target !== Infinity)
            return { results: arrayOfLength(count, EMPTY_ARRAY), next };
          // Infinity requests materialization even when the prefix minimum is 0.
          const result = read(prefix, target).then(
            (page) => {
              pending = undefined;
              return page;
            },
            (error) => {
              pending = undefined;
              failOpen(error);
              throw error;
            },
          );
          pending = result;
          return result;
        }
        return fetchPage(requiredPrefixLength, targetItemCount);
      },
      getData(key) {
        return readData(key) as never;
      },
    } satisfies MaterializableCollectionSpec<
      unknown[],
      PgCollectionData,
      PgCollectionMeta
    >;
    // Mutations execute as part of their step, even if no rows are selected.
    return isMutation ? materialize().then(() => collection) : collection;

    function readData(key: keyof PgCollectionData) {
      if (key === "firstItem" && firstRows !== undefined) return firstRows;
      if (key === "lastItem" && lastRows !== undefined) return lastRows;
      if (key === "hasNextPage" && more !== undefined) return more;
      if (
        collectionMode === "materializeOnly" ||
        collectionMode === "noPages" ||
        !usePages ||
        all !== undefined ||
        last != null ||
        visibleBoundaryCount !== null
      ) {
        return materialize().then((results) =>
          results.map((result) => pgDataValue(result, key)),
        );
      }
      if (
        key === "hasPreviousPage" ||
        (key === "hasNextPage" && (first == null || first === 0))
      ) {
        return arrayOfLength(
          count,
          key === "hasPreviousPage" && (offset ?? 0) > 0,
        );
      }
      if (key === "hasNextPage" || key === "firstItem") {
        const start = key === "hasNextPage" ? first! : 0;
        let probe: ReturnType<typeof fetch>;
        if (key === "firstItem" && firstProbe !== undefined) {
          probe = firstProbe.rows;
        } else if (key === "firstItem" && !opened) {
          const prefix = Math.min(
            first ?? Infinity,
            Math.max(prefixCeiling, 1),
          );
          const size =
            prefix +
            (prefix === first && wantMore && more === undefined ? 1 : 0);
          probe = probeFirst(size).rows;
        } else {
          probe = fetch({ pageOffset: start, sliceSize: 1 });
        }
        return probe.then((rows) => {
          const values = rows.map((entry) =>
            Array.isArray(entry)
              ? key === "hasNextPage"
                ? entry.length > 0
                : (entry[0] ?? null)
              : entry,
          );
          return key === "hasNextPage"
            ? (more ??= values)
            : (firstRows ??= values);
        });
      }
      if (finishPrimary !== undefined)
        return finishPrimary().then(() => lastRows!);
      return materialize().then((rows) =>
        rows.map((entry) => pgDataValue(entry, key)),
      );
    }
  }

  public finalize(): void {
    this.lock();
    // A native connection guarded solely by this select's synchronous meta
    // exists whenever the select succeeds. Its ordinary nodes/edges already
    // need the rows in this phase. Keep conditional or deferred reads lazy.
    this.upfrontRows = this.dependents.some(({ step }) => {
      if (
        !(step instanceof __RowsStep) ||
        step.polymorphicPaths !== null ||
        step.implicitSideEffectStep !== this.implicitSideEffectStep
      ) {
        return false;
      }
      if (step.layerPlan === this.layerPlan) return true;
      const reason = step.layerPlan.reason;
      if (
        reason.type !== "nullableBoundary" ||
        reason.parentLayerPlan !== this.layerPlan ||
        !(reason.parentStep instanceof ConnectionStep)
      ) {
        return false;
      }
      const connection = reason.parentStep;
      return (
        connection.dependencyCount === 1 &&
        this.dependents.some(
          ({ step: meta }) =>
            meta instanceof __MetaStep &&
            meta.dependents.some(({ step }) => step === connection),
        )
      );
    });
    this.finalizedQueryInfo = {
      // Stuff directly referencing dependency IDs
      firstStepId: this.firstStepId,
      lastStepId: this.lastStepId,
      offsetStepId: this.offsetStepId,
      afterStepId: this.afterStepId,
      beforeStepId: this.beforeStepId,
      applyDepIds: this.applyDepIds,

      // Stuff referencing dependency IDs in a nested fashion
      placeholders: this.placeholders,
      deferreds: this.deferreds,

      ...PgSelectStep.getStaticInfo(this),
    };

    super.finalize();
  }

  deduplicate(peers: PgSelectStep<any>[]): PgSelectStep<TResource>[] {
    if (!this.isTrusted) {
      this.resource.applyAuthorizationChecksToPlan(this);
      this.isTrusted = true;
    }

    this.locker.lockAllParameters();
    return peers.filter(($p): $p is PgSelectStep<TResource> => {
      if ($p === this) {
        return true;
      }
      const p = $p as PgSelectStep<PgResource>;
      // If SELECT, FROM, JOIN, WHERE, ORDER, GROUP BY, HAVING, LIMIT, OFFSET
      // all match with one of our peers then we can replace ourself with one
      // of our peers. NOTE: we do _not_ merge SELECTs at this stage because
      // that would require mapping, and mapping should not be done during
      // deduplicate because it would interfere with optimize. So, instead,
      // we try to ensure that as few selects as possible exist in the plan
      // at this stage.

      // Check FROM matches
      if (p.resource !== this.resource) {
        return false;
      }

      if (
        p.fromPreservesResourceKeys !== this.fromPreservesResourceKeys ||
        p.isOrderUnique !== this.isOrderUnique
      ) {
        return false;
      }

      // Check mode matches
      if (p.mode !== this.mode) {
        return false;
      }

      // Since deduplicate runs before we have children, we do not need to
      // check the symbol or alias matches. We do need to factor the different
      // symbols into SQL equivalency checks though.
      const symbolSubstitutes = new Map<symbol, symbol>();
      const options = { symbolSubstitutes };
      if (typeof this.symbol === "symbol" && typeof p.symbol === "symbol") {
        if (this.symbol !== p.symbol) {
          symbolSubstitutes.set(this.symbol, p.symbol);
        } else {
          // Fine :)
        }
      } else if (this.symbol !== p.symbol) {
        return false;
      }

      // Check PLACEHOLDERS match
      if (
        !arraysMatch(this.placeholders, p.placeholders, (a, b) => {
          const equivalent =
            a.codec === b.codec && a.dependencyIndex === b.dependencyIndex;
          if (equivalent) {
            if (a.symbol !== b.symbol) {
              // Make symbols appear equivalent
              symbolSubstitutes.set(a.symbol, b.symbol);
            }
          }
          return equivalent;
        })
      ) {
        debugPlanVerbose(
          "Refusing to deduplicate %c with %c because the placeholders don't match",
          this,
          p,
        );
        return false;
      }

      // Check DEFERREDs match
      if (
        !arraysMatch(this.deferreds, p.deferreds, (a, b) => {
          const equivalent = a.dependencyIndex === b.dependencyIndex;
          if (equivalent) {
            if (a.symbol !== b.symbol) {
              // Make symbols appear equivalent
              symbolSubstitutes.set(a.symbol, b.symbol);
            }
          }
          return equivalent;
        })
      ) {
        debugPlanVerbose(
          "Refusing to deduplicate %c with %c because the deferreds don't match",
          this,
          p,
        );
        return false;
      }

      const sqlIsEquivalent = (a: SQL, b: SQL) =>
        sql.isEquivalent(a, b, options);

      // Check trusted matches
      if (p.isTrusted !== this.isTrusted) {
        return false;
      }

      // Check inline strategy matches
      if (p.inliningStrategy !== this.inliningStrategy) {
        return false;
      }
      if (p.childInliningStrategy !== this.childInliningStrategy) {
        return false;
      }

      // Check FROM
      if (!sqlIsEquivalent(p.from, this.from)) {
        return false;
      }

      // Check SELECT matches
      if (!arraysMatch(this.selects, p.selects, sqlIsEquivalent)) {
        return false;
      }

      // Check GROUPs match
      if (
        !arraysMatch(this.groups, p.groups, (a, b) =>
          sqlIsEquivalent(a.fragment, b.fragment),
        )
      ) {
        return false;
      }

      // Check HAVINGs match
      if (
        !arraysMatch(this.havingConditions, p.havingConditions, sqlIsEquivalent)
      ) {
        return false;
      }

      // Check ORDERs match
      if (
        !arraysMatch(this.orders, p.orders, (a, b) => {
          if (a.direction !== b.direction) return false;
          if (a.nulls !== b.nulls) return false;
          if (a.attribute != null) {
            if (b.attribute !== a.attribute) return false;
            // ENHANCEMENT: really should compare if the result is equivalent?
            return a.callback === b.callback;
          } else {
            if (b.attribute != null) return false;
            return sqlIsEquivalent(a.fragment, b.fragment);
          }
        })
      ) {
        return false;
      }

      const depsMatch = (myDepId: number | null, theirDepId: number | null) =>
        this.maybeGetDep(myDepId) === p.maybeGetDep(theirDepId);
      // Check LIMIT, OFFSET and CURSOR matches
      if (
        !depsMatch(this.beforeStepId, p.beforeStepId) ||
        !depsMatch(this.afterStepId, p.afterStepId) ||
        !depsMatch(this.firstStepId, p.firstStepId) ||
        !depsMatch(this.lastStepId, p.lastStepId) ||
        !depsMatch(this.offsetStepId, p.offsetStepId) ||
        !depsMatch(this.lowerIndexStepId, p.lowerIndexStepId) ||
        !depsMatch(this.upperIndexStepId, p.upperIndexStepId)
      ) {
        return false;
      }

      // Check JOINs match
      if (
        !arraysMatch(this.joins, p.joins, (a, b) =>
          joinMatches(a, b, sqlIsEquivalent),
        )
      ) {
        debugPlanVerbose(
          "Refusing to deduplicate %c with %c because the joins don't match",
          this,
          p,
        );
        return false;
      }

      // Check WHEREs match
      if (!arraysMatch(this.conditions, p.conditions, sqlIsEquivalent)) {
        debugPlanVerbose(
          "Refusing to deduplicate %c with %c because the conditions don't match",
          this,
          p,
        );
        return false;
      }

      debugPlanVerbose("Found that %c and %c are equivalent!", this, p);

      return true;
    });
  }

  /** @internal */
  public deduplicatedWith(replacement: PgSelectStep<TResource>): void {
    replacement._fieldMightStream ||= this._fieldMightStream;
    if (
      typeof this.symbol === "symbol" &&
      typeof replacement.symbol === "symbol"
    ) {
      if (this.symbol !== replacement.symbol) {
        replacement._symbolSubstitutes.set(this.symbol, replacement.symbol);
      } else {
        // Fine :)
      }
    }

    if (this.fetchOneExtra) {
      replacement.fetchOneExtra = true;
    }
    if (this.needsCursor) {
      replacement.needsCursor = true;
    }
  }

  private getParentForInlining(): {
    $pgSelect: PgSelectStep<PgResource>;
    $pgSelectSingle: PgSelectSingleStep<PgResource, any>;
  } | null {
    /**
     * These are the dependencies that are not PgClassExpressionSteps, we just
     * need them to be at a higher level than $pgSelect
     */
    const otherDeps: Step[] = [];

    /**
     * This is the PgSelectStep that we would like to try and inline ourself
     * into. If `undefined`, this hasn't been found yet. If `null`, this has
     * been explicitly forbidden due to a mismatch of some kind.
     */
    let $pgSelect: PgSelectStep<PgResource> | null | undefined = undefined;

    /**
     * This is the pgSelectSingle representing a single record from $pgSelect,
     * it's used when remapping of keys is required after inlining ourself into
     * $pgSelect.
     */
    let $pgSelectSingle: PgSelectSingleStep<PgResource, any> | undefined =
      undefined;

    // Scan through the dependencies to find a suitable ancestor step to merge with
    for (
      let dependencyIndex = 0, l = this.dependencyCount;
      dependencyIndex < l;
      dependencyIndex++
    ) {
      if (dependencyIndex === this.contextId) {
        // We check myContext vs tsContext below; so lets assume it's fine
        // for now.
        continue;
      }
      const depOptions = this.getDepOptions(dependencyIndex);
      let $dep = depOptions.step;
      if (
        depOptions.acceptFlags !== DEFAULT_ACCEPT_FLAGS ||
        depOptions.onReject != null
      ) {
        console.info(
          `Forbidding inlining of ${$pgSelect} due to dependency ${dependencyIndex}/${$dep} having custom flags`,
        );
        // Forbid inlining
        return null;
      }
      if ($dep instanceof PgFromExpressionStep) {
        const digest0 = $dep.getDigest(0);
        if (digest0?.step && digest0.step instanceof PgClassExpressionStep) {
          $dep = digest0.step;
        }
      }
      if ($dep instanceof PgClassExpressionStep) {
        const $depPgSelectSingle = $dep.getParentStep();
        if (!($depPgSelectSingle instanceof PgSelectSingleStep)) {
          continue;
        }
        const $depPgSelect = $depPgSelectSingle.getClassStep();
        if ($depPgSelect === this) {
          throw new Error(
            `Recursion error - record plan ${$dep} is dependent on ${$depPgSelect}, and ${this} is dependent on ${$dep}`,
          );
        }

        if ($depPgSelect.hasSideEffects) {
          // It's a mutation; don't merge
          continue;
        }

        // Don't allow merging across a stream/defer/subscription boundary
        if (!stepAShouldTryAndInlineIntoStepB(this, $depPgSelect)) {
          continue;
        }

        // Don't want to make this a join as it can result in the order being
        // messed up
        if (
          $depPgSelect.hasImplicitOrder &&
          !this.joinAsLateral &&
          this.isUnique
        ) {
          continue;
        }

        /*
          if (!planGroupsOverlap(this, t2)) {
            // We're not in the same group (i.e. there's probably a @defer or
            // @stream between us) - do not merge.
            continue;
          }
          */

        if ($pgSelect === undefined && $pgSelectSingle === undefined) {
          $pgSelectSingle = $depPgSelectSingle;
          $pgSelect = $depPgSelect;
        } else if ($depPgSelect !== $pgSelect) {
          debugPlanVerbose(
            "Refusing to optimise %c due to dependency %c depending on different class (%c != %c)",
            this,
            $dep,
            $depPgSelect,
            $pgSelect,
          );
          $pgSelect = null;
          break;
        } else if ($depPgSelectSingle !== $pgSelectSingle) {
          debugPlanVerbose(
            "Refusing to optimise %c due to parent dependency mismatch: %c != %c",
            this,
            $depPgSelectSingle,
            $pgSelectSingle,
          );
          $pgSelect = null;
          break;
        }
      } else {
        otherDeps.push($dep);
      }
    }

    if ($pgSelect != null && $pgSelect.mode === "mutation") {
      // ABORT! Unsafe!
      $pgSelect = undefined;
      $pgSelectSingle = undefined;
    }

    // Check the contexts are the same
    if ($pgSelect != null && $pgSelectSingle != null) {
      const myContext = this.getDep(this.contextId);
      const tsContext = $pgSelect.getDep($pgSelect.contextId);
      if (myContext !== tsContext) {
        debugPlanVerbose(
          "Refusing to optimise %c due to own context dependency %c differing from tables context dependency %c (%c, %c)",
          this,
          myContext,
          tsContext,
          $pgSelect.getDepOptions($pgSelect.contextId).step,
          $pgSelect,
        );
        $pgSelect = null;
      }
    }

    // Check the dependencies can be moved across to `t`
    if ($pgSelect != null && $pgSelectSingle != null) {
      for (const dep of otherDeps) {
        if ($pgSelect.canAddDependency(dep)) {
          // All good; just move the dependency over
        } else {
          debugPlanVerbose(
            "Refusing to optimise %c due to dependency %c which cannot be added as a dependency of %c",
            this,
            dep,
            $pgSelect,
          );
          $pgSelect = null;
          break;
        }
      }
    }

    if ($pgSelect != null && $pgSelectSingle != null) {
      // Looks feasible.
      if ($pgSelect.id === this.id) {
        throw new Error(
          `Something's gone catastrophically wrong - ${this} is trying to merge with itself!`,
        );
      }
      return { $pgSelect, $pgSelectSingle };
    } else {
      return null;
    }
  }

  /**
   * - Merge placeholders
   * - Merge fixedPlaceholders
   * - Merge deferreds
   * - Merge _symbolSubstitutes
   */
  private mergePlaceholdersInto<TOtherStep extends PgSelectStep<PgResource>>(
    $target: TOtherStep,
  ): void {
    for (const placeholder of this.placeholders) {
      const { dependencyIndex, symbol, codec, alreadyEncoded } = placeholder;
      const depOptions = this.getDepOptions(dependencyIndex);
      const $dep = depOptions.step;
      /*
       * We have dependency `dep`. We're attempting to merge ourself into
       * `otherPlan`. We have two situations we need to handle:
       *
       * 1. `dep` is not dependent on `otherPlan`, in which case we can add
       *    `dep` as a dependency to `otherPlan` without creating a cycle, or
       * 2. `dep` is dependent on `otherPlan` (for example, it might be the
       *    result of selecting an expression in the `otherPlan`), in which
       *    case we should turn it into an SQL expression and inline that.
       */

      // PERF: we know dep can't depend on otherPlan if
      // `isStaticInputStep(dep)` or `dep`'s layerPlan is an ancestor of
      // `otherPlan`'s layerPlan.
      if (stepAMayDependOnStepB($target, $dep)) {
        // Either dep is a static input plan (which isn't dependent on anything
        // else) or otherPlan is deeper than dep; either way we can use the dep
        // directly within otherPlan.
        const newPlanIndex = $target.addStrongDependency(depOptions);
        $target.placeholders.push({
          dependencyIndex: newPlanIndex,
          codec,
          symbol,
          alreadyEncoded,
        });
      } else if ($dep instanceof PgClassExpressionStep) {
        // Replace with a reference.
        $target.fixedPlaceholderValues.set(placeholder.symbol, $dep.toSQL());
      } else {
        throw new Error(
          `Could not merge placeholder from unsupported plan type: ${$dep}`,
        );
      }
    }
    for (const [
      sqlPlaceholder,
      placeholderValue,
    ] of this.fixedPlaceholderValues.entries()) {
      if (
        $target.fixedPlaceholderValues.has(sqlPlaceholder) &&
        $target.fixedPlaceholderValues.get(sqlPlaceholder) !== placeholderValue
      ) {
        throw new Error(
          `${$target} already has an identical placeholder with a different value when trying to mergePlaceholdersInto it from ${this}`,
        );
      }
      $target.fixedPlaceholderValues.set(sqlPlaceholder, placeholderValue);
    }

    for (const { symbol, dependencyIndex } of this.deferreds) {
      const depOptions = this.getDepOptions(dependencyIndex);
      const $dep = depOptions.step;
      if (stepAMayDependOnStepB($target, $dep)) {
        const newPlanIndex = $target.addStrongDependency(depOptions);
        $target.deferreds.push({
          dependencyIndex: newPlanIndex,
          symbol,
        });
      } else if ($dep instanceof PgFromExpressionStep) {
        const $newDep = $target.withLayerPlan(() => $dep.inlineInto($target));
        const newPlanIndex = $target.addStrongDependency($newDep);
        $target.deferreds.push({
          dependencyIndex: newPlanIndex,
          symbol,
        });
      } else {
        throw new Error(
          `Could not merge placeholder from unsupported plan type: ${$dep}`,
        );
      }
    }

    for (const [a, b] of this._symbolSubstitutes.entries()) {
      if (isDev) {
        if (
          $target._symbolSubstitutes.has(a) &&
          $target._symbolSubstitutes.get(a) !== b
        ) {
          throw new Error(
            `Conflict when setting a substitute whilst merging ${this} into ${$target}; symbol already has a substitute, and it's different.`,
          );
        }
      }
      $target._symbolSubstitutes.set(a, b);
    }
  }

  setMightStream() {
    this._fieldMightStream = true;
  }

  mightHaveStream() {
    return this._fieldMightStream;
  }

  optimize(): Step {
    const mightHaveStream = this.mightHaveStream();

    // In case we have any lock actions in future:
    this.lock();

    // Inline ourself into our parent if we can.
    let parentDetails: ReturnType<typeof this.getParentForInlining>;
    if (
      this.inliningStrategy !== "forbidden" &&
      !this.hasSideEffects &&
      !mightHaveStream &&
      !this.joins.some((j) => j.type !== "left") &&
      (parentDetails = this.getParentForInlining()) !== null &&
      parentDetails.$pgSelect.childInliningStrategy !== "forbidden" &&
      parentDetails.$pgSelect.mode === "normal"
    ) {
      // If we're auto mode, use parent's strategy, otherwise our strategy
      // wins. Never forbidden (already asserted above).
      const resolvedInliningStrategy =
        this.inliningStrategy === "auto"
          ? parentDetails.$pgSelect.childInliningStrategy
          : this.inliningStrategy;

      const { $pgSelect, $pgSelectSingle } = parentDetails;
      const staticInfo = PgSelectStep.getStaticInfo(this);
      const { isSimpleUnique } = staticInfo;
      if (
        isSimpleUnique === true &&
        (resolvedInliningStrategy === "preferLeftJoin" ||
          (resolvedInliningStrategy === "auto" &&
            this.joins.length + this.applyDepIds.length === 0 &&
            $pgSelect.joins.length + $pgSelect.applyDepIds.length <
              AUTO_MAX_INLINE_LEFT_JOINS))
      ) {
        // Allow, do it via left join
        debugPlanVerbose(
          "Merging %c into %c (via %c)",
          this,
          $pgSelect,
          $pgSelectSingle,
        );
        const recordOf = this.hints.isPgSelectFromRecordOf;
        // TODO: the logic around this should move inside PgSelectInlineApplyStep instead.
        let skipJoin = false;
        if (
          typeof this.symbol === "symbol" &&
          recordOf &&
          recordOf.parentId === $pgSelect.id
        ) {
          const symbol = sql.getIdentifierSymbol(recordOf.expression);
          if (symbol) {
            if (sql.isEquivalent($pgSelect.alias, recordOf.expression)) {
              skipJoin = true;
              $pgSelect._symbolSubstitutes.set(this.symbol, symbol);
            } else {
              const j = $pgSelect.joins.find((j) =>
                sql.isEquivalent(j.alias, recordOf.expression),
              );
              if (j) {
                const jSymbol = sql.getIdentifierSymbol(j.alias);
                if (jSymbol) {
                  skipJoin = true;
                  $pgSelect._symbolSubstitutes.set(jSymbol, symbol);
                }
              }
            }
          }
        }
        this.mergePlaceholdersInto($pgSelect);
        const identifier = `joinDetailsFor${this.id}`;
        $pgSelect.withLayerPlan(() => {
          $pgSelect.apply(
            new PgSelectInlineApplyStep(identifier, false, {
              staticInfo,
              $first: this.maybeGetDep(this.firstStepId),
              $last: this.maybeGetDep(this.lastStepId),
              $offset: this.maybeGetDep(this.offsetStepId),
              $after: this.maybeGetDep(this.afterStepId),
              $before: this.maybeGetDep(this.beforeStepId),
              applySteps: this.applyDepIds.map((depId) => this.getDep(depId)),
              skipJoin,
            }),
          );
        });
        const $details = $pgSelect.getMeta(
          identifier,
        ) as Step<PgSelectInlineViaJoinDetails>;
        return new PgInlineCollectionStep(
          lambda([$details, $pgSelectSingle], pgInlineViaJoinTransform, true),
        );
      } else {
        /*
        // TODO: this isn't really accurate plus it's expensive to calculate; fix it properly!
        // An approximation of "belongs to" is: we're referencing a unique combination of columns on the parent.
        const relationshipIsBelongsTo = $pgSelect.resource.uniques.some((u) =>
          u.attributes.every((remoteColumn) => {
            const remoteColumnExpression = sql`${
              $pgSelect.alias
            }.${sql.identifier(String(remoteColumn))}`;
            return identifierMatchesExpressions.some((e) =>
              sql.isEquivalent(e, remoteColumnExpression),
            );
          }),
        );
        */
        const relationshipIsBelongsTo = true;
        const allowed =
          ALWAYS_ALLOWED ||
          $pgSelectSingle.getAndFreezeIsUnary() ||
          (!$pgSelect.isUnique && relationshipIsBelongsTo);
        if (allowed) {
          // Add a nested select expression
          const $__item = $pgSelectSingle.getItemStep();
          this.mergePlaceholdersInto($pgSelect);
          const identifier = `subqueryDetailsFor${this.id}`;
          $pgSelect.withLayerPlan(() => {
            $pgSelect.apply(
              new PgSelectInlineApplyStep(identifier, true, {
                staticInfo,
                $first: this.maybeGetDep(this.firstStepId),
                $last: this.maybeGetDep(this.lastStepId),
                $offset: this.maybeGetDep(this.offsetStepId),
                $after: this.maybeGetDep(this.afterStepId),
                $before: this.maybeGetDep(this.beforeStepId),
                applySteps: this.applyDepIds.map((depId) => this.getDep(depId)),
              }),
            );
          });
          const $details = $pgSelect.getMeta(
            identifier,
          ) as Step<PgSelectInlineViaSubqueryDetails>;

          return new PgInlineCollectionStep(
            lambda([$details, $__item], pgInlineViaSubqueryTransform, true),
          );
        }
      }
    }

    // PERF: we should serialize our `SELECT` clauses and then if any are
    // identical we should omit the later copies and have them link back to the
    // earliest version (resolve this in `execute` via mapping).

    // TODO: have connection validate cursor
    /*
    if (this.connectionDepId === null) {
      const $validate = pgValidateParsedCursor(
        $parsedCursorPlan,
        digest,
        orderCount,
        beforeOrAfter,
      );
      this.addDependency($validate);
    } else {
      // To make the error be thrown in the right place, we should also add this error to our parent connection
      const $connection = this.getDep<ConnectionStep<any, any, any, any, any, any>>(
        this.connectionDepId,
      );
      $connection.addValidation(() => {
        return pgValidateParsedCursor(
          $parsedCursorPlan,
          digest,
          orderCount,
          beforeOrAfter,
        );
      });
    }
    */

    return this;
  }

  /**
   * Most likely you want `.single()` instead of this method.
   *
   * If this plan may only return one record, you can use `.singleAsRecord()`
   * to return a plan that resolves to that record (rather than a list of
   * records as it does currently).
   *
   * The main reason to use this instead of `.single()` is if you are
   * paginating over a scalar and you truly need a PgSelectSingleStep interface
   * e.g. so you can get the `count(*)` aggregate.
   *
   * Beware: if you call this and the database might actually return more than
   * one record then you're potentially in for a Bad Time.
   */
  singleAsRecord(
    options?: PgSelectSinglePlanOptions,
  ): PgSelectSingleStep<TResource, null> {
    this.setUnique(true);
    return new PgSelectSingleStep(this, first(this, true), options);
  }

  /**
   * If this plan may only return one record, you can use `.single()` to return
   * a plan that resolves to either that record (in the case of composite
   * types) or the underlying scalar (in the case of a resource whose codec has
   * no attributes).
   *
   * Beware: if you call this and the database might actually return more than
   * one record then you're potentially in for a Bad Time.
   */
  single(
    options?: PgSelectSinglePlanOptions,
  ): TResource extends PgResource<
    any,
    PgCodec<any, infer UAttributes, any, any, any, any, any>,
    any,
    any,
    any
  >
    ? UAttributes extends PgCodecAttributes
      ? PgSelectSingleStep<TResource, null>
      : PgClassExpressionStep<
          PgCodec<string, undefined, any, any, any, any, any>,
          TResource,
          null
        >
    : never {
    if (!options) {
      return this.cacheStep("single", "", () => this._singleUncached());
    } else {
      return this._singleUncached(options);
    }
  }

  private _singleUncached(
    options?: PgSelectSinglePlanOptions,
  ): TResource extends PgResource<
    any,
    PgCodec<any, infer UAttributes, any, any, any, any, any>,
    any,
    any,
    any
  >
    ? UAttributes extends PgCodecAttributes
      ? PgSelectSingleStep<TResource, null>
      : PgClassExpressionStep<
          PgCodec<string, undefined, any, any, any, any, any>,
          TResource,
          null
        >
    : never {
    const $single = this.singleAsRecord(options);
    const isScalar = !this.resource.codec.attributes;
    return (isScalar ? $single.getSelfNamed() : $single) as any;
  }

  row($row: Step, options?: PgSelectSinglePlanOptions) {
    return new PgSelectSingleStep(this, $row, options);
  }

  /**
   * When you return a plan in a situation where GraphQL is expecting a
   * GraphQLList, it must implement the `.listItem()` method to return a plan
   * for an individual item within this list. Grafast will automatically call
   * this (possibly recursively) to pass to the plan resolvers on the children
   * of this field.
   *
   * NOTE: Grafast handles the list indexes for you, so your list item plan
   * should process just the single input list item.
   *
   * IMPORTANT: do not call `.listItem` from user code; it's only intended to
   * be called by Grafast.
   */
  listItem(
    itemPlan: Step,
  ): TResource extends PgResource<
    any,
    PgCodec<any, infer UAttributes, any, any, any, any, any>,
    any,
    any,
    any
  >
    ? UAttributes extends PgCodecAttributes
      ? PgSelectSingleStep<TResource>
      : PgClassExpressionStep<
          PgCodec<string, undefined, any, any, any, any, any>,
          TResource
        >
    : never {
    const $single = new PgSelectSingleStep(this, itemPlan);
    const isScalar = !this.resource.codec.attributes;
    return (isScalar ? $single.getSelfNamed() : $single) as any;
  }

  /**
   * @deprecated Only present for backwards compatibility, we want TypeScript to reject these embeds.
   * @internal
   */
  private [$$toSQL]() {
    return this.alias;
  }
  whereBuilder() {
    return new PgCondition(this);
  }
  havingBuilder() {
    return new PgCondition(this, true);
  }
  setMeta(key: string, value: unknown): void {
    this._meta[key] = value;
  }
  getMetaRaw(key: string): unknown {
    return this._meta[key];
  }

  static getStaticInfo<
    TResource extends PgResource<any, any, any, any, any, any, any>,
  >($source: PgSelectStep<TResource>): StaticInfo<TResource> {
    // A boundary-only query is safe only when no selection needs page rows.
    // Derive the requested boundaries from the actual GMC selections, since
    // multiple connection fields can share this producer.
    let pageRequirements: PgSelectQueryInfo["pageRequirements"] = null;
    if (
      $source.mode === "normal" &&
      !$source.hasSideEffects &&
      $source.dependents.length > 0
    ) {
      let start = false;
      let end = false;
      let next = false;
      let needsRows = false;
      for (const { step } of $source.dependents) {
        if (step instanceof __DataStep) {
          if (step.key === "firstItem") start = true;
          else if (step.key === "lastItem") end = true;
          else if (step.key === "hasNextPage") next = true;
        } else if (!(step instanceof __MetaStep)) {
          needsRows = true;
          break;
        }
      }
      if (!needsRows) {
        const staticBounds = [
          $source.firstStepId,
          $source.lastStepId,
          $source.offsetStepId,
          $source.beforeStepId,
          $source.afterStepId,
        ].every(
          (id) =>
            id === null ||
            $source.getDepOptions(id).step instanceof ConstantStep,
        );
        pageRequirements = { start, end, next, staticBounds };
      }
    }
    return {
      sourceStepDescription: `PgSelectStep[${$source.id}]`,
      forceIdentity: $source.forceIdentity,
      havingConditions: $source.havingConditions,
      mode: $source.mode,
      hasSideEffects: $source.hasSideEffects,
      name: $source.name,
      alias: $source.alias,
      symbol: $source.symbol,
      resource: $source.resource,
      groups: $source.groups,
      orders: $source.orders,
      selects: $source.selects,
      fetchOneExtra: $source.fetchOneExtra,
      pageRequirements,
      isOrderUnique: $source.isOrderUnique,
      isUnique: $source.isUnique,
      isSimpleUnique:
        $source.mode === "normal" &&
        $source.isUnique &&
        $source.firstStepId == null &&
        $source.lastStepId == null &&
        $source.offsetStepId == null &&
        // For uniques these should all pass anyway, but pays to be cautious.
        $source.groups.length === 0 &&
        $source.havingConditions.length === 0 &&
        $source.orders.length === 0 &&
        !$source.fetchOneExtra,
      conditions: $source.conditions,
      from: $source.from,
      fromPreservesResourceKeys: $source.fromPreservesResourceKeys,
      joins: $source.joins,
      needsCursor: $source.needsCursor,
      needsGroups: $source.needsGroups,
      relationJoins: $source.relationJoins,
      meta: $source._meta,
      placeholderSymbols: $source.placeholders.map((p) => p.symbol),
      deferredSymbols: $source.deferreds.map((p) => p.symbol),
      fixedPlaceholderValues: $source.fixedPlaceholderValues,
      _symbolSubstitutes: $source._symbolSubstitutes,
      joinAsLateral: $source.joinAsLateral,
    };
  }
}

export class PgSelectRowsStep<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
> extends __RowsStep<any> {
  declare readonly _dataType: readonly any[];
  static $$export = {
    moduleName: "@dataplan/pg",
    exportName: "PgSelectRowsStep",
  };

  public isSyncAndSafe = false;

  constructor($pgSelect: PgSelectStep<TResource>) {
    super($pgSelect);
  }

  public getClassStep(): PgSelectStep<TResource> {
    return this.getDepOptions<PgSelectStep<TResource>>(0).step;
  }

  getMeta(key: string) {
    return this.getClassStep().getMeta(key);
  }

  listItem(itemPlan: Step) {
    return this.getClassStep().listItem(itemPlan);
  }
}

function joinMatches(
  j1: PgSelectPlanJoin,
  j2: PgSelectPlanJoin,
  sqlIsEquivalent: (a: SQL, b: SQL) => boolean,
): boolean {
  if (j1.type === "cross") {
    if (j2.type !== j1.type) {
      return false;
    }
    if (!sqlIsEquivalent(j1.from, j2.from)) {
      return false;
    }
    if (!sqlIsEquivalent(j1.alias, j2.alias)) {
      return false;
    }
    return true;
  } else {
    if (j2.type !== j1.type) {
      return false;
    }
    if (!sqlIsEquivalent(j1.from, j2.from)) {
      return false;
    }
    if (!sqlIsEquivalent(j1.alias, j2.alias)) {
      return false;
    }
    if (!arraysMatch(j1.conditions, j2.conditions, sqlIsEquivalent)) {
      return false;
    }
    return true;
  }
}

function resultPreservesResourceKeys(
  info: Pick<PgSelectQueryInfo, "fromPreservesResourceKeys" | "joins">,
) {
  return (
    info.fromPreservesResourceKeys &&
    info.joins.every((join) => join.single === true)
  );
}

function makeOrderUniqueIfPossible<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(info: MutablePgSelectQueryInfo<TResource>): void {
  // Never re-order aggregates
  if (info.mode === "aggregate") return;
  // If we're already uniquely ordered, no need to order
  if (info.isOrderUnique !== false) return;
  // No need to order a unique record
  if (info.isUnique) return;
  const { resource, orders } = info;
  const identifiers = resource.identifiers;
  const defaultKey: PgResourceUnique | undefined = resource.uniques[0];
  if (defaultKey === undefined) return;
  if (orders.length === 0) {
    for (const attribute of defaultKey.attributes)
      orders.push({ attribute, direction: "ASC" });
    if (identifiers.includes(defaultKey)) {
      info.isOrderUnique = "resource";
      return;
    }
  }
  const includesAttribute = (name: string) =>
    orders.some((order) => order.attribute === name && !order.callback);
  if (
    orders.length > 0 &&
    identifiers.some((key) => key.attributes.every(includesAttribute))
  ) {
    info.isOrderUnique = "resource";
    return;
  }
  const identifier = identifiers.find((key) => key.isPrimary) ?? identifiers[0];
  // Retain the default ordering even when it cannot safely resume a page.
  const orderKey: PgResourceUnique | undefined =
    identifier ?? resource.uniques[0];
  if (orderKey == null) return;
  const direction = orders[0]?.direction ?? "ASC";
  for (const attribute of orderKey.attributes) {
    if (!includesAttribute(attribute)) orders.push({ attribute, direction });
  }
  info.isOrderUnique = identifier === undefined ? false : "resource";
}

export function pgSelect<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(options: PgSelectOptions<TResource>): PgSelectStep<TResource> {
  return new PgSelectStep(options);
}
exportAs("@dataplan/pg", pgSelect, "pgSelect");

/**
 * Turns a list of records (e.g. from PgSelectSingleStep.record()) back into a PgSelect.
 */
export function pgSelectFromRecords<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(
  resource: TResource,
  records:
    | PgClassExpressionStep<
        PgCodec<
          any,
          undefined,
          any,
          any,
          GetPgResourceCodec<TResource>,
          any,
          any
        >,
        TResource
      >
    | Step<readonly any[]>,
): PgSelectStep<TResource> {
  return new PgSelectStep<TResource>({
    resource,
    identifiers: [],
    from: (records) => sql`unnest(${records.placeholder})`,
    args: [{ step: records, pgCodec: listOfCodec(resource.codec) }],
  }) as PgSelectStep<TResource>;
}

exportAs("@dataplan/pg", pgSelectFromRecords, "pgSelectFromRecords");

export function sqlFromArgDigests(
  digests: readonly PgSelectArgumentDigest[],
): SQL {
  const args = digests.map((digest) => {
    if (digest.name) {
      return sql`${sql.identifier(digest.name)} := ${digest.placeholder}`;
    } else {
      return digest.placeholder;
    }
  });
  return digests.length > 1
    ? sql.indent(sql.join(args, ",\n"))
    : sql.join(args, ", ");
}
exportAs("@dataplan/pg", sqlFromArgDigests, "sqlFromArgDigests");

// Previously: digestsFromArgumentSpecs; now combined
export function pgFromExpression(
  $target: { getPgRoot(): PgRootStep },
  baseFrom: PgSelectFromOption,
  inParameters: readonly PgResourceParameter[] | undefined = undefined,
  specs: ReadonlyArray<PgSelectArgumentSpec | PgSelectArgumentDigest> = [],
): SQL {
  if (typeof baseFrom !== "function") {
    if (sql.isSQL(baseFrom)) {
      return baseFrom;
    } else {
      return baseFrom.callback($target.getPgRoot());
    }
  }
  if (specs.length === 0) {
    return baseFrom();
  }
  if (
    specs.every(
      (spec): spec is PgSelectArgumentDigest =>
        "placeholder" in spec && spec.placeholder != null,
    )
  ) {
    return baseFrom(...specs);
  }
  const $placeholderable = $target.getPgRoot();
  let parameters: readonly PgResourceParameter[];
  if (!inParameters) {
    const params: PgResourceParameter[] = [];
    for (const spec of specs) {
      if (spec.step) {
        if (spec.pgCodec) {
          params.push({
            name: spec.name ?? null,
            codec: spec.pgCodec,
            optional: true,
          });
        } else {
          params.push({
            name: spec.name ?? null,
            codec: spec.step.pgCodec,
            optional: true,
          });
        }
      } else {
        throw new Error(
          `Cannot use placeholder steps without passing accurate placeholders`,
        );
      }
    }
    parameters = params;
  } else {
    parameters = inParameters;
  }
  if (specs.length > parameters.length) {
    throw new Error(
      `Attempted to build function-like from expression for ${$placeholderable}, but insufficient parameter definitions (${parameters.length}) were provided for the arguments passed (${specs.length}).`,
    );
  }
  const digests: Array<
    PgSelectArgumentPlaceholder | PgSelectArgumentUnaryStep
  > = [];
  for (const spec of specs) {
    if (spec.step) {
      if (isDev) {
        assertSensible(spec.step);
      }
      const { step, name } = spec;

      const codec = "pgCodec" in spec ? spec.pgCodec : spec.step.pgCodec;
      if (step.getAndFreezeIsUnary()) {
        // It's a unary step; depend on it directly because it allows us to do
        // things like not passing parameters to PostgreSQL functions where
        // those parameters are optional. (Without this, we'd supply `null`
        // to these parameters, which would result in a different behavior.)
        digests.push({
          name,
          step,
        });
      } else {
        const placeholder = $placeholderable.placeholder(step, codec);
        digests.push({
          name,
          placeholder,
        });
      }
    } else {
      digests.push(spec);
    }
  }
  return $placeholderable.withLayerPlan(() =>
    $placeholderable.deferredSQL(
      new PgFromExpressionStep(baseFrom, parameters, digests),
    ),
  );
}

/** @internal */
class PgFromExpressionStep extends UnbatchedStep<SQL> {
  private digests: ReadonlyArray<
    PgSelectArgumentPlaceholder | PgSelectArgumentDepId
  >;
  private parameterAnalysis: ReturnType<typeof generatePgParameterAnalysis>;
  public isSyncAndSafe = true;
  private from: (...args: PgSelectArgumentDigest[]) => SQL;
  private parameters: readonly PgResourceParameter[];
  constructor(
    from: (...args: PgSelectArgumentDigest[]) => SQL,
    parameters: readonly PgResourceParameter[],
    digests: ReadonlyArray<
      PgSelectArgumentPlaceholder | PgSelectArgumentUnaryStep
    >,
  ) {
    super();
    this.from = from;
    this.parameters = parameters;
    if (this.getAndFreezeIsUnary() !== true) {
      throw new Error(`PgFromExpressionStep must be unary`);
    }
    this.parameterAnalysis = generatePgParameterAnalysis(this.parameters);
    this.digests = digests.map((digest) => {
      if (digest.step) {
        const { step, ...rest } = digest;
        const depId = this.addStrongDependency(digest.step);
        return { ...rest, depId };
      } else {
        return digest;
      }
    });
  }

  /** @internal */
  getDigest(index: number) {
    const digest = this.digests[index];
    if (!digest) return null;
    if (digest.depId != null) {
      const { depId, ...rest } = digest;
      return {
        ...rest,
        step: this.getDepOptions(depId).step,
      };
    } else {
      return digest;
    }
  }

  /** @internal */
  inlineInto($target: PgSelectStep) {
    return new PgFromExpressionStep(
      this.from,
      this.parameters,
      this.digests.map((d) => {
        if (d.depId != null) {
          const { depId, ...rest } = d;
          const step = this.getDep(depId);
          if (step instanceof PgClassExpressionStep) {
            const $parent = step.getParentStep();
            if ($parent instanceof PgSelectSingleStep) {
              const $pgSelect = $parent.getClassStep();
              if ($pgSelect === $target) {
                const { position, name } = rest;
                return {
                  position,
                  name,
                  placeholder: step.expression,
                };
              }
            }
          }
          return {
            ...rest,
            step,
          };
        } else {
          return d;
        }
      }),
    );
  }

  public deduplicate(
    peers: readonly PgFromExpressionStep[],
  ): readonly PgFromExpressionStep[] {
    return peers.filter((p) => {
      if (p.from !== this.from) {
        return false;
      }
      if (
        !arraysMatch(
          p.parameters,
          this.parameters,
          (a, b) =>
            a.name === b.name &&
            a.codec === b.codec &&
            a.notNull === b.notNull &&
            a.optional === b.optional &&
            a.extensions === b.extensions,
        )
      ) {
        return false;
      }
      if (
        !arraysMatch(p.digests, this.digests, (a, b) => {
          return (
            a.name === b.name &&
            a.position === b.position &&
            a.depId === b.depId &&
            a.placeholder === b.placeholder
          );
        })
      ) {
        return false;
      }
      return true;
    });
  }

  unbatchedExecute(_extra: UnbatchedExecutionExtra, ...deps: any[]): SQL {
    const digests = this.digests.map((d) =>
      d.depId != null ? { ...d, value: deps[d.depId] } : d,
    );
    return pgFromExpressionRuntime(
      this.from,
      this.parameters,
      digests,
      this.parameterAnalysis,
    );
  }
}

const $$generationCheck = Symbol("Used parameterAnalysis()");
export function generatePgParameterAnalysis(
  parameters: readonly PgResourceParameter[],
) {
  const parameterByName = Object.create(null) as Record<
    string,
    PgResourceParameter
  >;
  let indexAfterWhichAllArgsAreNamed = 0;
  for (let i = 0, l = parameters.length; i < l; i++) {
    const param = parameters[i];
    if (param.name != null) {
      parameterByName[param.name] = param;
    }
    // Note that `name = ''` counts as having no name.
    if (!param.name) {
      indexAfterWhichAllArgsAreNamed = i + 1;
    }
  }
  return {
    /** DO NOT GENERATE THIS OBJECT YOURSELF! Use generatePgParameterAnalysis(parameters) */
    [$$generationCheck]: parameters,
    parameterByName,
    indexAfterWhichAllArgsAreNamed,
  };
}

export function pgFromExpressionRuntime(
  from: (...args: PgSelectArgumentDigest[]) => SQL,
  parameters: readonly PgResourceParameter[],
  digests: ReadonlyArray<
    PgSelectArgumentPlaceholder | PgSelectArgumentRuntimeValue
  >,
  parameterAnalysis: ReturnType<
    typeof generatePgParameterAnalysis
  > = generatePgParameterAnalysis(parameters),
) {
  if (!parameterAnalysis[$$generationCheck]) {
    throw new Error(
      `You must not generate the parameter analysis yourself; use generatePgParameterAnalysis(parameters)`,
    );
  }
  if (parameterAnalysis[$$generationCheck] !== parameters) {
    throw new Error(
      `This parameter analysis was produced for a different set of parameters; perhaps you sliced the array?`,
    );
  }
  const { parameterByName, indexAfterWhichAllArgsAreNamed } = parameterAnalysis;
  /**
   * If true, we can only use named parameters now. Set this if we skip an
   * entry, or if the input has a name that doesn't match the parameter name.
   */
  let namedOnly = false;
  let argIndex = 0;

  const args: PgSelectArgumentDigest[] = [];
  for (
    let digestIndex = 0, digestsCount = digests.length;
    digestIndex < digestsCount;
    digestIndex++
  ) {
    const digest = digests[digestIndex];
    if (
      !namedOnly &&
      // Note that name can be the empty string, we treat that as "no name"
      digest.name &&
      parameters[digestIndex].name !== digest.name
    ) {
      namedOnly = true;
    }
    if (namedOnly && !digest.name) {
      throw new Error(
        `Cannot have unnamed argument after named arguments at index ${digestIndex}`,
      );
    }
    const parameter = namedOnly
      ? parameterByName[digest.name!]
      : parameters[digestIndex];
    if (!parameter) {
      throw new Error(
        `Could not determine parameter for argument at index ${digestIndex}${
          digest.name ? ` (${digest.name})` : ""
        }`,
      );
    }
    let sqlValue: SQL;
    if (digest.placeholder) {
      // It's a placeholder, always use it
      sqlValue = digest.placeholder;
    } else {
      const dep = digest.value;
      if (
        dep === undefined &&
        (namedOnly ||
          (parameter.optional &&
            digestIndex >= indexAfterWhichAllArgsAreNamed - 1))
      ) {
        namedOnly = true;
        continue;
      }
      sqlValue = sqlValueWithCodec(dep ?? null, parameter.codec);
    }
    if (namedOnly) {
      args.push({
        placeholder: sqlValue,
        name: parameter.name!,
      });
    } else {
      args.push({
        placeholder: sqlValue,
        position: argIndex++,
      });
    }
  }
  return from(...args);
}

exportAs("@dataplan/pg", pgFromExpression, "pgFromExpression");

export function getFragmentAndCodecFromOrder(
  alias: SQL,
  order: PgOrderSpec,
  codecOrCodecs: PgCodec | PgCodec[],
): { fragment: SQL; codec: PgCodec; isNullable: boolean | undefined } {
  if (order.attribute != null) {
    const isArray = Array.isArray(codecOrCodecs);
    const col = (isArray ? codecOrCodecs[0] : codecOrCodecs).attributes![
      order.attribute
    ];
    const colVia = col.via;
    const colCodec = col.codec;
    if (isArray) {
      for (const codec of codecOrCodecs) {
        const attr = codec.attributes![order.attribute];
        if (attr.codec !== colCodec || attr.via !== colVia) {
          throw new Error(
            `Order by attribute '${
              order.attribute
            }' not allowed - this attribute has different codecs (${
              codec.attributes![order.attribute].codec.name
            } != ${colCodec.name}) in different parents (${
              codecOrCodecs[0].name
            } vs ${codec.name})`,
          );
        }
      }
    }
    // A domain's not-null check does not exclude stored SQL nulls.
    const colIsNullable =
      !!colCodec.domainOfCodec || (!col.notNull && !colCodec.notNull);
    let colFrag: SQL;
    if (colVia) {
      // TODO: consider solving this with a subquery.
      // colFrag = sql`(select ${newAlias}.${sql.identifier(order.attribute)} from ${relatedTable} ${newAlias} where ${joinConditions})`;
      throw new Error(
        `May not order by attribute that has 'via', please use expression instead`,
      );
    } else {
      colFrag = sql`${alias}.${sql.identifier(order.attribute)}`;
    }
    if (order.callback) {
      const [fragment, codec, isNullable] = order.callback(
        colFrag,
        colCodec,
        colIsNullable,
      );
      return { fragment, codec, isNullable };
    } else {
      return { fragment: colFrag, codec: colCodec, isNullable: colIsNullable };
    }
  } else {
    const { fragment, codec, nullable: isNullable } = order;
    return { fragment, codec, isNullable };
  }
}

function calculateOrderBySQL(params: {
  reverse: boolean;
  orders: ReadonlyArray<PgOrderSpec>;
  alias: SQL;
  codec: PgCodec;
}) {
  const { reverse, orders: rawOrders, alias, codec } = params;
  const orders = reverse
    ? rawOrders.map(
        (o): PgOrderSpec => ({
          ...o,
          direction: o.direction === "ASC" ? "DESC" : "ASC",
          nulls:
            o.nulls === "LAST"
              ? "FIRST"
              : o.nulls === "FIRST"
                ? "LAST"
                : o.nulls,
        }),
      )
    : rawOrders;
  return orders.length > 0
    ? sql`\norder by ${sql.join(
        orders.map((o) => {
          const { fragment: frag } = getFragmentAndCodecFromOrder(
            alias,
            o,
            codec,
          );
          return sql`${frag} ${o.direction === "ASC" ? sql`asc` : sql`desc`}${
            o.nulls === "LAST"
              ? sql` nulls last`
              : o.nulls === "FIRST"
                ? sql` nulls first`
                : sql.blank
          }`;
        }),
        ", ",
      )}`
    : sql.blank;
}

interface PgSelectQueryInfo<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
> extends PgStmtCommonQueryInfo,
    PgStmtCompileQueryInfo {
  /** For debugging only */
  readonly sourceStepDescription: string;
  readonly name: string;
  readonly resource: TResource;
  readonly mode: PgSelectMode;
  /** Are we fetching just one record? */
  readonly isUnique: boolean;
  /**
   * As `isUnique`, but with additional checks: no ordering, pagination, aggregation, etc
   *
   * @experimental
   */
  readonly isSimpleUnique: boolean;
  readonly joinAsLateral: boolean;
  /** Is the order that was established at planning time unique? */
  readonly isOrderUnique: boolean | "resource";
  readonly fixedPlaceholderValues: ReadonlyMap<symbol, SQL>;
  readonly _symbolSubstitutes: ReadonlyMap<symbol, symbol>;
  readonly needsGroups: boolean;

  readonly selects: ReadonlyArray<SQL>;
  readonly from: SQL;
  readonly fromPreservesResourceKeys: boolean;
  readonly joins: ReadonlyArray<PgSelectPlanJoin>;
  readonly conditions: ReadonlyArray<SQL>;
  readonly orders: ReadonlyArray<PgOrderSpec>;
  readonly relationJoins: ReadonlyMap<
    keyof GetPgResourceRelations<TResource>,
    SQL
  >;
  readonly meta: { readonly [key: string]: any };

  readonly pageRequirements: {
    start: boolean;
    end: boolean;
    next: boolean;
    staticBounds: boolean;
  } | null;
}

type CoreInfo<TResource extends PgResource<any, any, any, any, any, any, any>> =
  Readonly<Omit<PgSelectQueryInfo<TResource>, "placeholders" | "deferreds">>;

function cursorPosition<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(info: MutablePgSelectQueryInfo<TResource>): SQL {
  const ordering =
    info.orders.length === 0
      ? sql`partition by 1`
      : calculateOrderBySQL({
          reverse: false,
          orders: info.orders,
          alias: info.alias,
          codec: info.resource.codec,
        });
  return sql`row_number() over (${ordering})`;
}

/** A legacy value cursor on a collection now using positional cursors.
 * Apply its boundary after numbering, so returned positions stay absolute. */
interface LegacyCursorWindow {
  position: SQL;
  conditions: SQL[];
}

interface MutablePgSelectQueryInfo<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
> extends CoreInfo<TResource>,
    MutablePgStmtCommonQueryInfo {
  legacyCursorWindow: LegacyCursorWindow | null;
  readonly selects: Array<SQL>;
  readonly joins: Array<PgSelectPlanJoin>;
  readonly conditions: Array<SQL>;
  readonly orders: Array<PgOrderSpec>;
  readonly groups: Array<PgGroupSpec>;
  readonly havingConditions: Array<SQL>;
  isOrderUnique: boolean | "resource";
  readonly relationJoins: Map<keyof GetPgResourceRelations<TResource>, SQL>;
  readonly meta: Record<string, any>;
  readonly groupIndicies: Array<{
    readonly index: number;
    readonly codec: PgCodec;
  }> | null;
}

interface ResolvedPgSelectQueryInfo<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
> extends CoreInfo<TResource>,
    ResolvedPgStmtCommonQueryInfo {
  readonly legacyCursorWindow: LegacyCursorWindow | null;
  readonly groups: ReadonlyArray<PgGroupSpec>;
  readonly havingConditions: ReadonlyArray<SQL>;
}

function buildTheQueryCore<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
>(
  rawInfo: Omit<CoreInfo<TResource>, "executionDetails">,
  executionDetails: PgStmtCommonQueryInfo["executionDetails"],
) {
  const info: MutablePgSelectQueryInfo<TResource> = {
    ...rawInfo,
    executionDetails,

    // Make mutable:
    selects: [...rawInfo.selects],
    conditions: [...rawInfo.conditions],
    orders: [...rawInfo.orders],
    groups: [...rawInfo.groups],
    havingConditions: [...rawInfo.havingConditions],
    relationJoins: new Map(rawInfo.relationJoins),
    joins: [...rawInfo.joins],
    meta: { __proto__: null, ...rawInfo.meta },

    // Will be populated by applyConditionFromCursor
    legacyCursorWindow: null,
    cursorLower: null,
    cursorUpper: null,
    cursorDigest: null,
    cursorIndicies: rawInfo.needsCursor ? [] : null,
    groupIndicies: rawInfo.needsGroups ? [] : null,

    // Will be populated by applyCommonPaginationStuff
    first: null,
    last: null,
    offset: null,
    shouldReverseOrder: false,
  };

  function selectAndReturnIndex(rawExpression: RuntimeSQLThunk): number {
    const expression = runtimeScopedSQL(rawExpression);
    const existingIndex = info.selects.findIndex((s) =>
      sql.isEquivalent(s, expression),
    );
    if (existingIndex >= 0) return existingIndex;
    return info.selects.push(expression) - 1;
  }

  const meta = info.meta;
  const makeBuilder = (): PgSelectQueryBuilder & SQLable => ({
    mode: info.mode,
    alias: info.alias,
    [$$toSQL]() {
      return info.alias;
    },
    selectAndReturnIndex,
    join(spec) {
      info.joins.push(runtimeScopedSQL(spec));
    },
    setMeta(key, value) {
      meta[key] = value;
    },
    getMetaRaw(key) {
      return meta[key];
    },
    orderBy(spec) {
      if (info.mode !== "aggregate") {
        info.orders.push(validateOrderSpec(runtimeScopedSQL(spec)));
      } else {
        // Throw it away?
        // Maybe later we can use it in the aggregates themself - e.g. `array_agg(... order by <blah>)`
      }
    },
    setOrderIsUnique(scope) {
      if (info.isOrderUnique !== true) info.isOrderUnique = scope ?? true;
    },
    /** @experimental */
    getOrderIsUnique() {
      return info.isOrderUnique !== false;
    },
    singleRelation(relationIdentifier) {
      // NOTE: this is almost an exact copy of the same method on PgSelectStep,
      // except using `info`... We should harmonize them.
      const relation = info.resource.getRelation(
        relationIdentifier,
      ) as PgCodecRelation;
      if (!relation) {
        throw new Error(
          `${info.resource} does not have a relation named '${String(
            relationIdentifier,
          )}'`,
        );
      }
      if (!relation.isUnique) {
        throw new Error(
          `${info.resource} relation '${String(
            relationIdentifier,
          )}' is not unique so cannot be used with singleRelation`,
        );
      }

      const { remoteResource, localAttributes, remoteAttributes } = relation;

      // Join to this relation if we haven't already
      const cachedAlias = info.relationJoins.get(relationIdentifier);
      if (cachedAlias) {
        return cachedAlias;
      }
      const alias = sql.identifier(Symbol(relationIdentifier as string));
      if (typeof remoteResource.from === "function") {
        throw new Error(
          "Callback sources not currently supported via singleRelation",
        );
      }
      info.joins.push({
        type: "left",
        single: true,
        from: remoteResource.from,
        alias,
        conditions: localAttributes.map(
          (col, i) =>
            sql`${info.alias}.${sql.identifier(
              col as string,
            )} = ${alias}.${sql.identifier(remoteAttributes[i] as string)}`,
        ),
      });
      info.relationJoins.set(relationIdentifier, alias);
      return alias;
    },
    where(rawCondition) {
      const condition = runtimeScopedSQL(rawCondition);
      if (sql.isSQL(condition)) {
        info.conditions.push(condition);
      } else {
        switch (condition.type) {
          case "attribute": {
            info.conditions.push(
              condition.callback(
                sql`${info.alias}.${sql.identifier(condition.attribute)}`,
              ),
            );
            break;
          }
          default: {
            const never: never = condition.type;
            console.error("Unsupported condition: ", never);
            throw new Error(`Unsupported condition`);
          }
        }
      }
    },
    groupBy(spec) {
      info.groups.push(runtimeScopedSQL(spec));
    },
    having(rawCondition) {
      const condition = runtimeScopedSQL(rawCondition);
      if (info.mode !== "aggregate") {
        throw new SafeError(`Cannot add having to a non-aggregate query`);
      }
      if (sql.isSQL(condition)) {
        info.havingConditions.push(condition);
      } else {
        const never: never = condition;
        console.error("Unsupported condition: ", never);
        throw new Error(`Unsupported condition`);
      }
    },
    whereBuilder() {
      return new PgCondition(this);
    },
    havingBuilder() {
      return new PgCondition(this, true);
    },
  });

  const { count, values } = info.executionDetails;
  if (info.applyDepIds.length > 0) {
    const builder = makeBuilder();
    for (const applyDepId of info.applyDepIds) {
      const val = values[applyDepId].unaryValue();
      if (Array.isArray(val)) {
        val.forEach((v) => v?.(builder));
      } else {
        val?.(builder);
      }
    }
  }

  // beforeLock("orderBy"): Now the runtime orders/etc have been added, mutate `orders` to be unique
  makeOrderUniqueIfPossible(info);

  // A key on the base relation cannot identify copies introduced by a
  // replacement FROM or a multiplying join. Keep the requested ordering for
  // materialization and number the actual result when a public cursor is used.
  if (info.isOrderUnique === "resource") {
    info.isOrderUnique = resultPreservesResourceKeys(info);
  }

  // afterLock("orderBy"): Now the runtime orders/etc have been performed,

  const after = getUnary<any[] | null>(values, info.afterStepId);
  const before = getUnary<any[] | null>(values, info.beforeStepId);

  if (info.needsCursor || after != null || before != null) {
    const digest = getOrderByDigest(info);
    info.cursorDigest =
      info.orders.length > 0 &&
      !info.isOrderUnique &&
      info.resource.uniques.length > 0
        ? `position-${digest}`
        : digest;
  }

  if (
    info.cursorDigest?.startsWith("position-") &&
    ((after != null && after[0] !== info.cursorDigest) ||
      (before != null && before[0] !== info.cursorDigest))
  ) {
    info.legacyCursorWindow = {
      position: cursorPosition(info),
      conditions: [],
    };
  }

  if (info.cursorIndicies) {
    // PERF: calculate cursorDigest here instead?
    if (info.orders.length > 0 && !info.cursorDigest?.startsWith("position-")) {
      for (const o of info.orders) {
        const {
          fragment: frag,
          codec,
          isNullable,
        } = getFragmentAndCodecFromOrder(info.alias, o, info.resource.codec);
        info.cursorIndicies.push({
          index: selectAndReturnIndex(
            codec.castFromPg
              ? codec.castFromPg(frag, o.nullable === false)
              : sql`${frag}::text`,
          ),
          codec,
          nullable: info.isOrderUnique && isNullable,
        });
      }
    } else {
      // A materialized collection without a total order uses positional cursors.
      const position =
        info.legacyCursorWindow?.position ?? cursorPosition(info);
      info.cursorIndicies.push({
        index: selectAndReturnIndex(sql`(${position})::text`),
        codec: TYPES.int,
      });
    }
  }

  if (info.groupIndicies) {
    if (info.groups.length > 0) {
      for (const o of info.groups) {
        const { codec, fragment, guaranteedNotNull = false } = o;
        info.groupIndicies.push({
          index: selectAndReturnIndex(
            codec.castFromPg
              ? codec.castFromPg(fragment, guaranteedNotNull)
              : sql`${fragment}::text`,
          ),
          codec,
        });
      }
    } else {
      // No grouping
    }
  }

  // apply conditions from the cursor
  applyConditionFromCursor(info, "after", after);
  applyConditionFromCursor(info, "before", before);

  applyCommonPaginationStuff(info);

  /****************************************
   *                                      *
   *      ALL MUTATION NOW COMPLETE       *
   *                                      *
   ****************************************/

  return {
    count,
    info,
    meta,
  };
}

function buildTheQuery<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
>(
  rawInfo: Omit<PgSelectQueryInfo<TResource>, "executionDetails">,
  executionDetails: PgStmtCommonQueryInfo["executionDetails"],
): QueryBuildResult {
  const { placeholders, deferreds, fixedPlaceholderValues } = rawInfo;
  const { count, info, meta } = runtimeScopedSQL(() =>
    buildTheQueryCore(rawInfo, executionDetails),
  );

  const {
    name,
    hasSideEffects,
    forceIdentity,

    first,
    last,
    offset,
    shouldReverseOrder,
    cursorDigest,
    cursorIndicies,
    groupIndicies,
  } = info;

  const {
    queryValues,
    placeholderValues,
    identifiersSymbol,
    identifiersAlias,
  } = makeValues({ executionDetails, placeholders, deferreds }, name);

  // Handle fixed placeholder values
  for (const [key, value] of fixedPlaceholderValues) {
    placeholderValues.set(key, value);
  }
  const usesIdentifiers =
    queryValues.length > 0 ||
    (count !== 1 && (forceIdentity || hasSideEffects));
  const canPaginate =
    info.isOrderUnique === true &&
    info.orders.length > 0 &&
    info.mode === "normal" &&
    last == null &&
    !shouldReverseOrder;
  let pageKeys: ReturnType<typeof getFragmentAndCodecFromOrder>[] | undefined;
  const keyStart = info.selects.length;
  const makeQuery: MakeSelectQuery = ({
    pageOffset,
    pageSize,
    readKeys,
    resume,
  }) => {
    const keys = readKeys
      ? (pageKeys ??= info.orders.map((order) =>
          getFragmentAndCodecFromOrder(info.alias, order, info.resource.codec),
        ))
      : undefined;
    const sourceInfo =
      keys !== undefined
        ? {
            ...info,
            selects: [
              ...info.selects,
              ...keys.map(({ fragment }) => sql`${fragment}::text`),
            ],
            conditions: resume
              ? [
                  ...info.conditions,
                  sql`${identifiersAlias}.active is true`,
                  orderBoundary(
                    info,
                    "after",
                    (i) =>
                      sql`${identifiersAlias}.${sql.identifier("key" + i)}`,
                  ),
                ]
              : info.conditions,
            offset: resume ? null : info.offset,
          }
        : info;
    const options = { placeholderValues };
    if (usesIdentifiers || resume) {
      const rowIdentifierIndex = sourceInfo.selects.length;
      const query = buildQueryFromParts(
        buildQueryParts(sourceInfo, {
          pageSize,
          pageOffset,
          identifier: sql`${identifiersAlias}.idx`,
        }),
      );
      const identifierIndex = rowIdentifierIndex;

      // PERF: if the query does not have a limit/offset; should we use an
      // `inner join` in a flattened query instead of a wrapped query with
      // `lateral`?

      const wrapperSymbol = Symbol(name + "_result");
      const wrapperAlias = sql.identifier(wrapperSymbol);

      const {
        text: lateralText,
        values: rawSqlValues,
        [$$symbolToIdentifier]: symbolToIdentifier,
      } = sql.compile(
        sql`lateral (${sql.indent(query)}) as ${wrapperAlias}`,
        options,
      );

      const identifiersAliasText = symbolToIdentifier.get(identifiersSymbol);
      const wrapperAliasText = symbolToIdentifier.get(wrapperSymbol);

      /*
       * IMPORTANT: these wrapper queries are necessary so that queries
       * that have a limit/offset get the limit/offset applied _per
       * identifier group_; that's why this cannot just be another "from"
       * clause.
       */
      const text = `\
with ${identifiersAliasText} as materialized (
  select ids.ordinality - 1 as idx${
    queryValues.length > 0
      ? `, ${queryValues
          .map(({ codec }, idx) => {
            return `(ids.value->>${idx})::${
              sql.compile(codec.sqlType).text
            } as "id${idx}"`;
          })
          .join(", ")}`
      : ""
  }${resume ? keys!.map(({ codec }, i) => `, (ids.value->>${queryValues.length + i})::${sql.compile(codec.sqlType).text} as "key${i}"`).join("") + `, (ids.value->>${queryValues.length + keys!.length})::bool as active` : ""} from json_array_elements($${
    rawSqlValues.length + 1
  }::json) with ordinality as ids
)
select ${wrapperAliasText}.*
from ${identifiersAliasText},
${lateralText};`;

      return { text, rawSqlValues, identifierIndex };
    } else {
      const query = buildQueryFromParts(
        buildQueryParts(sourceInfo, { pageSize, pageOffset }),
      );
      const { text, values: rawSqlValues } = sql.compile(
        sql`${query};`,
        options,
      );
      return { text, rawSqlValues, identifierIndex: null };
    }
  };

  const cursorDetails: PgCursorDetails | undefined =
    cursorDigest != null && cursorIndicies != null
      ? {
          digest: cursorDigest,
          indicies: cursorIndicies,
        }
      : undefined;
  const groupDetails: PgGroupDetails | undefined = groupIndicies
    ? { indicies: groupIndicies }
    : undefined;

  return {
    meta,
    makeQuery: needsNoPageRows(info) ? null : makeQuery,
    usesIdentifiers,
    keyStart,
    keyLength: canPaginate ? info.orders.length : 0,
    canPaginate,
    visibleBoundaryCount: visibleBoundaryCount(info),
    shouldReverseOrder,
    queryValues,
    first,
    last,
    offset,
    cursorDetails,
    groupDetails,
  };
}

type StaticKeys =
  | "sourceStepDescription"
  | "forceIdentity"
  | "havingConditions"
  | "mode"
  | "hasSideEffects"
  | "name"
  | "alias"
  | "symbol"
  | "resource"
  | "groups"
  | "orders"
  | "selects"
  | "fetchOneExtra"
  | "pageRequirements"
  | "fromPreservesResourceKeys"
  | "isOrderUnique"
  | "isUnique"
  | "isSimpleUnique"
  | "conditions"
  | "from"
  | "joins"
  | "needsCursor"
  | "needsGroups"
  | "relationJoins"
  | "meta"
  | "placeholderSymbols"
  | "deferredSymbols"
  | "fixedPlaceholderValues"
  | "_symbolSubstitutes"
  | "joinAsLateral";

type StaticInfo<
  TResource extends PgResource<any, any, any, any, any, any, any>,
> = Pick<CoreInfo<TResource>, StaticKeys>;

class PgSelectInlineApplyStep<
  TResource extends PgResource<any, any, any, any, any, any, any>,
> extends Step {
  static $$export = {
    moduleName: "@dataplan/pg",
    exportName: "PgSelectInlineApplyStep",
  };
  public isSyncAndSafe = true;

  private staticInfo: StaticInfo<TResource>;
  private firstStepId: number | null;
  private lastStepId: number | null;
  private offsetStepId: number | null;
  private afterStepId: number | null;
  private beforeStepId: number | null;
  private applyDepIds: number[];

  private skipJoin: boolean;
  private identifier: string;
  private viaSubquery: boolean;
  constructor(
    identifier: string,
    viaSubquery: boolean,
    details: {
      staticInfo: StaticInfo<TResource>;
      $first: Step | null;
      $last: Step | null;
      $offset: Step | null;
      $after: Step | null;
      $before: Step | null;
      applySteps: Step[];
      /** @internal @experimental */
      skipJoin?: boolean;
    },
  ) {
    super();
    this.identifier = identifier;
    this.viaSubquery = viaSubquery;
    const {
      staticInfo,
      $first,
      $last,
      $offset,
      $after,
      $before,
      applySteps,
      skipJoin,
    } = details;
    this.skipJoin = skipJoin ?? false;
    this.staticInfo = staticInfo;
    this.firstStepId = $first ? this.addUnaryDependency($first) : null;
    this.lastStepId = $last ? this.addUnaryDependency($last) : null;
    this.offsetStepId = $offset ? this.addUnaryDependency($offset) : null;
    this.afterStepId = $after ? this.addUnaryDependency($after) : null;
    this.beforeStepId = $before ? this.addUnaryDependency($before) : null;
    this.applyDepIds = applySteps.map(($apply) =>
      this.addUnaryDependency($apply),
    );
  }

  execute(executionDetails: ExecutionDetails) {
    if (executionDetails.count !== 1) {
      throw new Error(`PgSelectInlineApplyStep must be unary!`);
    }
    return [
      (queryBuilder: PgSelectQueryBuilder) => {
        const { parts, info, meta } = buildPartsForInlining({
          executionDetails,

          // My own dependencies
          firstStepId: this.firstStepId,
          lastStepId: this.lastStepId,
          offsetStepId: this.offsetStepId,
          afterStepId: this.afterStepId,
          beforeStepId: this.beforeStepId,
          applyDepIds: this.applyDepIds,

          // Data that's independent of dependencies
          ...this.staticInfo,
          sourceStepDescription: `PgSelectInlineApplyStep[${this.id}] (from ${this.staticInfo.sourceStepDescription})`,
        });

        const { cursorDigest, cursorIndicies, groupIndicies } = info;
        const cursorDetails: PgCursorDetails | undefined =
          cursorDigest != null && cursorIndicies != null
            ? {
                digest: cursorDigest,
                indicies: cursorIndicies,
              }
            : undefined;
        const groupDetails: PgGroupDetails | undefined =
          groupIndicies != null ? { indicies: groupIndicies } : undefined;

        if (this.viaSubquery) {
          const {
            first,
            last,
            offset,
            fetchOneExtra,
            meta,
            shouldReverseOrder,
            isSimpleUnique,
          } = info;
          let selectIndex: number | null = null;
          if (!needsNoPageRows(info)) {
            const baseQuery = buildQueryFromParts(parts, true);
            selectIndex = queryBuilder.selectAndReturnIndex(
              isSimpleUnique
                ? sql`(${sql.indent(baseQuery)})::text`
                : sql`array(${sql.indent(baseQuery)})::text`,
            );
          }

          const details: PgSelectInlineViaSubqueryDetails = {
            cursorDetails,
            groupDetails,
            shouldReverseOrder,
            fetchOneExtra,
            selectIndex,
            visibleBoundaryCount: visibleBoundaryCount(info),
            first,
            last,
            offset,
            isSimpleUnique,
            meta,
          };
          queryBuilder.setMeta(this.identifier, details);
        } else {
          const { whereConditions, joins, selects } = parts;
          const { from, alias, resource, joinAsLateral } = this.staticInfo;
          const where = buildWhereOrHaving(
            sql`/* WHERE becoming ON */`,
            whereConditions,
          );
          if (!this.skipJoin) {
            queryBuilder.join({
              type: "left",
              single: true,
              from,
              alias,
              attributeNames: resource.codec.attributes ? sql.blank : sql`(v)`,
              // Note the WHERE is now part of the JOIN condition (since
              // it's a LEFT JOIN).
              conditions: where !== sql.blank ? [where] : [],
              lateral: joinAsLateral,
            });
          }
          for (const join of joins) {
            queryBuilder.join(join);
          }
          const selectIndexes = selects.map((s) =>
            queryBuilder.selectAndReturnIndex(s),
          );
          const details: PgSelectInlineViaJoinDetails = {
            selectIndexes,
            cursorDetails,
            groupDetails,
            meta,
          };
          queryBuilder.setMeta(this.identifier, details);
        }
      },
    ];
  }
}

interface PgSelectInlineViaJoinDetails {
  selectIndexes: number[];
  cursorDetails: PgCursorDetails | undefined;
  groupDetails: PgGroupDetails | undefined;
  meta: Record<string, any>;
}
interface PgSelectInlineViaSubqueryDetails {
  selectIndex: number | null;
  cursorDetails: PgCursorDetails | undefined;
  groupDetails: PgGroupDetails | undefined;
  meta: Record<string, any>;
  fetchOneExtra: boolean;
  visibleBoundaryCount: number | null;
  first: Maybe<number>;
  last: Maybe<number>;
  offset: Maybe<number>;
  isSimpleUnique: boolean;
  shouldReverseOrder: boolean;
}

function buildPartsForInlining<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource,
>(rawInfo: CoreInfo<TResource>) {
  const coreResult = buildTheQueryCore(rawInfo, rawInfo.executionDetails);
  return {
    ...coreResult,
    parts: buildQueryParts(coreResult.info),
  };
}

function applyConditionFromCursor<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(
  info: MutablePgSelectQueryInfo<TResource>,
  beforeOrAfter: "before" | "after",
  parsedCursor: Maybe<any[]>,
): void {
  if (parsedCursor == null) return;
  const { orders, cursorDigest } = info;
  if (cursorDigest == null) {
    throw new Error(`Cursor passed, but could not determine order digest.`);
  }
  const orderCount = orders.length;

  const supplied = parsedCursor.length - 1;
  const prefix =
    supplied > 0 && supplied < orderCount ? orders.slice(0, supplied) : orders;
  const positional =
    parsedCursor[0] === cursorDigest && cursorDigest.startsWith("position-");
  if (supplied > orderCount && orderCount > 0 && info.isOrderUnique === true) {
    // Earlier releases appended the default unique even when the requested
    // order already contained another complete identifier.
    const legacyOrders = orders.slice();
    const key: PgResourceUnique | undefined = info.resource.uniques[0];
    for (const attribute of key?.attributes ?? []) {
      if (
        !orders.some(
          (order) => order.attribute === attribute && !order.callback,
        )
      ) {
        legacyOrders.push({ attribute, direction: orders[0].direction });
      }
    }
    validateParsedCursor(
      parsedCursor,
      getOrderByDigest(info, legacyOrders),
      legacyOrders.length,
      beforeOrAfter,
    );
  } else {
    const digest =
      !positional && (prefix !== orders || cursorDigest.startsWith("position-"))
        ? getOrderByDigest(info, prefix)
        : cursorDigest;
    validateParsedCursor(
      parsedCursor,
      digest,
      positional ? 1 : prefix.length,
      beforeOrAfter,
    );
  }

  if (orderCount === 0 || positional) {
    // Natural pagination `['natural', N]`
    const n = parsedCursor[1];
    if (!Number.isSafeInteger(n) || n < 0)
      throw new SafeError("Invalid positional cursor");
    if (info.legacyCursorWindow !== null) {
      const { position, conditions } = info.legacyCursorWindow;
      conditions.push(
        sql`${position} ${beforeOrAfter === "after" ? sql`>` : sql`<`} ${sql.value(n)}::bigint`,
      );
    } else if (beforeOrAfter === "after") {
      info.cursorLower = n;
    } else {
      info.cursorUpper = n;
    }
    return;
  }
  if (prefix !== orders || info.isOrderUnique === false) {
    // Older cursors can omit a newly appended tie-breaker. A complete
    // unique key with non-null components still identifies its boundary.
    const unambiguous =
      resultPreservesResourceKeys(info) &&
      (info.resource.uniques as readonly PgResourceUnique[]).some(
        (key) =>
          key.isIdentifier !== false &&
          key.attributes.every((attribute) =>
            prefix.some(
              (order, i) =>
                order.attribute === attribute &&
                !order.callback &&
                parsedCursor[i + 1] != null,
            ),
          ),
      );
    if (!unambiguous) {
      throw new SafeError(
        `Ambiguous '${beforeOrAfter}' cursor. Restart pagination with the current ordering.`,
      );
    }
  }

  (info.legacyCursorWindow?.conditions ?? info.conditions).push(
    orderBoundary(
      info,
      beforeOrAfter,
      (i, codec) => sql`${sql.value(parsedCursor[i + 1])}::${codec.sqlType}`,
      prefix,
    ),
  );
}

function orderBoundary(
  info: ResolvedPgSelectQueryInfo | MutablePgSelectQueryInfo,
  beforeOrAfter: "before" | "after",
  boundaryValue: (index: number, codec: PgCodec) => SQL,
  orders = info.orders,
): SQL {
  const { alias, resource } = info;
  const orderCount = orders.length;
  const orderFragmentAndCodecs = orders.map((order) =>
    getFragmentAndCodecFromOrder(alias, order, resource.codec),
  );

  /**
   * We can use the `(a, b, c) < (a1, b1, c1)` syntax IF:
   * - None of the order fragments are nullable
   * - All the order directions are the same (all ASC or all DESC)
   */
  const firstDirection = orders[0].direction;
  const tupleComparable =
    orderCount > 1 &&
    orderFragmentAndCodecs.every(
      ({ isNullable }, i) =>
        !isNullable && orders[i].direction === firstDirection,
    );
  if (tupleComparable) {
    // We can do this with a tuple comparison
    const direction = firstDirection;
    const gt =
      (direction === "ASC" && beforeOrAfter === "after") ||
      (direction === "DESC" && beforeOrAfter === "before");
    const comparator = gt ? sql`>` : sql`<`;
    const expressionTuple: SQL[] = [];
    const valueTuple: SQL[] = [];
    for (let i = 0; i < orderCount; i++) {
      const { fragment: orderFragment, codec: orderCodec } =
        orderFragmentAndCodecs[i];
      const sqlValue = boundaryValue(i, orderCodec);
      expressionTuple.push(orderFragment);
      valueTuple.push(sqlValue);
    }
    const sqlExpressions = sql.join(expressionTuple, ", ");
    const sqlValues = sql.join(valueTuple, ", ");
    const finalCondition = sql`${sql.parens(sqlExpressions, true)} ${comparator} ${sql.parens(sqlValues, true)}`;
    return finalCondition;
  }

  const condition = (i = 0): SQL => {
    const order = orders[i];
    const {
      fragment: orderFragment,
      codec: orderCodec,
      isNullable: nullable,
    } = orderFragmentAndCodecs[i];
    const { nulls, direction } = order;
    const sqlValue = boundaryValue(i, orderCodec);

    // For the truth-table of this code, have a look at this spreadsheet:
    // https://docs.google.com/spreadsheets/d/1m5H-4IRAjhx_Z8v7nd2wMTbmx1dOBof9IroW3WUYE7s/edit?usp=sharing
    //
    // Note: A = cursor value, B = table value
    // i.e. A = sqlValue, B = fragment

    const gt =
      (direction === "ASC" && beforeOrAfter === "after") ||
      (direction === "DESC" && beforeOrAfter === "before");

    const nullsFirst =
      nulls === "FIRST"
        ? true
        : nulls === "LAST"
          ? false
          : // NOTE: PostgreSQL states that by default DESC = NULLS FIRST,
            // ASC = NULLS LAST
            direction === "DESC";

    // Simple less than or greater than
    const comparator = gt ? sql`>` : sql`<`;
    let fragment = sql`${orderFragment} ${comparator} ${sqlValue}`;

    // Nullable, so now handle if one is null but the other isn't
    if (nullable) {
      const useAIsNullAndBIsNotNull =
        (nullsFirst && beforeOrAfter === "after") ||
        (!nullsFirst && beforeOrAfter === "before");
      const oneIsNull = useAIsNullAndBIsNotNull
        ? sql`${sqlValue} is null and ${orderFragment} is not null`
        : sql`${sqlValue} is not null and ${orderFragment} is null`;
      fragment = sql`((${fragment}) or (${oneIsNull}))`;
    }

    // Finally handle if they're equal - recurse
    if (i < orderCount - 1) {
      const equals = nullable ? sql`is not distinct from` : sql`=`;
      const aEqualsB = sql`${orderFragment} ${equals} ${sqlValue}`;
      fragment = sql`(${fragment})
or (
${sql.indent`${aEqualsB}
and ${sql.indent(sql.parens(condition(i + 1)))}`}
)`;
    }

    return fragment;
  };

  /*
     * We used to allow the cursor to be null or string; but we now _only_ run
     * this code when the `evalIs(null) || evalIs(undefined)` returns false. So
     * we know that the cursor must exist, so therefore we don't need to add
     * this extra condition.
    // If the cursor is null then no condition is needed
    const cursorIsNullPlaceholder = this.placeholder(
      lambda($parsedCursorPlan, (cursor) => cursor == null),
      TYPES.boolean
    );
    const finalCondition = sql`(${condition()}) or (${cursorIsNullPlaceholder} is true)`;
    */
  return condition();
}

/**
 * So we can quickly detect if cursors are invalid we use this digest,
 * passing this check does not mean that the cursor is valid but it at least
 * catches common user errors.
 */
function getOrderByDigest<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(info: MutablePgSelectQueryInfo<TResource>, orders = info.orders) {
  const {
    placeholderSymbols,
    deferredSymbols,
    alias,
    resource,
    fixedPlaceholderValues,
  } = info;
  if (orders.length === 0) {
    return "natural";
  }
  // The security of this hash is unimportant; the main aim is to protect the
  // user from themself. If they bypass this, that's their problem (it will
  // not introduce a security issue).
  const hash = createHash("sha256");
  hash.update(
    JSON.stringify(
      orders.map((o) => {
        const { fragment: frag } = getFragmentAndCodecFromOrder(
          alias,
          o,
          resource.codec,
        );
        const placeholderValues = new Map<symbol, SQL>(fixedPlaceholderValues);
        for (let i = 0; i < placeholderSymbols.length; i++) {
          const symbol = placeholderSymbols[i];
          placeholderValues.set(symbol, sql.identifier(`PLACEHOLDER_${i}`));
        }
        for (let i = 0; i < deferredSymbols.length; i++) {
          const symbol = deferredSymbols[i];
          placeholderValues.set(symbol, sql.identifier(`DEFERRED_${i}`));
        }
        return sql.compile(frag, { placeholderValues }).text;
      }),
    ),
  );
  const digest = hash.digest("hex").slice(0, 10);
  return digest;
}

function needsNoPageRows(info: ResolvedPgSelectQueryInfo<any>): boolean {
  const page = info.pageRequirements;
  return (
    page !== null &&
    info.last == null &&
    (info.first === 0 ||
      (!page.start && !page.end && (!page.next || info.first == null)))
  );
}

// Keep the ordinary cursor/offset/ordering logic for the page itself. Only
// its first and last visible rows (and the possible lookahead) are needed by
// a connection whose lists were omitted.
function visibleBoundaryCount(
  info: ResolvedPgSelectQueryInfo<any>,
): number | null {
  const requirements = info.pageRequirements;
  if (requirements === null || info.last != null) return null;
  return Math.min(
    info.first ?? Infinity,
    Number(requirements.start) + Number(requirements.end),
  );
}

function buildQueryParts<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(
  info: ResolvedPgSelectQueryInfo<TResource>,
  {
    identifier,
    pageSize,
    pageOffset,
  }: { identifier?: SQL; pageSize?: number; pageOffset?: number } = {},
) {
  const { alias, resource, selects: baseSelects, _symbolSubstitutes } = info;

  function buildFrom() {
    return {
      sql: sql`\nfrom ${info.from} as ${alias}${
        resource.codec.attributes ? sql.blank : sql`(v)`
      }`,
    };
  }

  function buildGroupBy() {
    const groups = info.groups;
    return {
      sql:
        groups.length > 0
          ? sql`\ngroup by ${sql.join(
              groups.map((o) => o.fragment),
              ", ",
            )}`
          : sql.blank,
    };
  }

  // NOTE: according to the EdgesToReturn algorithm in the GraphQL Cursor
  // Connections Specification first is applied first, then last is applied.
  // For us this means that if first is present we set the limit to this and
  // then we do the last artificially later.
  // https://relay.dev/graphql/connections.htm#EdgesToReturn()

  let pageRequirements = info.last == null ? info.pageRequirements : null;
  let limit = pageSize;
  let offset = pageOffset;
  if (pageRequirements !== null && !pageRequirements.end) {
    const { start, next } = pageRequirements;
    if (!start || !next || info.first == null || info.first === 0) {
      // Only the first row or only the lookahead is needed.
      limit = 1;
      offset = start ? 0 : (info.first ?? 0);
      pageRequirements = null;
    }
  }
  const parameterize =
    pageSize !== undefined ||
    (limit !== undefined && info.pageRequirements?.staticBounds !== true);
  const [limitAndOffset] = calculateLimitAndOffsetSQL(
    info,
    limit,
    offset,
    parameterize,
  );

  const { sql: from } = buildFrom();
  const { sql: groupBy } = buildGroupBy();
  const { sql: orderBy } = buildOrderBy(info, info.shouldReverseOrder);
  const selects =
    identifier === undefined ? baseSelects : [...baseSelects, identifier];

  return {
    comment: sql.comment(
      `From ${info.sourceStepDescription}`,
      process.env.DATAPLAN_PG_DEBUG === "1",
    ),
    selects,
    from,
    joins: info.joins,
    whereConditions: info.conditions,
    groupBy,
    havingConditions: info.havingConditions,
    orderBy,
    limitAndOffset,
    legacyCursorWindow: info.legacyCursorWindow,
    reverse: info.shouldReverseOrder,
    pageRequirements,
    first: info.first,
    _symbolSubstitutes,
  };
}

function buildQueryFromParts(
  parts: ReturnType<typeof buildQueryParts>,
  asArray = false,
) {
  const {
    comment,
    selects,
    from,
    joins,
    whereConditions,
    groupBy,
    havingConditions,
    orderBy,
    limitAndOffset,
  } = parts;
  const select = buildSelect(selects, asArray);
  const aliases = buildAliases(parts._symbolSubstitutes);
  const join = buildJoin(joins);
  const where = buildWhereOrHaving(sql`where`, whereConditions);
  const having = buildWhereOrHaving(sql`having`, havingConditions);

  const window = parts.legacyCursorWindow;
  let baseQuery: SQL;
  if (window === null) {
    baseQuery = sql`${comment}${aliases}${select}${from}${join}${where}${groupBy}${having}${orderBy}${limitAndOffset}`;
  } else {
    const alias = sql.identifier(Symbol("numbered"));
    const field = (i: number) => sql`${alias}.${sql.identifier(String(i))}`;
    const numbered = buildSelect([
      ...selects,
      window.position,
      ...window.conditions,
    ]);
    const visible = buildSelect(
      selects.map((_, i) => field(i)),
      asArray,
    );
    const filter = buildWhereOrHaving(
      sql`where`,
      window.conditions.map((_, i) => field(selects.length + 1 + i)),
    );
    baseQuery = sql`${comment}${aliases}${visible}
      from (${numbered}${from}${join}${where}${groupBy}${having}) as ${alias}${filter}
      order by ${field(selects.length)} ${parts.reverse ? sql`desc` : sql`asc`}${limitAndOffset}`;
  }
  const { pageRequirements, first } = parts;
  if (pageRequirements === null) return baseQuery;
  const { start, end, next } = pageRequirements;
  const lookahead = next && first != null && first > 0;
  // lead only needs the following row, including when the page is short.
  // Project the original tuple back out so cursor column indexes stay valid.
  const positions: SQL[] = [];
  if (start) {
    positions.push(sql`pos = 1`);
  }
  if (end) {
    positions.push(
      first == null
        ? sql`at_end`
        : sql`(pos = ${sql.literal(first)} or (at_end and pos < ${sql.literal(first)}))`,
    );
  }
  if (lookahead) {
    positions.push(sql`pos = ${sql.literal(first + 1)}`);
  }
  return sql`select (bounds.row_data).* from (
      select page as row_data, row_number() over () as pos,
        not lead(true, 1, false) over () as at_end
      from (${baseQuery}) as page
    ) as bounds where ${sql.join(positions, " or ")} order by pos`;
}

function buildOrderBy<
  TResource extends PgResource<any, any, any, any, any, any, any>,
>(info: ResolvedPgSelectQueryInfo<TResource>, reverse: boolean) {
  const {
    orders,
    alias,
    resource: { codec },
  } = info;
  return {
    sql: calculateOrderBySQL({
      reverse,
      orders,
      alias,
      codec,
    }),
  };
}

export interface PgSelectQueryBuilder<
  TResource extends PgResource<any, any, any, any, any, any, any> = PgResource<
    any,
    any,
    any,
    any,
    any
  >,
> extends PgQueryBuilder {
  mode: PgSelectMode;
  /** Instruct to add another order */
  orderBy(
    spec: PgSQLCallbackOrDirect<
      PgOrderSpec<GetPgResourceAttributes<TResource>>,
      RuntimeEmbeddable
    >,
  ): void;
  /** An omitted scope declares the complete result order unique. Pass "resource"
   * for a guarantee inferred from the base relation's constraints. */
  setOrderIsUnique(scope?: "resource"): void;
  /**
   * True if we've been told the order is unique. At plan-time this being false is somewhat irrelevant, since any `.apply(...)` callbacks might make it unique later.
   *
   * @experimental
   */
  getOrderIsUnique(): boolean;
  /** Returns the SQL alias representing the table related to this relation */
  singleRelation<
    TRelationName extends keyof GetPgResourceRelations<TResource> & string,
  >(
    relationIdentifier: TRelationName,
  ): SQL;
  where(
    condition: PgWhereConditionSpec<
      keyof GetPgResourceAttributes<TResource> & string
    >,
  ): void;
  whereBuilder(): PgCondition<this>;
  groupBy(group: PgSQLCallbackOrDirect<PgGroupSpec, RuntimeEmbeddable>): void;
  having(
    condition: PgHavingConditionSpec<
      keyof GetPgResourceAttributes<TResource> & string
    >,
  ): void;
  havingBuilder(): PgCondition<this>;
  // IMPORTANT: if you add `JOIN` here, **only** allow `LEFT JOIN`, otherwise
  // if we're inlined things may go wrong.
  join(spec: PgSQLCallbackOrDirect<PgSelectPlanJoin, RuntimeEmbeddable>): void;
  selectAndReturnIndex(fragment: RuntimeSQLThunk): number;
}

function buildWhereOrHaving(
  whereOrHaving: SQL,
  baseConditions: ReadonlyArray<SQL>,
) {
  const allConditions = baseConditions;
  const sqlConditions = sql.join(
    allConditions.map((c) => sql.parens(sql.indent(c))),
    " and ",
  );
  return allConditions.length === 0
    ? sql.blank
    : allConditions.length === 1
      ? sql`\n${whereOrHaving} ${sqlConditions}`
      : sql`\n${whereOrHaving}\n${sql.indent(sqlConditions)}`;
}

function buildJoin(inJoins: readonly PgSelectPlanJoin[]) {
  const joins: SQL[] = inJoins.map((j) => {
    const conditions: SQL =
      j.type === "cross"
        ? sql.blank
        : j.conditions.length === 0
          ? sql.true
          : j.conditions.length === 1
            ? j.conditions[0]
            : sql.join(
                j.conditions.map((c) => sql.parens(sql.indent(c))),
                " and ",
              );
    const joinCondition =
      j.type !== "cross"
        ? sql`\non ${sql.parens(
            sql.indentIf(j.conditions.length > 1, conditions),
          )}`
        : sql.blank;
    const join: SQL =
      j.type === "inner"
        ? sql`inner join`
        : j.type === "left"
          ? sql`left outer join`
          : j.type === "right"
            ? sql`right outer join`
            : j.type === "full"
              ? sql`full outer join`
              : j.type === "cross"
                ? sql`cross join`
                : (sql.blank as never);

    return sql`${join}${j.lateral ? sql` lateral` : sql.blank} ${j.from} as ${
      j.alias
    }${j.attributeNames ?? sql.blank}${joinCondition}`;
  });

  return joins.length ? sql`\n${sql.join(joins, "\n")}` : sql.blank;
}

function buildSelect(selects: readonly SQL[], asArray = false) {
  if (asArray) {
    if (selects.length < 1) {
      // Cannot accumulate empty arrays
      return sql`select array[null]::text[]`;
    } else {
      return sql`select array[\n${sql.indent(
        sql.join(selects, ",\n"),
      )}\n]::text[]`;
    }
  }
  const fragmentsWithAliases = selects.map(
    (frag, idx) => sql`${frag} as ${sql.identifier(String(idx))}`,
  );

  const selection =
    fragmentsWithAliases.length > 0
      ? sql`\n${sql.indent(sql.join(fragmentsWithAliases, ",\n"))}`
      : sql` /* NOTHING?! */`;

  return sql`select${selection}`;
}

function buildAliases(_symbolSubstitutes: ReadonlyMap<symbol, symbol>) {
  const sqlAliases: SQL[] = [];
  for (const [a, b] of _symbolSubstitutes.entries()) {
    sqlAliases.push(sql.symbolAlias(a, b));
  }
  return sql.join(sqlAliases, "");
}

/** SQL inlining has already fetched the child lists in the parent query. */
class PgInlineCollectionStep extends MaterializableCollectionStep<
  unknown[],
  PgCollectionData,
  PgCollectionMeta
> {
  override isSyncAndSafe = true;

  constructor(result: Step) {
    super();
    this.addDependency(result);
  }

  execute({
    indexMap,
    count,
    values: [values],
  }: ExecutionDetails<[PgSelectStepResult]>) {
    const { m, cursorDetails, groupDetails } = values.at(0);
    return new SinglePageCollection<
      PgSelectStepResult,
      unknown[],
      PgCollectionData,
      PgCollectionMeta
    >(
      count,
      { m, cursorDetails, groupDetails },
      values.isBatch ? values.entries : indexMap(() => values.unaryValue()),
      pgPageProjections,
    );
  }
}

const pgPageProjections = { items: materializedItems, data: pgDataValue };

function materializedItems(entry: PgSelectStepResult) {
  return entry?.items ?? entry;
}

function createSelectResult(
  allVals: ExecutionResultValue<null | readonly any[]>,
  {
    first,
    last,
    fetchOneExtra,
    visibleBoundaryCount,
    shouldReverseOrder,
    meta,
    cursorDetails,
    groupDetails,
    offset,
  }: {
    first: Maybe<number> | null;
    last: Maybe<number> | null;
    offset: Maybe<number> | null;
    fetchOneExtra: boolean;
    visibleBoundaryCount: number | null;
    shouldReverseOrder: boolean;
    meta: Record<string, any>;
    cursorDetails: PgCursorDetails | undefined;
    groupDetails: PgGroupDetails | undefined;
  },
) {
  if (allVals == null || !Array.isArray(allVals)) {
    return allVals as never;
  }
  const limit = visibleBoundaryCount ?? first ?? last;
  const firstAndLast = first != null && last != null && last < first;
  const hasMore = fetchOneExtra && limit != null && allVals.length > limit;
  const trimFromStart = !shouldReverseOrder && last != null && first == null;
  const limitedRows = hasMore
    ? trimFromStart
      ? allVals.slice(Math.max(0, allVals.length - limit!))
      : allVals.slice(0, limit!)
    : allVals;
  const slicedRows =
    firstAndLast && limitedRows.length > last
      ? limitedRows.slice(-last)
      : limitedRows;
  const orderedRows = shouldReverseOrder
    ? reverseArray(slicedRows)
    : slicedRows;
  const hasNextPage = hasNextPageCb(first, last, hasMore);
  const hasPreviousPage = hasPreviousPageCb(first, last, offset, hasMore);
  return {
    hasNextPage,
    hasPreviousPage,
    items: orderedRows,
    cursorDetails,
    groupDetails,
    m: meta,
  };
}

function pgInlineViaJoinTransform([details, item]: readonly [
  PgSelectInlineViaJoinDetails,
  any[] | null,
]) {
  const { meta, selectIndexes, cursorDetails, groupDetails } = details;
  const items: unknown[][] = [];
  if (item != null) {
    const newItem = [];
    for (let i = 0, l = selectIndexes.length; i < l; i++) {
      newItem[i] = item[selectIndexes[i]];
    }
    items.push(newItem);
  }
  return {
    hasPreviousPage: false,
    hasNextPage: false,
    // We return a list here because our children are going to use a
    // `first` plan on us.
    // NOTE: we don't need to reverse the list for relay pagination
    // because it only contains one entry.
    items,
    cursorDetails,
    groupDetails,
    m: meta,
  };
}

function pgInlineViaSubqueryTransform([details, item]: readonly [
  PgSelectInlineViaSubqueryDetails,
  Maybe<readonly string[]>,
]) {
  if (item == null || details.selectIndex === null) {
    return createSelectResult([], details);
  }
  const result = item[details.selectIndex];
  const allVals = details.isSimpleUnique
    ? result == null
      ? []
      : [parseArray(result)]
    : parseArray(result);
  return createSelectResult(allVals, details);
}

function hasNextPageCb(
  first: Maybe<number>,
  last: Maybe<number>,
  hasMore: boolean,
) {
  return first != null && last == null && first !== 0 ? hasMore : false;
}

function hasPreviousPageCb(
  first: Maybe<number>,
  last: Maybe<number>,
  offset: Maybe<number>,
  hasMore: boolean,
) {
  if (first === 0 || last === 0) {
    return false;
  }
  if (last != null && first == null) {
    return hasMore;
  } else if (offset != null && offset !== 0) {
    return true;
  } else {
    return false;
  }
}

const validateOrderSpec: (orderSpec: PgOrderSpec) => PgOrderSpec = isDev
  ? (orderSpec) => {
      if (orderSpec.attribute != null) {
        if (orderSpec.fragment != null) {
          throw new Error(
            `When specifying 'attribute' to orderBy, 'fragment' must not be specified`,
          );
        }
        if (orderSpec.codec != null) {
          throw new Error(
            `When specifying 'attribute' to orderBy, 'codec' must not be specified`,
          );
        }
      } else {
        if (orderSpec.fragment == null) {
          throw new Error(
            `Either 'attribute' or 'fragment' must be specified for orderBy.`,
          );
        }
        if (orderSpec.codec == null) {
          throw new Error(
            `When ordering by a 'fragment' you must also specify the 'codec' that best represents the result of the ordering. This is necessary so we can correctly parse and stringify cursors.`,
          );
        }
      }
      return orderSpec;
    }
  : (orderSpec) => orderSpec;
