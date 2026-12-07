import { $$deepDepSkip } from "../constants.ts";
import { flagError } from "../error.ts";
import type {
  ExecutionDetails,
  GrafastResultsList,
  UnbatchedExecutionExtra,
} from "../interfaces.ts";
import { Step } from "../step.ts";
import type { StepRepresentingList } from "./connection.ts";
import { itemsOrStep } from "./connection.ts";
import { ListStep } from "./list.ts";

function unbatchedExecute(_extra: UnbatchedExecutionExtra, list: any[]) {
  return list?.[0];
}
function optimalExecute<TData>({
  indexMap,
  values: [values0],
}: ExecutionDetails<[ReadonlyArray<TData>]>): GrafastResultsList<TData> {
  return indexMap((i) => values0.at(i)?.[0]);
}

export class FirstStep<TData> extends Step<TData> {
  static $$export = {
    moduleName: "grafast",
    exportName: "FirstStep",
  };
  allowMultipleOptimizations = true;
  unbatchedExecute?: typeof unbatchedExecute;

  private readonly isArray: boolean;

  constructor(parentPlan: StepRepresentingList<TData>, isArray = true) {
    super();
    this.isArray = isArray;
    this.addStrongDependency(itemsOrStep(parentPlan));
    if (isArray) {
      this.unbatchedExecute = unbatchedExecute;
      this.execute = optimalExecute<TData>;
      this.isSyncAndSafe = true;
    } else {
      this.isSyncAndSafe = false;
    }
  }

  [$$deepDepSkip](): Step {
    return this.getDepOptions(0).step;
  }

  execute({
    indexMap,
    values: [values0],
  }: ExecutionDetails<[ReadonlyArray<TData>]>): GrafastResultsList<TData> {
    return indexMap((i) => {
      const val = values0.at(i);
      if (val == null) return val;
      if (Array.isArray(val)) return val[0];
      return flagError(new Error("Expected an array for list items."));
    });
  }

  finalize() {
    if (!this.isArray) this.dependencies[0]._stepOptions.walkIterable = true;
    super.finalize();
  }

  deduplicate(peers: FirstStep<TData>[]): FirstStep<TData>[] {
    return peers;
  }

  optimize() {
    const parent = this.getDep(0);
    // The first of a list plan is just the first dependency of the list plan.
    if (parent instanceof ListStep) {
      return parent.first();
    }
    return this;
  }
}

/**
 * A plan that resolves to the first entry in the list returned by the given
 * plan.
 *
 * @param plan - the list plan
 * @param array - set this true if the plan represents an array (or
 * null/undefined). False enables the legacy async iterable fallback.
 */
export function first<TData>(
  plan: StepRepresentingList<TData>,
  array = true,
): FirstStep<TData> {
  return plan.operationPlan.cacheStep(
    plan,
    "GrafastInternal:first()",
    array,
    () => new FirstStep(plan, array),
  );
}
