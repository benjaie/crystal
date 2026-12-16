import type {
  DirectiveNode,
  FieldNode,
  SelectionNode,
  SelectionSetNode,
} from "graphql";
import * as graphql from "graphql";

import type { OperationPlan } from "./engine/OperationPlan.ts";
import { SafeError } from "./error.ts";
import type { __TrackedValueStep } from "./steps/index.ts";
import { arraysMatch } from "./utils.ts";

const {
  GraphQLError,
  GraphQLInterfaceType,
  GraphQLObjectType,
  GraphQLUnionType,
} = graphql;

/**
 * Given a selection, finds the first directive named `directiveName`.
 *
 * @internal
 *
 * PERF: inline.
 */
function getDirective(
  selection: SelectionNode,
  directiveName: string,
): DirectiveNode | undefined {
  return selection.directives?.find((d) => d.name.value === directiveName);
}

/**
 * Given a selection, finds the first directive named `directiveName` and, if
 * found, extracts and returns the value from the argument named
 * `argumentName`, tracking variable access if necessary.
 *
 * @remarks Currently only supports booleans.
 *
 * @internal
 *
 * PERF: inline.
 */
export function evalDirectiveArg<T = unknown>(
  selection: SelectionNode,
  directiveName: string,
  argumentName: string,
  variableValuesStep: __TrackedValueStep,
  defaultValue: T,
): T | undefined {
  const directive = getDirective(selection, directiveName);
  if (!directive) return undefined;
  return evalDirectiveArgDirect(
    directive,
    argumentName,
    variableValuesStep,
    defaultValue,
  );
}

export function evalDirectiveArgDirect<T = unknown>(
  directive: DirectiveNode,
  argumentName: string,
  variableValuesStep: __TrackedValueStep,
  defaultValue: T,
): T | undefined {
  if (!directive.arguments) return defaultValue;
  const argument = directive.arguments.find(
    (a) => a.name.value === argumentName,
  );
  if (argument !== undefined) {
    const value = argument.value;
    switch (value.kind) {
      case "Variable": {
        return variableValuesStep.get(value.name.value).eval();
      }
      case "BooleanValue": {
        return value.value as any;
      }
      case "IntValue": {
        return parseInt(value.value, 10) as any;
      }
      case "FloatValue": {
        return parseFloat(value.value) as any;
      }
      case "StringValue": {
        return value.value as any;
      }
      case "NullValue": {
        return null as any;
      }
      default: {
        throw new SafeError(
          `Unsupported @${directive.name}(${argumentName}:) argument; expected Variable, Boolean or null; but received '${value.kind}'`,
        );
      }
    }
  } else {
    return defaultValue;
  }
}

/** Execution can be invoked on a document that has skipped validation. */
export function checkIncrementalArgument(
  plan: OperationPlan,
  directive: DirectiveNode,
  name: "if" | "initialCount",
) {
  const value = directive.arguments?.find(
    (arg) => arg.name.value === name,
  )?.value;
  if (value === undefined) return;
  const boolean = name === "if";
  const type = boolean ? "Boolean" : "Int";
  if (value.kind === graphql.Kind.VARIABLE) {
    const variable = value.name.value;
    const declared = plan.operation.variableDefinitions?.find(
      (def) => def.variable.name.value === variable,
    )?.type;
    const nonNull = declared?.kind === graphql.Kind.NON_NULL_TYPE;
    const inner = nonNull ? declared.type : declared;
    if (
      inner?.kind === graphql.Kind.NAMED_TYPE &&
      inner.name.value === type &&
      (nonNull ||
        !plan.withRootLayerPlan(() =>
          plan.trackedVariableValuesStep.get(variable).evalIs(null),
        ))
    )
      return;
  } else if (
    boolean
      ? value.kind === graphql.Kind.BOOLEAN
      : value.kind === graphql.Kind.INT &&
        graphql.GraphQLInt.parseLiteral(value) !== undefined
  ) {
    return;
  }
  throw new SafeError(
    `@${directive.name.value}(${name}:) requires a value of type ${type}`,
  );
}

/**
 * Implements the `DoesFragmentTypeApply` algorithm from the GraphQL
 * specification.
 *
 * @see https://spec.graphql.org/draft/#DoesFragmentTypeApply()
 *
 * @internal
 */
function graphqlDoesFragmentTypeApply(
  objectType: graphql.GraphQLObjectType,
  fragmentType:
    | graphql.GraphQLObjectType
    | graphql.GraphQLInterfaceType
    | graphql.GraphQLUnionType,
): boolean {
  if (fragmentType instanceof GraphQLObjectType) {
    return objectType === fragmentType;
  } else if (fragmentType instanceof GraphQLInterfaceType) {
    const interfaces = objectType.getInterfaces();
    return interfaces.includes(fragmentType);
  } else if (fragmentType instanceof GraphQLUnionType) {
    const types = fragmentType.getTypes();
    return types.includes(objectType);
  } else {
    throw new Error("Invalid call to graphqlDoesFragmentTypeApply");
  }
}

/**
 * @internal
 */
export interface DeferUsage {
  /** Shared fields split this directive across output positions. */
  ragged: boolean;
  readonly parent: DeferUsage | undefined;
  readonly label: string | undefined;
  /** Number of field names in the path to the directive (excludes list indices). */
  readonly depth: number;
}

interface ScopedSelections {
  readonly active: readonly DeferUsage[];
  readonly sources: readonly {
    scopes: readonly DeferUsage[];
    selections: readonly SelectionNode[];
  }[];
}

export type FieldSelections = readonly SelectionNode[] | ScopedSelections;

export interface SelectionSetDigest {
  usages: readonly DeferUsage[];
  depth: number;
  fields: Map<string, FieldNode[]>;
  children: Map<string, ScopedSelections> | undefined;
  deferred: SelectionSetDigest[] | undefined;
  resolverEmulation: boolean;
}

function deferredGroup(
  parent: SelectionSetDigest,
  usages: readonly DeferUsage[],
) {
  const groups = (parent.deferred ??= []);
  const group = newSelectionSetDigest(
    parent.resolverEmulation,
    parent.depth,
    usages,
  );
  groups.push(group);
  return group;
}

function sameUsages(a: readonly DeferUsage[], b: readonly DeferUsage[]) {
  // Usages normally arrive in document order.
  if (a.length !== b.length) return false;
  if (arraysMatch(a, b)) return true;
  if (a.length === 1) return false;
  const members = new Set(b);
  return a.every((usage) => members.has(usage));
}

const processFragment = (
  operationPlan: OperationPlan,
  parentStepId: number,
  objectType: graphql.GraphQLObjectType,
  eager: boolean,
  selectionSetDigest: SelectionSetDigest,
  selection: SelectionNode,
  fragmentSelectionSet: SelectionSetNode,
  visitedFragments: { [fragmentName: string]: true },
) => {
  const trackedVariableValuesStep = operationPlan.trackedVariableValuesStep;
  const defer = selection.directives?.find((d) => d.name.value === "defer");
  if (defer !== undefined) checkIncrementalArgument(operationPlan, defer, "if");
  const deferIf = defer
    ? (evalDirectiveArgDirect<boolean | null>(
        defer,
        "if",
        trackedVariableValuesStep,
        true,
      ) ?? true)
    : undefined;
  const label = defer
    ? (evalDirectiveArgDirect<string | null>(
        defer,
        "label",
        trackedVariableValuesStep,
        null,
      ) ?? undefined)
    : undefined;
  const deferredDigest =
    !eager && deferIf === true
      ? deferredGroup(selectionSetDigest, [
          {
            ragged: false,
            parent: selectionSetDigest.usages[0],
            label,
            depth: selectionSetDigest.depth,
          },
        ])
      : selectionSetDigest;
  graphqlCollectFields(
    operationPlan,
    parentStepId,
    objectType,
    fragmentSelectionSet.selections,
    deferredDigest,
    eager,
    visitedFragments,
  );
};

const NO_DEFER_USAGES: readonly DeferUsage[] = [];

export function newSelectionSetDigest(
  resolverEmulation: boolean,
  depth = 0,
  usages: readonly DeferUsage[] = NO_DEFER_USAGES,
): SelectionSetDigest {
  return {
    usages,
    depth,
    fields: new Map(),
    children: undefined,
    deferred: undefined,
    resolverEmulation,
  };
}

/** Plan a shared field once. Only its own execution moves to the common
 * group, its subfields are collected with their original defer scopes. */
function mergeOverlappingDeferredFields(root: SelectionSetDigest) {
  const occurrences = new Map<string, SelectionSetDigest[]>();
  const parents = new Map<SelectionSetDigest, SelectionSetDigest>();
  function visit(group: SelectionSetDigest) {
    for (const key of group.fields.keys()) {
      const groups = occurrences.get(key);
      if (groups === undefined) occurrences.set(key, [group]);
      else groups.push(group);
    }
    if (group.deferred !== undefined) {
      for (const child of group.deferred) {
        parents.set(child, group);
        visit(child);
      }
    }
  }
  visit(root);
  let groupIds: Map<SelectionSetDigest, number> | undefined;
  let sharedGroups: Map<string, SelectionSetDigest> | undefined;
  for (const [key, groups] of occurrences) {
    if (groups.length === 1) continue;
    for (const group of groups) {
      for (const usage of group.usages) usage.ragged = true;
    }
    const paths = groups.map((group) => {
      const path = [group];
      let parent = parents.get(group);
      while (parent !== undefined) {
        path.push(parent);
        parent = parents.get(parent);
      }
      return path.reverse();
    });
    let commonIndex = 0;
    while (
      paths[0].length > commonIndex + 1 &&
      paths.every((path) => path[commonIndex + 1] === paths[0][commonIndex + 1])
    ) {
      commonIndex++;
    }
    const common = paths[0][commonIndex];
    let owner = common;
    if (!groups.includes(common)) {
      // If a field is selected only by sibling fragments, any of them can
      // deliver it. A descendant of another owner adds no earlier demand.
      const members = new Set(groups);
      const usages: DeferUsage[] = [];
      // visit() records each field's groups in the same traversal order.
      // Use that order to reuse a shared group without scanning its siblings.
      const ids = (groupIds ??= new Map());
      let groupKey = "";
      nextGroup: for (let i = 0; i < groups.length; i++) {
        const path = paths[i];
        for (let j = commonIndex + 1; j < path.length - 1; j++) {
          if (members.has(path[j])) continue nextGroup;
        }
        const group = groups[i];
        let id = ids.get(group);
        if (id === undefined) {
          id = ids.size;
          ids.set(group, id);
        }
        groupKey += "," + id;
        usages.push(...group.usages);
      }
      if (!sameUsages(common.usages, usages)) {
        const shared = sharedGroups?.get(groupKey);
        if (shared === undefined) {
          owner = deferredGroup(common, usages);
          (sharedGroups ??= new Map()).set(groupKey, owner);
        } else {
          owner = shared;
        }
      }
    }
    const merged: FieldNode[] = [];
    const sources: ScopedSelections["sources"][number][] = [];
    for (let i = 0; i < groups.length; i++) {
      const group = groups[i];
      const nodes = group.fields.get(key)!;
      if (group !== owner) group.fields.delete(key);
      merged.push(...nodes);
      if (nodes[0].selectionSet !== undefined) {
        sources.push({
          scopes: paths[i]
            .slice(commonIndex + 1)
            .flatMap((entry) => entry.usages),
          selections: nodes.flatMap((node) => node.selectionSet!.selections),
        });
      }
    }
    owner.fields.set(key, merged);
    if (sources.length > 0) {
      (owner.children ??= new Map()).set(key, {
        active: owner.usages,
        sources,
      });
    }
  }
  // A fragment containing only another defer has no fields of its own.
  function prune(group: SelectionSetDigest) {
    if (group.deferred === undefined) return;
    const children: SelectionSetDigest[] = [];
    for (const child of group.deferred) {
      prune(child);
      if (child.fields.size > 0) children.push(child);
      else if (child.deferred !== undefined) children.push(...child.deferred);
    }
    group.deferred = children.length > 0 ? children : undefined;
  }
  prune(root);
}

export function collectSubfields(
  operationPlan: OperationPlan,
  parentStepId: number,
  objectType: graphql.GraphQLObjectType,
  selections: FieldSelections,
  depth: number,
  resolverEmulation: boolean,
  eager: boolean,
) {
  const root = newSelectionSetDigest(
    resolverEmulation,
    depth,
    "sources" in selections ? selections.active : undefined,
  );
  if ("sources" in selections) {
    // Each inherited scope has one parent. Reuse it when several sources
    // share that ancestry without searching all its siblings every time.
    const scopes = new Map<DeferUsage, SelectionSetDigest>();
    for (const source of selections.sources) {
      let group = root;
      for (const scope of source.scopes) {
        const existing = scopes.get(scope);
        if (existing !== undefined) {
          group = existing;
        } else {
          group = deferredGroup(group, [scope]);
          scopes.set(scope, group);
        }
      }
      graphqlCollectFields(
        operationPlan,
        parentStepId,
        objectType,
        source.selections,
        group,
        eager,
      );
    }
  } else {
    graphqlCollectFields(
      operationPlan,
      parentStepId,
      objectType,
      selections,
      root,
      eager,
    );
  }
  if (root.deferred !== undefined) mergeOverlappingDeferredFields(root);
  return root;
}

export function selectionIsSkipped(
  operationPlan: OperationPlan,
  selection: SelectionNode,
) {
  const trackedVariableValuesStep = operationPlan.trackedVariableValuesStep;
  if (selection.directives !== undefined) {
    if (
      evalDirectiveArg<boolean | null>(
        selection,
        "skip",
        "if",
        trackedVariableValuesStep,
        true,
      ) === true
    ) {
      return true;
    }
    if (
      evalDirectiveArg<boolean | null>(
        selection,
        "include",
        "if",
        trackedVariableValuesStep,
        true,
      ) === false
    ) {
      return true;
    }
  }
  return false;
}

/**
 * Implements the `GraphQLCollectFields` algorithm - like `CollectFields` the
 * GraphQL spec, but modified such that access to variables is tracked.
 *
 * @see https://spec.graphql.org/draft/#CollectFields()
 *
 * @internal
 */
export function graphqlCollectFields(
  operationPlan: OperationPlan,
  parentStepId: number,
  objectType: graphql.GraphQLObjectType,
  selections: readonly SelectionNode[],
  selectionSetDigest: SelectionSetDigest,
  eager = false,
  // This is significantly faster than an array or a Set
  visitedFragments: { [fragmentName: string]: true } = Object.create(null),
): SelectionSetDigest {
  // const objectTypeFields = objectType.getFields();
  for (let i = 0, l = selections.length; i < l; i++) {
    const selection = selections[i];
    if (selectionIsSkipped(operationPlan, selection)) {
      continue;
    }

    switch (selection.kind) {
      case "Field": {
        const field = selection;
        if (
          selectionSetDigest.depth === 0 &&
          operationPlan.operation.operation !== "query" &&
          getDirective(field, "stream") !== undefined
        ) {
          throw new SafeError(
            `@stream forbidden on ${operationPlan.operation.operation} root fields`,
          );
        }
        const responseKey = field.alias ? field.alias.value : field.name.value;
        let groupForResponseKey = selectionSetDigest.fields.get(responseKey);
        if (groupForResponseKey === undefined) {
          groupForResponseKey = [field];
          selectionSetDigest.fields.set(responseKey, groupForResponseKey);
        } else {
          groupForResponseKey.push(field);
        }
        break;
      }

      case "FragmentSpread": {
        const fragmentSpreadName = selection.name.value;
        if (visitedFragments[fragmentSpreadName]) {
          continue;
        }
        const fragment = operationPlan.fragments[fragmentSpreadName];

        // This is forbidden by validation
        if (fragment == null) continue;

        const fragmentTypeName = fragment.typeCondition.name.value;
        if (fragmentTypeName === objectType.name) {
          // No further checks needed
        } else {
          const fragmentType = operationPlan.schema.getType(fragmentTypeName);

          // This is forbidden by validation
          if (!fragmentType) continue;

          if (
            fragmentType.constructor === GraphQLObjectType ||
            /* According to validation, this must be the case */
            // !(isInterfaceType(fragmentType) || isUnionType(fragmentType)) ||
            !graphqlDoesFragmentTypeApply(
              objectType,
              fragmentType as
                | graphql.GraphQLUnionType
                | graphql.GraphQLInterfaceType,
            )
          ) {
            continue;
          }
        }

        const fragmentSelectionSet = fragment.selectionSet;

        const newVisitedFragments = Object.assign(
          Object.create(null),
          visitedFragments,
        );
        newVisitedFragments[fragmentSpreadName] = true;

        processFragment(
          operationPlan,
          parentStepId,
          objectType,
          eager,
          selectionSetDigest,
          selection,
          fragmentSelectionSet,
          newVisitedFragments,
        );
        break;
      }

      case "InlineFragment": {
        const fragmentTypeAst = selection.typeCondition;
        if (fragmentTypeAst != null) {
          const fragmentTypeName = fragmentTypeAst.name.value;
          if (fragmentTypeName === objectType.name) {
            // No further checks required
          } else {
            const fragmentType = operationPlan.schema.getType(fragmentTypeName);

            // This is forbidden by validation
            if (fragmentType == null) {
              throw new GraphQLError(
                `We don't have a type named '${fragmentTypeName}'`,
              );
            }

            if (
              fragmentType.constructor === GraphQLObjectType ||
              /* According to validation, this must be the case */
              // !(isInterfaceType(fragmentType) || isUnionType(fragmentType)) ||
              !graphqlDoesFragmentTypeApply(
                objectType,
                fragmentType as
                  | graphql.GraphQLUnionType
                  | graphql.GraphQLInterfaceType,
              )
            ) {
              continue;
            }
          }
        }
        const fragmentSelectionSet = selection.selectionSet;
        processFragment(
          operationPlan,
          parentStepId,
          objectType,
          eager,
          selectionSetDigest,
          selection,
          fragmentSelectionSet,
          visitedFragments,
        );
        break;
      }
    }
  }
  return selectionSetDigest;
}
