import type { ExecutionResult, GraphQLError } from "graphql";

export interface PendingResult {
  readonly id: string;
  readonly path: readonly (string | number)[];
  readonly label?: string;
}

export interface CompletedResult {
  readonly id: string;
  readonly errors?: readonly GraphQLError[];
}

export type IncrementalResult = {
  readonly id: string;
  readonly subPath?: readonly (string | number)[];
  readonly errors?: readonly GraphQLError[];
  readonly extensions?: Record<string, unknown>;
} & (
  | { readonly items: readonly unknown[]; readonly data?: never }
  | { readonly data: unknown; readonly items?: never }
);

export interface InitialIncrementalExecutionResult {
  readonly data: ExecutionResult["data"];
  readonly errors?: readonly GraphQLError[];
  readonly pending: readonly PendingResult[];
  readonly hasNext: true;
  readonly extensions?: ExecutionResult["extensions"];
}

export interface SubsequentIncrementalExecutionResult {
  readonly pending?: readonly PendingResult[];
  readonly incremental?: readonly IncrementalResult[];
  readonly completed?: readonly CompletedResult[];
  readonly hasNext: boolean;
  readonly extensions?: ExecutionResult["extensions"];
  readonly data?: never;
  readonly errors?: never;
}

export type AsyncExecutionResult =
  | ExecutionResult
  | InitialIncrementalExecutionResult
  | SubsequentIncrementalExecutionResult;
