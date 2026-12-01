/* eslint-disable graphile-export/exhaustive-deps, graphile-export/export-methods, graphile-export/export-plans, graphile-export/export-instances, graphile-export/export-subclasses, graphile-export/no-nested */
import { composeIncremental, IncrementalResult } from "@localrepo/test-helpers";
import { expect } from "chai";
import type { ExecutionResult } from "graphql";
import { isAsyncIterable } from "iterall";

import type { AsyncExecutionResult, PromiseOrDirect } from "../dist/index.js";
import { grafast } from "../dist/index.js";

export async function streamToArray(r: Awaited<ReturnType<typeof grafast>>) {
  if (isAsyncIterable(r)) {
    const payloads: AsyncExecutionResult[] = [];
    for await (const payload of r) {
      payloads.push(payload);
    }
    if (
      payloads[0].hasNext === true &&
      payloads[payloads.length - 1].hasNext !== false
    ) {
      console.dir(payloads);
      throw new Error(
        `Invalid stream! Last payload didn't have hasNext: false!`,
      );
    }
    return payloads;
  } else {
    return r;
  }
}

export function resolveStreamDefer(
  payloads: AsyncExecutionResult[],
): ExecutionResult {
  return {
    ...composeIncremental(payloads),
    extensions: payloads[0].extensions,
  };
}

function sigObj(obj: unknown) {
  if (obj == null) return String(obj);
  const keys = Object.keys(obj);
  const MAX = 15;
  if (keys.length > MAX) {
    return `{${keys.slice(0, MAX).join(",")},...}`;
  } else {
    return `{${keys.join(",")}}`;
  }
}

function sigPath(path: ReadonlyArray<string | number>): string {
  return path.map((n) => (typeof n === "number" ? "*" : n)).join(".");
}

/**
 * Generate an "incremental signature" that indicates what happened without
 * producing an overwhelmingly large amount of data
 */
export function incsig(p: readonly AsyncExecutionResult[]) {
  const result = {
    initialData: sigObj(p[0].data),
    patches: Object.create(null) as Record<
      string,
      Record<string, { indicies: string[] }>
    >,
  };
  const composed = new IncrementalResult();
  const onPatch = (path: readonly (string | number)[], value: unknown) => {
    const pathSig = sigPath(path);
    const group = (result.patches[pathSig] ??= Object.create(null));
    const patch = (group[sigObj(value)] ??= { indicies: [] });
    patch.indicies.push(path.filter((n) => typeof n === "number").join("/"));
  };
  for (const payload of p) composed.apply(payload, onPatch);
  composed.assertComplete();
  for (const k in result.patches) {
    result.patches[k] = canonicalSort(result.patches[k]);
  }
  result.patches = canonicalSort(result.patches);
  return result;
}

function canonicalSort(obj: Record<string, any>) {
  return Object.fromEntries(
    Object.entries(obj).sort((a, z) =>
      a[0].localeCompare(
        z[0],
        // Language independent sorting (Unicode binary?)
        // BCP 47 primary language tag "und"
        "und",
      ),
    ),
  );
}

export function assertIterable<T, TReturn, TNext>(
  stream: AsyncIterable<T, TReturn, TNext> | unknown,
): asserts stream is AsyncIterable<T, TReturn, TNext> {
  expect(stream).to.have.property(Symbol.asyncIterator).that.is.a("function");
}

export function assertNotIterable<T>(
  stream: AsyncIterable<any> | AsyncGenerator<any> | T,
): asserts stream is T {
  expect(stream).not.to.have.property(Symbol.asyncIterator);
}

export async function endResult(
  r: PromiseOrDirect<Awaited<ReturnType<typeof grafast>>>,
): Promise<ExecutionResult> {
  const result = await r;
  const payloadOrPayloads = await streamToArray(result);
  if (Array.isArray(payloadOrPayloads)) {
    return resolveStreamDefer(payloadOrPayloads);
  } else {
    return payloadOrPayloads;
  }
}
