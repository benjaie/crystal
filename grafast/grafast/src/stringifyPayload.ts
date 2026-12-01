import type { JSONObject } from "./interfaces.ts";

export function stringifyPayload(
  payload: JSONObject,
  outputDataAsString: boolean | undefined,
): string {
  if (!outputDataAsString || typeof payload.data !== "string") {
    return JSON.stringify(payload);
  }
  // Initial output can already be serialized. Pending notices, extensions
  // and subsequent incremental entries use their ordinary wire shapes.
  const { data, ...rest } = payload;
  const tail = JSON.stringify(rest);
  return tail === "{}"
    ? `{"data":${data}}`
    : `{"data":${data},${tail.slice(1)}`;
}
