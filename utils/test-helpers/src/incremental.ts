/** Compose a response in delivery order. Legacy path-based fixture sequences
 * and ID-based incremental responses have the same composed result. */
export class IncrementalResult {
  data: any;
  readonly errors: any[] = [];
  private readonly pending = new Map<string, readonly (string | number)[]>();
  private readonly seen = new Set<string>();
  private initial = true;
  private finished = false;
  private incremental = false;

  apply(
    payload: {
      data?: any;
      errors?: readonly any[];
      path?: readonly (string | number)[];
      hasNext?: boolean;
      pending?: readonly {
        id: string;
        path: readonly (string | number)[];
        label?: string;
      }[];
      incremental?: readonly {
        id: string;
        subPath?: readonly (string | number)[];
        data?: any;
        items?: readonly any[];
        errors?: readonly any[];
      }[];
      completed?: readonly { id: string; errors?: readonly any[] }[];
    },
    onPatch?: (
      path: readonly (string | number)[],
      data: unknown,
      id: string,
    ) => void,
  ) {
    if (this.finished) throw new Error("Unexpected payload after completion");
    if (this.initial) {
      this.initial = false;
      this.incremental = payload.pending !== undefined;
      this.data = structuredClone(payload.data);
    } else if (payload.path !== undefined) {
      const path = payload.path;
      const key = path.at(-1);
      if (key === undefined) this.merge(this.data, payload.data);
      else {
        const parent = this.at(path.slice(0, -1));
        if (Object.hasOwn(parent, key)) this.merge(parent[key], payload.data);
        else
          Object.defineProperty(parent, key, {
            value: structuredClone(payload.data),
            writable: true,
            configurable: true,
            enumerable: true,
          });
      }
    }
    if (payload.errors !== undefined) this.errors.push(...payload.errors);
    for (const { id, path } of payload.pending ?? []) {
      if (this.seen.has(id)) throw new Error(`Duplicate pending ID ${id}`);
      this.seen.add(id);
      this.pending.set(id, path);
    }
    for (const patch of payload.incremental ?? []) {
      const path = this.pending.get(patch.id);
      if (path === undefined)
        throw new Error(`Unexpected incremental ID ${patch.id}`);
      const fullPath =
        patch.subPath === undefined ? path : [...path, ...patch.subPath];
      const target = this.at(fullPath);
      if (patch.items !== undefined) {
        if (!Array.isArray(target)) throw new Error(`Expected list at ${path}`);
        for (const item of patch.items) {
          onPatch?.([...fullPath, target.length], item, patch.id);
          target.push(structuredClone(item));
        }
      } else {
        onPatch?.(fullPath, patch.data, patch.id);
        for (const key of Object.keys(patch.data)) {
          if (Object.hasOwn(target, key)) {
            throw new Error(
              `Incremental payload replaces field at ${[...fullPath, key].join(".")}`,
            );
          }
        }
        this.merge(target, patch.data);
      }
      if (patch.errors !== undefined) this.errors.push(...patch.errors);
    }
    // A patch in this packet can introduce the path for a nested announcement.
    for (const notice of payload.pending ?? []) this.at(notice.path);
    for (const { id, errors } of payload.completed ?? []) {
      if (!this.pending.delete(id))
        throw new Error(`Unexpected completed ID ${id}`);
      if (errors !== undefined) this.errors.push(...errors);
    }
    if (payload.hasNext === false) {
      this.finished = true;
      this.assertComplete();
    }
  }

  assertComplete() {
    if (this.incremental && !this.finished)
      throw new Error("Incremental delivery ended without hasNext: false");
    if (this.pending.size !== 0)
      throw new Error("Delivery ended with outstanding pending IDs");
  }

  private at(path: readonly (string | number)[]) {
    let value = this.data;
    for (const key of path) {
      if (value == null || !Object.hasOwn(value, key))
        throw new Error(`Missing response path ${path}`);
      value = value[key];
    }
    return value;
  }

  private merge(target: any, data: any) {
    for (const [key, value] of Object.entries(data)) {
      if (
        Object.hasOwn(target, key) &&
        value !== null &&
        typeof value === "object"
      ) {
        this.merge(target[key], value);
      } else {
        Object.defineProperty(target, key, {
          value: structuredClone(value),
          writable: true,
          configurable: true,
          enumerable: true,
        });
      }
    }
  }
}

export function composeIncremental(
  payloads: readonly Parameters<IncrementalResult["apply"]>[0][],
) {
  const result = new IncrementalResult();
  for (const payload of payloads) result.apply(payload);
  result.assertComplete();
  return result.errors.length === 0
    ? { data: result.data }
    : { data: result.data, errors: result.errors };
}

/** Ordinary operation snapshots contain bare data. Subscription event arrays
 * are separate responses and must remain separate fixtures. */
export function isIncrementalSnapshot(snapshot: unknown): boolean {
  return (
    Array.isArray(snapshot) &&
    snapshot.some(
      (payload) =>
        payload != null &&
        typeof payload === "object" &&
        ("pending" in payload ||
          "incremental" in payload ||
          "completed" in payload ||
          "path" in payload),
    )
  );
}
