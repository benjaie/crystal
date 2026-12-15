import type { Bucket } from "../bucket.ts";
import type { LayerPlanReasonListItemStream } from "../engine/LayerPlan.ts";
import { $$listContinuation, ArrayDelivery } from "../engine/ListDelivery.ts";
import type { ExecutionDetails } from "../interfaces.ts";
import { Step } from "../step.ts";

/**
 * A single list-item layer consumes this prefix. Each selection still has its
 * own output plan, response path and stream label.
 * @internal
 */
export class __ListDeliveryStep extends Step {
  static $$export = { moduleName: "grafast", exportName: "__ListDeliveryStep" };
  isSyncAndSafe = false;
  readonly demands: (LayerPlanReasonListItemStream | null)[] = [];

  private readonly streamed: boolean;

  constructor(list: Step, streamed: boolean) {
    super();
    this.streamed = streamed;
    this.addStrongDependency(list);
  }

  finalize() {
    this.dependencies[0]._stepOptions.walkIterable = true;
    super.finalize();
  }

  deduplicate(peers: this[]) {
    return peers.filter(
      (peer) =>
        peer.streamed === this.streamed && peer.layerPlan === this.layerPlan,
    );
  }

  deduplicatedWith(replacement: this) {
    replacement.demands.push(...this.demands);
  }

  initialCount(bucket: Bucket) {
    let count = 0;
    for (const stream of this.demands) {
      if (stream === null) return Infinity;
      if (
        stream.ifStepId != null &&
        bucket.store.get(stream.ifStepId)?.unaryValue() === false
      )
        return Infinity;
      if (stream.initialCountStepId != null) {
        const ev = bucket.store.get(stream.initialCountStepId);
        if (ev === undefined) return Infinity;
        count = Math.max(count, ev.unaryValue() ?? 0);
      }
    }
    return count;
  }

  optimize(): Step {
    return this.demands.includes(null) ? this.getDep(0) : this;
  }

  execute(details: ExecutionDetails) {
    const limit = this.initialCount(details.extra._bucket);
    let delivery: ArrayDelivery | undefined;
    return details.indexMap((i) => {
      const value = details.values[0].at(i);
      if (
        !Array.isArray(value) ||
        $$listContinuation in value ||
        value.length <= limit
      )
        return value;
      delivery ??= new ArrayDelivery(limit);
      return delivery.prefix(value, i);
    });
  }
}
