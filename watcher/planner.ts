// Coalesces chain events into `ingest_hint` rings: never drop an event's
// ring, never spend one ingress message per log line. The canister's own
// 60-second gap is the real economic ceiling (crown-core/docs/core-spec.md
// §5) — this planner only keeps a burst of K events from costing K calls.
//
// Contract: every event is followed by a ring at most COALESCE_MS later.
// A leading ring fires immediately when the previous one is old enough; a
// burst inside the window schedules exactly one trailing ring at its edge.

export const COALESCE_MS = 5_000;

export type RingPlan =
  | { action: "ring" }
  | { action: "wait"; delayMs: number }
  | { action: "none" };

export class RingPlanner {
  private lastRingAt = Number.NEGATIVE_INFINITY;
  private trailingArmed = false;

  /** A chain event arrived at `nowMs`. */
  event(nowMs: number): RingPlan {
    if (nowMs - this.lastRingAt >= COALESCE_MS) {
      this.lastRingAt = nowMs;
      return { action: "ring" };
    }
    if (this.trailingArmed) {
      return { action: "none" };
    }
    this.trailingArmed = true;
    return { action: "wait", delayMs: this.lastRingAt + COALESCE_MS - nowMs };
  }

  /** The armed trailing timer fired at `nowMs`. */
  trailing(nowMs: number): RingPlan {
    this.trailingArmed = false;
    this.lastRingAt = nowMs;
    return { action: "ring" };
  }
}
