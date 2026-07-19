import assert from "node:assert/strict";
import { test } from "node:test";

import { COALESCE_MS, RingPlanner } from "./planner";

test("a lone event rings immediately", () => {
  const planner = new RingPlanner();
  assert.deepEqual(planner.event(1_000), { action: "ring" });
});

test("spaced events ring every time", () => {
  const planner = new RingPlanner();
  assert.deepEqual(planner.event(0), { action: "ring" });
  assert.deepEqual(planner.event(COALESCE_MS), { action: "ring" });
  assert.deepEqual(planner.event(3 * COALESCE_MS), { action: "ring" });
});

test("a burst costs one leading ring and one trailing ring", () => {
  const planner = new RingPlanner();
  assert.deepEqual(planner.event(0), { action: "ring" });
  // Three more events inside the window: the first arms the trailing edge,
  // the rest ride along.
  assert.deepEqual(planner.event(100), {
    action: "wait",
    delayMs: COALESCE_MS - 100,
  });
  assert.deepEqual(planner.event(200), { action: "none" });
  assert.deepEqual(planner.event(4_900), { action: "none" });
  // The trailing timer fires: exactly one ring for the whole burst.
  assert.deepEqual(planner.trailing(COALESCE_MS), { action: "ring" });
});

test("an event never goes unrung", () => {
  // The property behind the design: after any event there is a ring within
  // COALESCE_MS — otherwise a donation would wait for the watchdog.
  const planner = new RingPlanner();
  let pendingSince: number | null = null;
  let lastRing = Number.NEGATIVE_INFINITY;
  let trailingAt: number | null = null;
  for (let now = 0; now < 40_000; now += 777) {
    if (trailingAt !== null && trailingAt <= now) {
      assert.deepEqual(planner.trailing(trailingAt), { action: "ring" });
      lastRing = trailingAt;
      trailingAt = null;
      if (pendingSince !== null && lastRing >= pendingSince) {
        pendingSince = null;
      }
    }
    const plan = planner.event(now);
    if (plan.action === "ring") {
      lastRing = now;
      pendingSince = null;
    } else {
      pendingSince ??= now;
      if (plan.action === "wait") {
        trailingAt = now + plan.delayMs;
      }
    }
    if (pendingSince !== null) {
      assert.ok(
        trailingAt !== null && trailingAt - pendingSince <= COALESCE_MS,
        `event at ${pendingSince} has no ring scheduled within the window`,
      );
    }
  }
});
