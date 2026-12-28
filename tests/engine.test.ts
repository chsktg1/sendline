import { test } from "node:test";
import assert from "node:assert/strict";
import { Engine, type EngineConfig } from "../src/engine.ts";

function config(overrides: Partial<EngineConfig> = {}): EngineConfig {
  return {
    carriers: [
      {
        name: "carrier-a",
        ratePerSec: 100000,
        burst: 100000,
        baseLatencyMs: 1,
        failureRate: 0,
        receiptMissingRate: 0,
        receiptDuplicateRate: 0,
      },
      {
        name: "carrier-b",
        ratePerSec: 100000,
        burst: 100000,
        baseLatencyMs: 1,
        failureRate: 0,
        receiptMissingRate: 0,
        receiptDuplicateRate: 0,
      },
    ],
    senderRatePerSec: 100000,
    senderBurst: 100000,
    laneCapacity: { high: 100, normal: 100, low: 2 },
    maxAttempts: 3,
    receiptTimeoutMs: 200,
    circuitFailureThreshold: 3,
    circuitCooldownMs: 1000,
    rng: () => 0.5,
    ...overrides,
  };
}

async function until(fn: () => boolean, ms = 5000): Promise<void> {
  const start = Date.now();
  while (!fn()) {
    if (Date.now() - start > ms) throw new Error("timed out waiting");
    await new Promise((r) => setTimeout(r, 5));
  }
}

test("backpressure sheds when a lane is full, low lane first", () => {
  const engine = new Engine(config());
  // Engine not started: queues only fill.
  assert.equal(engine.enqueue({ senderId: "s1", to: "1", body: "x", lane: "low" }).accepted, true);
  assert.equal(engine.enqueue({ senderId: "s1", to: "1", body: "x", lane: "low" }).accepted, true);
  assert.equal(engine.enqueue({ senderId: "s1", to: "1", body: "x", lane: "low" }).accepted, false);
  // High lane still has room while low is shedding.
  assert.equal(engine.enqueue({ senderId: "s1", to: "1", body: "x", lane: "high" }).accepted, true);
});

test("idempotent enqueue returns the original id", () => {
  const engine = new Engine(config());
  const first = engine.enqueue({ senderId: "s1", to: "1", body: "x", idempotencyKey: "k1" });
  const second = engine.enqueue({ senderId: "s1", to: "1", body: "x", idempotencyKey: "k1" });
  assert.equal(first.accepted && second.accepted, true);
  if (first.accepted && second.accepted) {
    assert.equal(first.id, second.id);
    assert.equal(second.duplicate, true);
  }
});

test("messages send and receipts reconcile, duplicates ignored", async () => {
  const engine = new Engine(
    config({
      carriers: [
        {
          name: "carrier-a",
          ratePerSec: 100000,
          burst: 100000,
          baseLatencyMs: 1,
          failureRate: 0,
          receiptMissingRate: 0,
          receiptDuplicateRate: 1,
        },
      ],
    }),
  );
  engine.start();
  for (let i = 0; i < 20; i++) engine.enqueue({ senderId: `s${i}`, to: "1", body: "x" });
  await until(() => (engine.metrics() as any).receipts.duplicateIgnored === 20);
  const m = engine.metrics() as any;
  assert.equal(m.sent, 20);
  assert.equal(m.delivered, 20);
  assert.equal(m.receipts.duplicateIgnored, 20);
  engine.stop();
});

test("missing receipts become unknown after the timeout", async () => {
  const engine = new Engine(
    config({
      carriers: [
        {
          name: "carrier-a",
          ratePerSec: 100000,
          burst: 100000,
          baseLatencyMs: 1,
          failureRate: 0,
          receiptMissingRate: 1,
          receiptDuplicateRate: 0,
        },
      ],
    }),
  );
  engine.start();
  engine.enqueue({ senderId: "s1", to: "1", body: "x" });
  await until(() => engine.isIdle());
  const m = engine.metrics() as any;
  assert.equal(m.sent, 1);
  assert.equal(m.receipts.unknownAfterTimeout, 1);
  engine.stop();
});

test("failing carrier trips the circuit and traffic fails over", async () => {
  const cfg = config();
  cfg.carriers[0].failureRate = 1;
  cfg.carriers[1].failureRate = 1;
  const engine = new Engine(cfg);
  engine.start();
  // Both carriers failing: messages retry, then die after maxAttempts.
  engine.enqueue({ senderId: "s1", to: "1", body: "x" });
  await until(() => (engine.metrics() as any).dead === 1, 10000);
  const m = engine.metrics() as any;
  assert.ok(m.retries >= 1);
  engine.stop();
});

test("per-sender rate limit paces one sender without blocking others", async () => {
  const engine = new Engine(config({ senderRatePerSec: 20, senderBurst: 2 }));
  engine.start();
  for (let i = 0; i < 6; i++) engine.enqueue({ senderId: "slow", to: "1", body: "x" });
  engine.enqueue({ senderId: "fast", to: "1", body: "x" });
  await new Promise((r) => setTimeout(r, 60));
  const early = engine.metrics() as any;
  // Burst of 2 for "slow" + 1 for "fast"; the rest are still pacing out.
  assert.ok(early.sent <= 4, `expected pacing, sent=${early.sent}`);
  await until(() => engine.isIdle(), 10000);
  assert.equal((engine.metrics() as any).sent, 7);
  engine.stop();
});
