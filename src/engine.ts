// sendline engine: a messaging throughput core.
//
// The hot path is deliberately boring: bounded priority lanes in memory,
// token buckets per sender and per carrier, a dispatch loop that only
// moves a message when both buckets allow it, circuit-breaker failover
// across synthetic carriers, and delivery-receipt reconciliation that
// tolerates duplicates, delays, and receipts that never arrive.

export type Lane = "high" | "normal" | "low";
export const LANES: Lane[] = ["high", "normal", "low"];

export interface CarrierConfig {
  name: string;
  ratePerSec: number; // sustained send rate the carrier accepts
  burst: number; // token bucket burst allowance
  baseLatencyMs: number; // simulated carrier accept latency
  failureRate: number; // 0..1, probability a send attempt fails
  receiptMissingRate: number; // 0..1, probability no delivery receipt arrives
  receiptDuplicateRate: number; // 0..1, probability the receipt arrives twice
}

export interface EngineConfig {
  carriers: CarrierConfig[];
  senderRatePerSec: number;
  senderBurst: number;
  laneCapacity: Record<Lane, number>;
  maxAttempts: number;
  receiptTimeoutMs: number;
  circuitFailureThreshold: number; // consecutive failures before a carrier is skipped
  circuitCooldownMs: number;
  rng?: () => number; // injectable for deterministic runs
  onEvent?: (event: EngineEvent) => void;
}

export interface EngineEvent {
  type: "enqueued" | "shed" | "sent" | "failed" | "delivered" | "unknown" | "dead";
  messageId: string;
  senderId: string;
  lane: Lane;
  carrier?: string;
  at: number;
}

export interface InboundMessage {
  senderId: string;
  to: string;
  body: string;
  lane?: Lane;
  idempotencyKey?: string;
}

interface QueuedMessage {
  id: string;
  senderId: string;
  to: string;
  body: string;
  lane: Lane;
  enqueuedAt: number;
  attempts: number;
  notBefore: number; // retry backoff gate
}

export type EnqueueResult =
  | { accepted: true; id: string; duplicate: boolean }
  | { accepted: false; reason: "lane_full" };

class TokenBucket {
  private tokens: number;
  private lastRefill: number;
  private ratePerSec: number;
  private burst: number;
  constructor(ratePerSec: number, burst: number) {
    this.ratePerSec = ratePerSec;
    this.burst = burst;
    this.tokens = burst;
    this.lastRefill = Date.now();
  }
  private refill(now: number): void {
    const elapsed = (now - this.lastRefill) / 1000;
    if (elapsed > 0) {
      this.tokens = Math.min(this.burst, this.tokens + elapsed * this.ratePerSec);
      this.lastRefill = now;
    }
  }
  peek(now: number): boolean {
    this.refill(now);
    return this.tokens >= 1;
  }
  take(now: number): boolean {
    this.refill(now);
    if (this.tokens < 1) return false;
    this.tokens -= 1;
    return true;
  }
}

interface CarrierState {
  config: CarrierConfig;
  bucket: TokenBucket;
  consecutiveFailures: number;
  circuitOpenUntil: number;
  sent: number;
  failed: number;
  failoversReceived: number;
}

export class Engine {
  private config: EngineConfig;
  private rng: () => number;
  private queues: Record<Lane, QueuedMessage[]> = { high: [], normal: [], low: [] };
  private senderBuckets = new Map<string, TokenBucket>();
  private carriers: CarrierState[];
  private idempotency = new Map<string, string>();
  private pendingReceipts = new Map<string, { sentAt: number; lane: Lane; senderId: string }>();
  private timer: ReturnType<typeof setInterval> | null = null;
  private seq = 0;
  private inFlight = 0;

  // counters
  private enqueued = 0;
  private duplicates = 0;
  private shed: Record<Lane, number> = { high: 0, normal: 0, low: 0 };
  private sent = 0;
  private retries = 0;
  private dead = 0;
  private delivered = 0;
  private duplicateReceipts = 0;
  private unknownReceipts = 0;
  private failovers = 0;
  private sentTimestamps: number[] = [];
  private latencySamplesMs: number[] = [];
  private startedAt = Date.now();

  constructor(config: EngineConfig) {
    this.config = config;
    this.rng = config.rng ?? Math.random;
    this.carriers = config.carriers.map((c) => ({
      config: c,
      bucket: new TokenBucket(c.ratePerSec, c.burst),
      consecutiveFailures: 0,
      circuitOpenUntil: 0,
      sent: 0,
      failed: 0,
      failoversReceived: 0,
    }));
  }

  start(): void {
    if (this.timer) return;
    this.startedAt = Date.now();
    this.timer = setInterval(() => this.tick(), 2);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  enqueue(input: InboundMessage): EnqueueResult {
    const lane: Lane = input.lane ?? "normal";
    if (input.idempotencyKey) {
      const existing = this.idempotency.get(input.idempotencyKey);
      if (existing) {
        this.duplicates += 1;
        return { accepted: true, id: existing, duplicate: true };
      }
    }
    if (this.queues[lane].length >= this.config.laneCapacity[lane]) {
      // Backpressure: shed at the edge instead of queueing unboundedly.
      // Low lane fills first by design (smallest capacity), so bulk
      // traffic is what gets dropped during a spike, not urgent traffic.
      this.shed[lane] += 1;
      this.emit("shed", "", input.senderId, lane);
      return { accepted: false, reason: "lane_full" };
    }
    const id = `msg_${++this.seq}`;
    const msg: QueuedMessage = {
      id,
      senderId: input.senderId,
      to: input.to,
      body: input.body,
      lane,
      enqueuedAt: Date.now(),
      attempts: 0,
      notBefore: 0,
    };
    this.queues[lane].push(msg);
    if (input.idempotencyKey) this.idempotency.set(input.idempotencyKey, id);
    this.enqueued += 1;
    this.emit("enqueued", id, input.senderId, lane);
    return { accepted: true, id, duplicate: false };
  }

  private senderBucket(senderId: string): TokenBucket {
    let bucket = this.senderBuckets.get(senderId);
    if (!bucket) {
      bucket = new TokenBucket(this.config.senderRatePerSec, this.config.senderBurst);
      this.senderBuckets.set(senderId, bucket);
    }
    return bucket;
  }

  private preferredCarrierIndex(senderId: string): number {
    let hash = 0;
    for (let i = 0; i < senderId.length; i++) hash = (hash * 31 + senderId.charCodeAt(i)) >>> 0;
    return hash % this.carriers.length;
  }

  /** Pick a carrier for this sender: preferred first, then failover order. */
  private pickCarrier(senderId: string, now: number): CarrierState | null {
    const start = this.preferredCarrierIndex(senderId);
    for (let offset = 0; offset < this.carriers.length; offset++) {
      const carrier = this.carriers[(start + offset) % this.carriers.length];
      if (now < carrier.circuitOpenUntil) continue; // circuit open: skip
      if (!carrier.bucket.peek(now)) continue; // carrier rate limit reached
      if (offset > 0) {
        this.failovers += 1;
        carrier.failoversReceived += 1;
      }
      return carrier;
    }
    return null;
  }

  private tick(): void {
    const now = Date.now();
    this.reconcileReceipts(now);
    // Dispatch as much as the buckets allow, highest lane first.
    let progressed = true;
    let guard = 0;
    while (progressed && guard++ < 10000) {
      progressed = false;
      for (const lane of LANES) {
        const queue = this.queues[lane];
        if (queue.length === 0) continue;
        const head = queue[0];
        if (now < head.notBefore) continue;
        const senderBucket = this.senderBucket(head.senderId);
        if (!senderBucket.peek(now)) continue;
        const carrier = this.pickCarrier(head.senderId, now);
        if (!carrier) continue;
        // Both buckets allow it: consume and dispatch.
        senderBucket.take(now);
        carrier.bucket.take(now);
        queue.shift();
        this.dispatch(head, carrier);
        progressed = true;
        break; // re-scan from the top lane to preserve priority
      }
    }
  }

  private dispatch(msg: QueuedMessage, carrier: CarrierState): void {
    this.inFlight += 1;
    msg.attempts += 1;
    const latency = carrier.config.baseLatencyMs * (0.5 + this.rng());
    setTimeout(() => {
      this.inFlight -= 1;
      const failed = this.rng() < carrier.config.failureRate;
      if (failed) {
        carrier.failed += 1;
        carrier.consecutiveFailures += 1;
        if (carrier.consecutiveFailures >= this.config.circuitFailureThreshold) {
          carrier.circuitOpenUntil = Date.now() + this.config.circuitCooldownMs;
          carrier.consecutiveFailures = 0;
        }
        this.emit("failed", msg.id, msg.senderId, msg.lane, carrier.config.name);
        if (msg.attempts >= this.config.maxAttempts) {
          this.dead += 1;
          this.emit("dead", msg.id, msg.senderId, msg.lane, carrier.config.name);
        } else {
          this.retries += 1;
          const backoff = Math.min(2000, 50 * 2 ** msg.attempts) * (0.5 + this.rng());
          msg.notBefore = Date.now() + backoff;
          this.queues[msg.lane].unshift(msg); // retry ahead of fresh traffic in its lane
        }
        return;
      }
      carrier.sent += 1;
      carrier.consecutiveFailures = 0;
      this.sent += 1;
      const now = Date.now();
      this.sentTimestamps.push(now);
      if (this.sentTimestamps.length > 200000) this.sentTimestamps.splice(0, 50000);
      this.latencySamplesMs.push(now - msg.enqueuedAt);
      if (this.latencySamplesMs.length > 20000) this.latencySamplesMs.splice(0, 5000);
      this.pendingReceipts.set(msg.id, { sentAt: now, lane: msg.lane, senderId: msg.senderId });
      this.emit("sent", msg.id, msg.senderId, msg.lane, carrier.config.name);
      this.scheduleReceipt(msg, carrier);
    }, latency).unref?.();
  }

  private scheduleReceipt(msg: QueuedMessage, carrier: CarrierState): void {
    if (this.rng() < carrier.config.receiptMissingRate) return; // never arrives
    const delay = 20 + this.rng() * 200;
    const deliver = () => this.receiveReceipt(msg.id);
    setTimeout(deliver, delay).unref?.();
    if (this.rng() < carrier.config.receiptDuplicateRate) {
      setTimeout(deliver, delay + 30 + this.rng() * 100).unref?.();
    }
  }

  /** Delivery receipts are at-least-once in the real world; dedupe by id. */
  receiveReceipt(messageId: string): void {
    const pending = this.pendingReceipts.get(messageId);
    if (!pending) {
      this.duplicateReceipts += 1;
      return;
    }
    this.pendingReceipts.delete(messageId);
    this.delivered += 1;
    this.emit("delivered", messageId, pending.senderId, pending.lane);
  }

  private reconcileReceipts(now: number): void {
    for (const [id, pending] of this.pendingReceipts) {
      if (now - pending.sentAt > this.config.receiptTimeoutMs) {
        this.pendingReceipts.delete(id);
        this.unknownReceipts += 1;
        this.emit("unknown", id, pending.senderId, pending.lane);
      }
    }
  }

  setCarrierFailureRate(name: string, failureRate: number): boolean {
    const carrier = this.carriers.find((c) => c.config.name === name);
    if (!carrier) return false;
    carrier.config.failureRate = failureRate;
    return true;
  }

  queueDepth(): Record<Lane, number> {
    return {
      high: this.queues.high.length,
      normal: this.queues.normal.length,
      low: this.queues.low.length,
    };
  }

  isIdle(): boolean {
    return (
      this.inFlight === 0 &&
      LANES.every((lane) => this.queues[lane].length === 0) &&
      this.pendingReceipts.size === 0
    );
  }

  private percentile(p: number): number {
    if (this.latencySamplesMs.length === 0) return 0;
    const sorted = [...this.latencySamplesMs].sort((a, b) => a - b);
    const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
    return Math.round(sorted[idx]);
  }

  metrics(): Record<string, unknown> {
    const now = Date.now();
    const windowMs = 10000;
    const recent = this.sentTimestamps.filter((t) => now - t <= windowMs).length;
    return {
      uptimeSec: Math.round((now - this.startedAt) / 1000),
      enqueued: this.enqueued,
      duplicates: this.duplicates,
      sent: this.sent,
      delivered: this.delivered,
      retries: this.retries,
      dead: this.dead,
      failovers: this.failovers,
      shed: this.shed,
      queueDepth: this.queueDepth(),
      inFlight: this.inFlight,
      throughputPerSec10s: Math.round((recent / windowMs) * 1000),
      enqueueToSentLatencyMs: {
        p50: this.percentile(50),
        p95: this.percentile(95),
        p99: this.percentile(99),
      },
      receipts: {
        delivered: this.delivered,
        duplicateIgnored: this.duplicateReceipts,
        unknownAfterTimeout: this.unknownReceipts,
        pending: this.pendingReceipts.size,
      },
      carriers: this.carriers.map((c) => ({
        name: c.config.name,
        ratePerSec: c.config.ratePerSec,
        failureRate: c.config.failureRate,
        sent: c.sent,
        failed: c.failed,
        failoversReceived: c.failoversReceived,
        circuitOpen: now < c.circuitOpenUntil,
      })),
    };
  }

  private emit(
    type: EngineEvent["type"],
    messageId: string,
    senderId: string,
    lane: Lane,
    carrier?: string,
  ): void {
    this.config.onEvent?.({ type, messageId, senderId, lane, carrier, at: Date.now() });
  }
}

export function defaultConfig(onEvent?: EngineConfig["onEvent"]): EngineConfig {
  return {
    carriers: [
      {
        name: "carrier-a",
        ratePerSec: 1000,
        burst: 200,
        baseLatencyMs: 30,
        failureRate: 0.01,
        receiptMissingRate: 0.02,
        receiptDuplicateRate: 0.05,
      },
      {
        name: "carrier-b",
        ratePerSec: 1000,
        burst: 200,
        baseLatencyMs: 45,
        failureRate: 0.01,
        receiptMissingRate: 0.02,
        receiptDuplicateRate: 0.05,
      },
    ],
    senderRatePerSec: 500,
    senderBurst: 100,
    laneCapacity: { high: 5000, normal: 8000, low: 3000 },
    maxAttempts: 4,
    receiptTimeoutMs: 3000,
    circuitFailureThreshold: 8,
    circuitCooldownMs: 5000,
    onEvent,
  };
}
