// Spike load generator: baseline traffic, then a sudden burst well above
// carrier capacity, then drain. Prints what the engine actually did:
// accepted vs shed, sustained send rate, queue peak, latency percentiles.
//
// Usage: node scripts/load.ts [baseUrl]
//   SENDLINE_SPIKE_PER_SEC, SENDLINE_SPIKE_SEC, SENDLINE_BASE_PER_SEC override defaults.

import { Agent, request } from "node:http";

const base = process.argv[2] ?? "http://127.0.0.1:4173";
const baseUrl = new URL(base);
// Keep-alive with a wide socket pool: the generator must not be the bottleneck.
const agent = new Agent({ keepAlive: true, maxSockets: 512 });
const basePerSec = Number(process.env.SENDLINE_BASE_PER_SEC ?? 400);
const spikePerSec = Number(process.env.SENDLINE_SPIKE_PER_SEC ?? 6000);
const spikeSec = Number(process.env.SENDLINE_SPIKE_SEC ?? 4);
const senders = 60;

let seq = 0;
let accepted = 0;
let shed = 0;
let errors = 0;

function sendOne(): Promise<void> {
  const n = ++seq;
  const lane = n % 10 === 0 ? "high" : n % 10 <= 3 ? "low" : "normal";
  const payload = JSON.stringify({
    senderId: `sender-${n % senders}`,
    to: `+1555${String(1000000 + (n % 8999999))}`,
    body: "Your order has shipped.",
    lane,
    idempotencyKey: `load-${n}`,
  });
  return new Promise((resolve) => {
    const req = request(
      {
        hostname: baseUrl.hostname,
        port: baseUrl.port,
        path: "/messages",
        method: "POST",
        agent,
        headers: {
          "content-type": "application/json",
          "content-length": Buffer.byteLength(payload),
        },
      },
      (res) => {
        res.resume();
        res.on("end", () => {
          if (res.statusCode === 202) accepted += 1;
          else if (res.statusCode === 429) shed += 1;
          else errors += 1;
          resolve();
        });
      },
    );
    req.on("error", () => {
      errors += 1;
      resolve();
    });
    req.end(payload);
  });
}

async function offer(perSec: number, seconds: number, label: string): Promise<void> {
  console.log(`offering ${perSec}/sec for ${seconds}s (${label})`);
  const total = perSec * seconds;
  const started = Date.now();
  let launched = 0;
  const inFlight = new Set<Promise<void>>();
  while (launched < total) {
    const elapsed = (Date.now() - started) / 1000;
    const shouldHaveLaunched = Math.min(total, Math.floor(elapsed * perSec) + perSec / 10);
    while (launched < shouldHaveLaunched) {
      launched += 1;
      const p = sendOne().finally(() => inFlight.delete(p));
      inFlight.add(p);
    }
    await new Promise((r) => setTimeout(r, 5));
  }
  await Promise.all(inFlight);
}

async function metrics(): Promise<Record<string, any>> {
  return (await (await fetch(`${base}/metrics`)).json()) as Record<string, any>;
}

const before = await metrics();
await offer(basePerSec, 3, "baseline");
await offer(spikePerSec, spikeSec, "spike");

let peakQueue = 0;
const drainStarted = Date.now();
for (;;) {
  const m = await metrics();
  const depth = m.queueDepth.high + m.queueDepth.normal + m.queueDepth.low;
  peakQueue = Math.max(peakQueue, depth);
  if (depth === 0 && m.inFlight === 0) break;
  if (Date.now() - drainStarted > 120000) break;
  await new Promise((r) => setTimeout(r, 250));
}
// Give receipts a moment to reconcile, then take the final snapshot.
await new Promise((r) => setTimeout(r, 3500));
const after = await metrics();

console.log("\n=== sendline spike report ===");
console.log(`offered:            ${seq} messages (${basePerSec}/sec baseline, ${spikePerSec}/sec spike x ${spikeSec}s)`);
console.log(`accepted:           ${accepted}`);
console.log(`shed (429):         ${shed}  by lane ${JSON.stringify(after.shed)}`);
console.log(`errors:             ${errors}`);
console.log(`peak queue depth:   ${peakQueue}`);
console.log(`sent:               ${after.sent - before.sent}`);
console.log(`delivered receipts: ${after.delivered - before.delivered}`);
console.log(`retries:            ${after.retries - before.retries}`);
console.log(`failovers:          ${after.failovers - before.failovers}`);
console.log(`dead (gave up):     ${after.dead - before.dead}`);
console.log(
  `enqueue→sent ms:    p50 ${after.enqueueToSentLatencyMs.p50}  p95 ${after.enqueueToSentLatencyMs.p95}  p99 ${after.enqueueToSentLatencyMs.p99}`,
);
console.log(`receipts:           ${JSON.stringify(after.receipts)}`);
console.log(`carriers:           ${JSON.stringify(after.carriers)}`);
