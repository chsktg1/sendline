# sendline

A messaging throughput engine: the layer between "our customers want to send
texts" and "the carriers will only take so many per second."

Sending messages at volume is not a CRUD problem. Carriers cap your rate,
senders burst, delivery receipts arrive late, twice, or never, and a carrier
that was fine a minute ago starts failing. The interesting question is what
your system does during the spike, not during the demo. sendline is a small,
runnable model of that layer: priority lanes with backpressure, token-bucket
rate limits per sender and per carrier, circuit-breaker failover across
carriers, idempotent enqueue, and delivery-receipt reconciliation.

## What happens under a spike

Local run, synthetic carriers capped at 1,000 messages/sec each (2,000/sec
combined). Load generator offers 400/sec baseline, then 6,000/sec for
4 seconds, 25,200 messages total:

- 21,904 accepted, 3,296 shed with HTTP 429 at the edge instead of queueing
  unboundedly. **Zero high-priority messages were shed**; the low lane sheds
  first by design, so bulk traffic absorbs the spike, not urgent traffic.
- Queue depth peaked at 11,108 and drained at carrier capacity. Every
  accepted message was eventually sent; none gave up.
- The two carriers split the load almost exactly evenly (10,959 / 10,945),
  each pacing at its own rate limit rather than being hammered past it.
- Enqueue-to-sent latency under the spike: p50 3.5s, p95 5.9s. That is
  queueing delay while offered load runs at 3x carrier capacity, and it is
  the honest trade: shed at the edge, or make people wait in line. sendline
  does a bounded amount of both, per lane.
- Delivery receipts: 21,447 reconciled as delivered, 1,084 duplicates
  recognized and ignored, 457 never arrived and were marked unknown after a
  timeout instead of pending forever.

With one carrier cranked to a 90% failure rate mid-spike, its circuit
breaker opened, traffic failed over to the healthy carrier (16,587 sends vs
2,310), retries absorbed the failures, and still nothing died.

## How it works

- **Priority lanes** (`high` / `normal` / `low`), each bounded. A full lane
  sheds new arrivals with 429 and a retry hint. Dispatch always drains the
  highest non-empty lane first.
- **Token buckets** per sender and per carrier. A message only moves when
  both buckets allow it, so one noisy sender cannot starve the rest, and a
  carrier never receives faster than its agreed rate.
- **Failover routing.** Each sender has a preferred carrier; when that
  carrier's circuit breaker is open (consecutive failures) or its bucket is
  empty, sends route to the next healthy carrier.
- **Retries** with exponential backoff and jitter, capped attempts, then the
  message is parked as dead and counted, not silently dropped.
- **Idempotent enqueue.** Retrying a POST with the same `idempotencyKey`
  returns the original message id instead of sending twice.
- **Receipt reconciliation.** Delivery receipts are at-least-once: duplicates
  are deduped by message id, missing receipts become `unknown` after a
  timeout.
- **Ledger.** Every state change is recorded. With `DATABASE_URL` set,
  events batch-write to PostgreSQL (`schema.sql`); without it, counts stay in
  memory so the demo runs with zero setup. The send path never waits on the
  ledger.

## Run it

Requires Node 22+ (runs the TypeScript directly, no build step).

```bash
node src/server.ts          # API + dashboard on http://127.0.0.1:4173
node scripts/load.ts        # baseline, then a 6,000/sec spike, then a report
```

Open the dashboard to watch throughput and queue depth live. To watch
failover happen, break a carrier while load is running:

```bash
curl -X POST http://127.0.0.1:4173/admin/carrier \
  -H 'content-type: application/json' \
  -d '{"name":"carrier-a","failureRate":0.9}'
```

Optional PostgreSQL ledger:

```bash
docker compose up -d
npm install
DATABASE_URL=postgres://sendline:sendline@127.0.0.1:5433/sendline node src/server.ts
```

## API

- `POST /messages` — `{ senderId, to, body, lane?, idempotencyKey? }`.
  Returns `202 { id, duplicate }`, or `429 { error: "lane_full" }` under
  backpressure.
- `GET /metrics` — throughput, queue depth per lane, shed/retry/failover
  counts, enqueue-to-sent latency percentiles, receipt reconciliation,
  per-carrier state.
- `POST /admin/carrier` — set a synthetic carrier's failure rate (demo knob).
- `GET /` — live dashboard. `GET /health` — liveness.

## Honest limits

- Carriers are synthetic: configurable rate, latency, and failure behavior,
  but no real carrier, 10DLC registration, number provisioning, or compliance
  logic. The numbers above are local, single-machine, and say something about
  queueing behavior, not about production carrier traffic.
- Queues and buckets live in one process's memory. A production version
  would put the lanes on a durable queue and share bucket state across
  instances; the dispatch rules would stay the same.
- The ledger records events; it is not yet a queryable per-message history
  API.
- Sender identity is a string in the request, not authenticated. Real
  senders would be API keys with per-key limits, which is exactly where the
  per-sender bucket would attach.
