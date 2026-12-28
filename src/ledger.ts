// Message ledger: an append-only record of what happened to each message.
// With DATABASE_URL set, events are batch-written to PostgreSQL (see
// schema.sql). Without it, the ledger keeps counts in memory so the demo
// runs anywhere with zero setup. The hot path never waits on the ledger:
// events are queued and flushed in batches.

import type { EngineEvent } from "./engine.ts";

export class Ledger {
  private queue: EngineEvent[] = [];
  private pool: { query: (sql: string, params: unknown[]) => Promise<unknown> } | null = null;
  private flushTimer: ReturnType<typeof setInterval> | null = null;
  private counts = new Map<string, number>();
  readonly mode: "postgres" | "memory";

  private constructor(mode: "postgres" | "memory") {
    this.mode = mode;
  }

  static async create(): Promise<Ledger> {
    const url = process.env.DATABASE_URL;
    if (!url) return new Ledger("memory");
    const ledger = new Ledger("postgres");
    // pg is only loaded when a database is actually configured.
    const pg = (await import("pg")) as unknown as {
      default: { Pool: new (opts: { connectionString: string }) => Ledger["pool"] };
    };
    ledger.pool = new pg.default.Pool({ connectionString: url });
    await ledger.pool?.query(
      `CREATE TABLE IF NOT EXISTS message_events (
         id BIGSERIAL PRIMARY KEY,
         message_id TEXT NOT NULL,
         sender_id TEXT NOT NULL,
         lane TEXT NOT NULL,
         event_type TEXT NOT NULL,
         carrier TEXT,
         at TIMESTAMPTZ NOT NULL
       )`,
      [],
    );
    ledger.flushTimer = setInterval(() => void ledger.flush(), 250);
    ledger.flushTimer.unref?.();
    return ledger;
  }

  record(event: EngineEvent): void {
    this.counts.set(event.type, (this.counts.get(event.type) ?? 0) + 1);
    if (this.mode === "postgres") this.queue.push(event);
  }

  private async flush(): Promise<void> {
    if (!this.pool || this.queue.length === 0) return;
    const batch = this.queue.splice(0, this.queue.length);
    const values: string[] = [];
    const params: unknown[] = [];
    batch.forEach((e, i) => {
      const base = i * 6;
      values.push(
        `($${base + 1},$${base + 2},$${base + 3},$${base + 4},$${base + 5},$${base + 6})`,
      );
      params.push(e.messageId, e.senderId, e.lane, e.type, e.carrier ?? null, new Date(e.at));
    });
    try {
      await this.pool.query(
        `INSERT INTO message_events (message_id, sender_id, lane, event_type, carrier, at)
         VALUES ${values.join(",")}`,
        params,
      );
    } catch (err) {
      // Ledger writes must never take the send path down with them.
      console.error("ledger flush failed, dropping batch:", (err as Error).message);
    }
  }

  summary(): Record<string, unknown> {
    return { mode: this.mode, eventCounts: Object.fromEntries(this.counts) };
  }
}
