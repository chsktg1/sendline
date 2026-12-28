import { createServer } from "node:http";
import { Engine, defaultConfig, type Lane } from "./engine.ts";
import { Ledger } from "./ledger.ts";

const port = Number(process.env.PORT ?? 4173);
const ledger = await Ledger.create();
const engine = new Engine(defaultConfig((event) => ledger.record(event)));
engine.start();

const dashboard = `<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<title>sendline</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
  body { font-family: ui-monospace, Menlo, monospace; background:#0d1117; color:#e6edf3;
         margin:0; padding:24px; }
  h1 { font-size:20px; margin:0 0 4px; } p { color:#8b949e; margin:0 0 20px; font-size:13px; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px; }
  .card { background:#161b22; border:1px solid #30363d; border-radius:8px; padding:14px; }
  .card b { display:block; font-size:24px; } .card span { color:#8b949e; font-size:12px; }
  canvas { width:100%; height:180px; background:#161b22; border:1px solid #30363d;
           border-radius:8px; margin-top:12px; }
  pre { background:#161b22; border:1px solid #30363d; border-radius:8px; padding:14px;
        overflow:auto; font-size:12px; }
</style></head><body>
<h1>sendline</h1>
<p>Messaging throughput engine: priority lanes, per-sender and per-carrier rate limits,
failover, receipt reconciliation. Synthetic carriers, local numbers.</p>
<div class="grid" id="cards"></div>
<canvas id="chart" width="1200" height="360"></canvas>
<pre id="raw">loading…</pre>
<script>
const history = [];
async function refresh() {
  const m = await (await fetch("/metrics")).json();
  const depth = m.queueDepth.high + m.queueDepth.normal + m.queueDepth.low;
  history.push({ t: m.throughputPerSec10s, q: depth });
  if (history.length > 120) history.shift();
  const shed = m.shed.high + m.shed.normal + m.shed.low;
  const cards = [
    ["sent / sec (10s)", m.throughputPerSec10s],
    ["queue depth", depth],
    ["sent total", m.sent],
    ["delivered", m.delivered],
    ["shed (backpressure)", shed],
    ["retries", m.retries],
    ["failovers", m.failovers],
    ["p95 enqueue→sent ms", m.enqueueToSentLatencyMs.p95],
  ];
  document.getElementById("cards").innerHTML =
    cards.map(([k,v]) => '<div class="card"><b>'+v+'</b><span>'+k+'</span></div>').join("");
  document.getElementById("raw").textContent = JSON.stringify(m, null, 2);
  const c = document.getElementById("chart"), ctx = c.getContext("2d");
  ctx.clearRect(0,0,c.width,c.height);
  const max = Math.max(10, ...history.map(h => Math.max(h.t, h.q)));
  const line = (key, color) => {
    ctx.strokeStyle = color; ctx.lineWidth = 2; ctx.beginPath();
    history.forEach((h,i) => {
      const x = (i/(Math.max(1,history.length-1))) * c.width;
      const y = c.height - (h[key]/max) * (c.height-20) - 10;
      i ? ctx.lineTo(x,y) : ctx.moveTo(x,y);
    });
    ctx.stroke();
  };
  line("t", "#3fb950"); line("q", "#d29922");
  ctx.fillStyle = "#8b949e"; ctx.font = "20px monospace";
  ctx.fillText("sent/sec", 16, 28); ctx.fillStyle = "#d29922";
  ctx.fillText("queue depth", 150, 28);
}
refresh(); setInterval(refresh, 500);
</script></body></html>`;

function sendJson(res: import("node:http").ServerResponse, status: number, body: unknown): void {
  const text = JSON.stringify(body);
  res.writeHead(status, { "content-type": "application/json" });
  res.end(text);
}

async function readJson(req: import("node:http").IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk as Buffer);
  if (chunks.length === 0) return {};
  return JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
}

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? "/", "http://localhost");
    if (req.method === "GET" && url.pathname === "/") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      res.end(dashboard);
    } else if (req.method === "GET" && url.pathname === "/health") {
      sendJson(res, 200, { ok: true });
    } else if (req.method === "GET" && url.pathname === "/metrics") {
      sendJson(res, 200, { ...engine.metrics(), ledger: ledger.summary() });
    } else if (req.method === "POST" && url.pathname === "/messages") {
      const body = await readJson(req);
      const senderId = String(body.senderId ?? "");
      const to = String(body.to ?? "");
      if (!senderId || !to) {
        sendJson(res, 400, { error: "senderId and to are required" });
        return;
      }
      const lane = (["high", "normal", "low"].includes(String(body.lane))
        ? body.lane
        : "normal") as Lane;
      const result = engine.enqueue({
        senderId,
        to,
        body: String(body.body ?? ""),
        lane,
        idempotencyKey: body.idempotencyKey ? String(body.idempotencyKey) : undefined,
      });
      if (!result.accepted) {
        // Backpressure is a first-class answer, not an error to hide.
        sendJson(res, 429, { error: "lane_full", lane, retryAfterMs: 250 });
        return;
      }
      sendJson(res, 202, { id: result.id, duplicate: result.duplicate });
    } else if (req.method === "POST" && url.pathname === "/admin/carrier") {
      // Demo knob: crank a carrier's failure rate to watch failover happen.
      const body = await readJson(req);
      const ok = engine.setCarrierFailureRate(
        String(body.name ?? ""),
        Number(body.failureRate ?? 0),
      );
      sendJson(res, ok ? 200 : 404, { ok });
    } else {
      sendJson(res, 404, { error: "not_found" });
    }
  } catch (err) {
    sendJson(res, 500, { error: (err as Error).message });
  }
});

server.listen(port, () => {
  console.log(`sendline listening on http://127.0.0.1:${port} (ledger: ${ledger.mode})`);
});
