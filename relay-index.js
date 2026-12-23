// NEXFX price relay — Cloudflare Worker + Durable Object
// المتصفح يتصل بهذا الوسيط فقط. مفتاح Finnhub محفوظ كسر (FINNHUB_KEY) ولا يظهر في أي كود عام.
// اتصال واحد مع Finnhub يخدم كل الزوار، ويُفتح فقط عند وجود زائر.
import { DurableObject } from "cloudflare:workers";

const SYMBOL_RE = /^OANDA:[A-Z]{3}_[A-Z]{3}$/;
const MAX_UPSTREAM = 50;      // حد الخطة المجانية في Finnhub
const MAX_PER_CLIENT = 40;
const MAX_CLIENTS = 400;
const IDLE_CLOSE_MS = 60_000; // يغلق اتصال Finnhub بعد دقيقة بلا زوار
const WATCHDOG_MS = 30_000;
const SILENCE_MS = 75_000;
const FATAL_RETRY_MS = 60_000;          // أول إعادة محاولة بعد رفض المفتاح: دقيقة، ثم تتضاعف
const MAX_FATAL_RETRY_MS = 30 * 60_000; // وحدّها الأقصى نصف ساعة (لا نضغط على Finnhub بمفتاح خاطئ)

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const hub = env.HUB.get(env.HUB.idFromName("main"));

    if (url.pathname === "/health") {
      return hub.fetch(new Request("https://hub/health"));
    }

    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected WebSocket", { status: 426 });
      }
      const origin = request.headers.get("Origin") || "";
      const allowed = String(env.ALLOWED_ORIGINS || "")
        .split(",").map((s) => s.trim()).filter(Boolean);
      if (!origin || !allowed.includes(origin)) {
        return new Response("Forbidden origin", { status: 403 });
      }
      return hub.fetch(request);
    }

    return new Response("NEXFX price relay", { status: 200 });
  },
};

export class PriceHub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.upstream = null;
    this.upState = "closed"; // closed | connecting | open | fatal
    this.upSubs = new Set();
    this.retry = 0;
    this.lastUpMsg = 0;
    this.fatalCount = 0;
    this.lastError = "";
    this.nextRetryAt = 0;
    this.symCache = new WeakMap();
    // بعد الاستيقاظ من السكون: إن كان هناك زوار نعيد الاتصال
    if (this.ctx.getWebSockets().length) {
      this.ctx.waitUntil(this.reconcile().catch(() => {}));
    }
  }

  // ---------- زوار الموقع ----------
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      return Response.json({
        upstream: this.upState,
        clients: this.openClients().length,
        symbols: [...this.union()],
        lastUpstreamMessageMsAgo: this.lastUpMsg ? Date.now() - this.lastUpMsg : null,
        lastError: this.lastError || null,
        retryInSeconds: this.upState === "fatal" ? Math.max(0, Math.ceil((this.nextRetryAt - Date.now()) / 1000)) : null,
      });
    }
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }
    if (this.openClients().length >= MAX_CLIENTS) {
      return new Response("Busy", { status: 503 });
    }
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ symbols: [] });
    server.send(JSON.stringify({ type: "status", upstream: this.upState }));
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    if (typeof message !== "string" || message.length > 1024) {
      try { ws.close(1009, "message too big"); } catch {}
      return;
    }
    let m;
    try { m = JSON.parse(message); } catch { return; }
    if (!m || typeof m !== "object") return;

    if (m.type === "ping") { try { ws.send('{"type":"pong"}'); } catch {} return; }

    const set = this.symbols(ws);
    if (m.type === "subscribe" && SYMBOL_RE.test(m.symbol)) {
      if (!set.has(m.symbol) && set.size >= MAX_PER_CLIENT) {
        try { ws.send(JSON.stringify({ type: "error", msg: "too many symbols" })); } catch {}
        return;
      }
      set.add(m.symbol);
    } else if (m.type === "unsubscribe" && SYMBOL_RE.test(m.symbol)) {
      set.delete(m.symbol);
    } else {
      return;
    }
    ws.serializeAttachment({ symbols: [...set] });
    await this.reconcile();
  }

  async webSocketClose(ws, code) {
    try { ws.close(code && code !== 1005 && code !== 1006 ? code : 1000, "bye"); } catch {}
    this.symCache.delete(ws);
    await this.reconcile();
  }

  async webSocketError(ws) {
    this.symCache.delete(ws);
    await this.reconcile();
  }

  openClients() {
    return this.ctx.getWebSockets().filter((w) => w.readyState === 1);
  }

  symbols(ws) {
    let s = this.symCache.get(ws);
    if (!s) {
      const att = ws.deserializeAttachment();
      s = new Set((att && att.symbols) || []);
      this.symCache.set(ws, s);
    }
    return s;
  }

  union() {
    const out = new Set();
    for (const ws of this.openClients()) {
      for (const s of this.symbols(ws)) {
        if (out.size >= MAX_UPSTREAM) return out;
        out.add(s);
      }
    }
    return out;
  }

  // ---------- اتصال Finnhub ----------
  async reconcile() {
    const want = this.union();
    if (want.size === 0) {
      if (this.upstream) await this.armAlarm(Number(this.env.IDLE_CLOSE_MS) || IDLE_CLOSE_MS); // أغلق بعد مدة بلا زوار
      return;
    }
    if (this.upState === "fatal" && Date.now() >= this.nextRetryAt) this.upState = "closed"; // انتهت مهلة الانتظار: نجرّب من جديد
    if (this.upState === "closed") await this.connectUpstream();
    if (this.upState === "open") {
      this.syncUpstream(want);
      await this.armAlarm(WATCHDOG_MS);
    }
  }

  syncUpstream(want) {
    const ws = this.upstream;
    if (!ws) return;
    for (const s of want) {
      if (!this.upSubs.has(s)) {
        try { ws.send(JSON.stringify({ type: "subscribe", symbol: s })); this.upSubs.add(s); } catch {}
      }
    }
    for (const s of [...this.upSubs]) {
      if (!want.has(s)) {
        try { ws.send(JSON.stringify({ type: "unsubscribe", symbol: s })); } catch {}
        this.upSubs.delete(s);
      }
    }
  }

  async connectUpstream() {
    if (this.upState !== "closed") return;
    const key = String(this.env.FINNHUB_KEY || "").trim();
    if (!key) { this.setFatal("Invalid API key: FINNHUB_KEY secret is missing"); return; }
    this.upState = "connecting";
    try {
      const base = this.env.UPSTREAM_URL || "https://ws.finnhub.io/";
      const url = base + (base.includes("?") ? "&" : "?") + "token=" + encodeURIComponent(key);
      const resp = await fetch(url, { headers: { Upgrade: "websocket" } });
      const ws = resp.webSocket;
      if (!ws) {
        if (resp.status === 401 || resp.status === 403) { this.setFatal("Invalid API key (rejected by Finnhub)"); return; }
        throw new Error("upgrade failed: " + resp.status);
      }
      ws.accept();
      this.upstream = ws;
      this.upState = "open";
      this.retry = 0;
      this.upSubs = new Set();
      this.lastUpMsg = Date.now();
      this.fatalCount = 0;
      this.lastError = "";
      ws.addEventListener("message", (e) => this.onUpstreamMessage(e));
      ws.addEventListener("close", () => this.onUpstreamClosed(ws));
      ws.addEventListener("error", () => this.onUpstreamClosed(ws));
      this.broadcast({ type: "status", upstream: "open" });
    } catch (err) {
      this.upstream = null;
      this.upState = "closed";
      console.warn("upstream connect failed:", String(err));
      await this.armAlarm(Math.min(30_000, 1000 * 2 ** this.retry++));
    }
  }

  onUpstreamMessage(e) {
    this.lastUpMsg = Date.now();
    if (typeof e.data !== "string") return;
    let m;
    try { m = JSON.parse(e.data); } catch { return; }
    if (!m) return;

    if (m.type === "trade" && Array.isArray(m.data)) {
      for (const ws of this.openClients()) {
        const set = this.symbols(ws);
        if (!set.size) continue;
        const items = m.data.filter((d) => d && set.has(d.s));
        if (items.length) {
          try { ws.send(JSON.stringify({ type: "trade", data: items })); } catch {}
        }
      }
    } else if (m.type === "error") {
      const text = String(m.msg || "");
      console.warn("Finnhub error:", text);
      if (/invalid|token|unauthor|401|403/i.test(text)) this.setFatal("Invalid API key (rejected by Finnhub)");
    }
  }

  onUpstreamClosed(ws) {
    if (this.upstream !== ws) return;
    this.upstream = null;
    if (this.upState !== "fatal") this.upState = "closed";
    this.upSubs = new Set();
    this.broadcast({ type: "status", upstream: this.upState });
    if (this.upState === "closed" && this.union().size) {
      this.ctx.waitUntil(this.armAlarm(Math.min(30_000, 1000 * 2 ** this.retry++)));
    }
  }

  setFatal(msg) {
    this.upState = "fatal";
    this.lastError = msg;
    this.fatalCount++;
    const base = Number(this.env.FATAL_RETRY_MS) || FATAL_RETRY_MS;
    const delay = Math.min(MAX_FATAL_RETRY_MS, base * 2 ** (this.fatalCount - 1));
    this.nextRetryAt = Date.now() + delay;
    console.error("FATAL:", msg, "- retry in ms:", delay);
    // حالة (status) وليس error: المتصفح يعدّ Finnhub معطلاً مؤقتاً ويحوّل لـ BiQuote ثم يعود تلقائياً حين ينجح الوسيط
    this.broadcast({ type: "status", upstream: "fatal", msg });
    this.closeUpstream();
    this.ctx.waitUntil(this.armAlarm(delay));
  }

  closeUpstream() {
    const ws = this.upstream;
    this.upstream = null;
    this.upSubs = new Set();
    if (ws) { try { ws.close(1000, "idle"); } catch {} }
    if (this.upState !== "fatal") this.upState = "closed";
  }

  broadcast(obj) {
    const text = JSON.stringify(obj);
    for (const ws of this.openClients()) { try { ws.send(text); } catch {} }
  }

  // ---------- المؤقت: إغلاق عند الخمول + مراقبة الصمت + إعادة الاتصال ----------
  async armAlarm(ms) {
    const t = Date.now() + ms;
    const cur = await this.ctx.storage.getAlarm();
    if (cur === null || t < cur) await this.ctx.storage.setAlarm(t);
  }

  async alarm() {
    const want = this.union();
    if (want.size === 0) { this.closeUpstream(); return; }
    if (this.upState === "fatal") {
      const wait = this.nextRetryAt - Date.now();
      if (wait > 0) { await this.armAlarm(wait); return; }
      this.upState = "closed";
    }
    if (this.upState === "open" && Date.now() - this.lastUpMsg > SILENCE_MS) {
      console.warn("upstream silent, reconnecting");
      this.closeUpstream();
    }
    if (this.upState === "closed") await this.connectUpstream();
    if (this.upState === "open") {
      this.syncUpstream(want);
      await this.armAlarm(WATCHDOG_MS);
    }
  }
}
