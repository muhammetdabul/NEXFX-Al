#!/usr/bin/env python3
"""NEXFX AI - OANDA forex relay (stdlib only, no extra packages).

The browser never sees the OANDA token. This server keeps ONE streaming connection to OANDA, shares it with every
visitor through Server-Sent Events, and caches candle requests so many visitors cost very few upstream calls.

Environment variables (set them in Render, never in GitHub):
  OANDA_API_TOKEN    your OANDA API token
  OANDA_ACCOUNT_ID   your OANDA account id, for example 101-001-1234567-001
  OANDA_ENV          "practice" (default) or "live"
  NEXFX_HOSTS        comma separated public hostnames of this service (same as the existing server.py setting)

Endpoints (same contract as server_sifting.py):
  /health   /api/forex/bars   /api/forex/quote   /api/forex/snapshot   /api/forex/stream   /api/ticker
"""
from __future__ import annotations

import http.client
import json
import math
import os
import queue
import re
import sys
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from urllib.parse import urlencode, urlparse, parse_qs, quote

import server as core

try:
    from zoneinfo import ZoneInfo
    NY = ZoneInfo("America/New_York")
except Exception:  # tz database missing: fall back to a fixed UTC-5 approximation
    NY = None

TOKEN = os.environ.get("OANDA_API_TOKEN", "").strip()
ACCOUNT = os.environ.get("OANDA_ACCOUNT_ID", "").strip().strip("'\"").strip()
# A real OANDA account id looks like 101-001-1234567-001. Anything else (extra words, spaces, a token pasted by mistake)
# is ignored and the id is discovered from the token instead.
ACCOUNT_RE = re.compile(r"^\d{3}-\d{3}-\d{4,10}-\d{3}$")
ENV_ACCOUNT_IGNORED = False
if ACCOUNT and not ACCOUNT_RE.match(ACCOUNT):
    ENV_ACCOUNT_IGNORED = True
    ACCOUNT = ""
ENV = os.environ.get("OANDA_ENV", "practice").strip().lower()
_REST = "https://api-fxtrade.oanda.com" if ENV == "live" else "https://api-fxpractice.oanda.com"
_STREAM = "https://stream-fxtrade.oanda.com" if ENV == "live" else "https://stream-fxpractice.oanda.com"
REST_BASE = os.environ.get("OANDA_REST_BASE", _REST).rstrip("/")
STREAM_BASE = os.environ.get("OANDA_STREAM_BASE", _STREAM).rstrip("/")

# Behind Render's proxy every visitor shares the proxy IP; trust X-Forwarded-For there and add a global safety cap.
TRUST_PROXY = os.environ.get("NEXFX_TRUST_PROXY", "1" if os.environ.get("RENDER") else "0") == "1"
GLOBAL_LIMIT = int(os.environ.get("NEXFX_GLOBAL_LIMIT", "1500"))
_GLOBAL_HITS = deque()
_GLOBAL_LOCK = threading.Lock()
if os.environ.get("NEXFX_ALLOW_NULL_ORIGIN", "0") == "1":
    core.ALLOWED_ORIGINS.add("null")

SYMBOLS = (
    "EURUSD GBPUSD USDJPY USDCHF AUDUSD USDCAD NZDUSD EURGBP EURJPY GBPJPY EURCHF EURAUD EURCAD EURNZD GBPCHF "
    "GBPAUD GBPCAD AUDJPY AUDCAD AUDNZD CADJPY CHFJPY NZDJPY USDTRY USDCNH USDSGD USDMXN USDZAR USDSEK USDNOK "
    "XAUUSD XAGUSD XPTUSD XPDUSD"
).split()
ALLOWED_SYMBOLS = frozenset(SYMBOLS)  # narrowed to what the account can really trade once /instruments answers

INTERVAL_MAP = {"1m": "M1", "5m": "M5", "15m": "M15", "30m": "M30", "1h": "H1", "4h": "H4", "1d": "D"}
INTERVAL_SECONDS = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}


def to_oanda(symbol):
    return symbol[:3] + "_" + symbol[3:]


def utc_iso(ts):
    return datetime.fromtimestamp(float(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def forex_market_state(now=None):
    """Fallback schedule: spot forex trades Sun 17:00 -> Fri 17:00 New York time."""
    now = now or datetime.now(timezone.utc)
    ny = now.astimezone(NY) if NY else now.astimezone(timezone.utc) - timedelta(hours=5)
    wd = ny.weekday()
    if wd == 5 or (wd == 4 and ny.hour >= 17) or (wd == 6 and ny.hour < 17):
        return "closed"
    return "open"


def _connection(base, timeout):
    u = urlparse(base)
    if u.scheme == "http":
        return http.client.HTTPConnection(u.hostname, u.port or 80, timeout=timeout)
    return http.client.HTTPSConnection(u.hostname, u.port or 443, timeout=timeout)


def _headers():
    return {"Authorization": "Bearer " + TOKEN, "Accept-Datetime-Format": "UNIX", "Accept": "application/json"}


def oanda_get(path, params=None, timeout=12):
    if not TOKEN:
        raise RuntimeError("OANDA is not configured")
    target = path + (("?" + urlencode(params)) if params else "")
    conn = _connection(REST_BASE, timeout)
    try:
        conn.request("GET", target, headers=_headers())
        resp = conn.getresponse()
        body = resp.read()
        if resp.status != 200:
            raise RuntimeError("OANDA HTTP %d: %s" % (resp.status, body[:160].decode("utf-8", "replace")))
        return json.loads(body)
    finally:
        conn.close()


# ------------------------------------------------------------------ live feed
class OandaFeed:
    CHUNK = 20  # instruments per streaming request

    def __init__(self):
        self.lock = threading.Lock()
        self.latest = {}
        self.clients = {}
        self.next_id = 0
        self.started = False
        self.connected = {}
        self.last_msg = 0.0
        self.last_error = ""

    def start(self):
        with self.lock:
            if self.started or not TOKEN or not ACCOUNT:
                return
            self.started = True
        syms = sorted(ALLOWED_SYMBOLS)
        for i in range(0, len(syms), self.CHUNK):
            chunk = syms[i:i + self.CHUNK]
            threading.Thread(target=self._run, args=(i // self.CHUNK, chunk), daemon=True).start()

    def _run(self, idx, chunk):
        backoff = 2
        instruments = "instruments=" + quote(",".join(to_oanda(s) for s in chunk), safe=",_")
        while True:
            conn = None
            try:
                path = "/v3/accounts/%s/pricing/stream?%s" % (ACCOUNT, instruments)
                conn = _connection(STREAM_BASE, 20)
                conn.request("GET", path, headers=_headers())
                resp = conn.getresponse()
                if resp.status != 200:
                    raise RuntimeError("OANDA stream HTTP %d: %s" % (resp.status, resp.read(160).decode("utf-8", "replace")))
                self.connected[idx] = True
                backoff = 2
                while True:
                    line = resp.readline()
                    if not line:
                        raise EOFError("OANDA stream closed")
                    line = line.strip()
                    if line:
                        self._handle(line)
            except Exception as exc:  # reconnect with backoff
                self.connected[idx] = False
                self.last_error = "%s: %s" % (type(exc).__name__, str(exc)[:160])
                sys.stderr.write("[OANDA stream %d] %s\n" % (idx, self.last_error))
                if ACCOUNT_SOURCE == "env" and ("accountID" in str(exc) or "HTTP 40" in str(exc)):
                    # the account id from Render was rejected: ask OANDA which account this token belongs to
                    discover_account(force=True, reason="auto (Render value rejected)")
                    backoff = 1
                time.sleep(backoff)
                backoff = min(60, backoff * 2)
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

    def _handle(self, raw):
        try:
            msg = json.loads(raw)
        except ValueError:
            return
        now = time.time()
        self.last_msg = now
        if msg.get("type") != "PRICE":
            return
        symbol = str(msg.get("instrument", "")).replace("_", "").upper()
        if symbol not in ALLOWED_SYMBOLS:
            return
        try:
            bids, asks = msg.get("bids") or [], msg.get("asks") or []
            bid = float(bids[0]["price"] if bids else msg["closeoutBid"])
            ask = float(asks[0]["price"] if asks else msg["closeoutAsk"])
            ts = float(msg.get("time"))
        except (KeyError, TypeError, ValueError, IndexError):
            return
        if not (0 < bid <= ask) or not all(map(math.isfinite, (bid, ask, ts))):
            return
        if msg.get("tradeable") is True or msg.get("status") == "tradeable":
            state = "open"
        elif msg.get("tradeable") is False or msg.get("status") == "non-tradeable":
            state = "closed"
        else:
            state = forex_market_state()
        event = {"symbol": symbol, "bid": bid, "ask": ask, "mid": (bid + ask) / 2, "marketState": state,
                 "source": "OANDA", "_ts": ts}
        with self.lock:
            self.latest[symbol] = event
            targets = [q for s, q in self.clients.values() if symbol in s]
        for q in targets:
            try:
                q.put_nowait(event)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(event)
                except (queue.Empty, queue.Full):
                    pass

    @staticmethod
    def public(event):
        now = time.time()
        out = {k: v for k, v in event.items() if not k.startswith("_")}
        out["timestamp"] = utc_iso(event["_ts"])
        out["quoteAgeSeconds"] = max(0.0, now - event["_ts"])
        return out

    def get_latest(self, symbol):
        with self.lock:
            e = self.latest.get(symbol)
        return self.public(e) if e else None

    def add_client(self, symbols):
        symbols = frozenset([symbols] if isinstance(symbols, str) else symbols)
        with self.lock:
            self.next_id += 1
            cid = self.next_id
            q = queue.Queue(maxsize=400)
            self.clients[cid] = (symbols, q)
            for s in sorted(symbols):
                if s in self.latest:
                    q.put_nowait(self.latest[s])
        return cid, q

    def remove_client(self, cid):
        with self.lock:
            self.clients.pop(cid, None)


FEED = OandaFeed()


ACCOUNT_SOURCE = "env" if ACCOUNT else "missing"
ACCOUNTS_FOUND = None


def discover_account(force=False, reason="auto"):
    """If OANDA_ACCOUNT_ID was not set, ask OANDA which account(s) this token belongs to and use the first one."""
    global ACCOUNT, ACCOUNT_SOURCE, ACCOUNTS_FOUND
    if (ACCOUNT and not force) or not TOKEN:
        return False
    try:
        data = oanda_get("/v3/accounts")
        ids = [a.get("id") for a in data.get("accounts", []) if a.get("id")]
        ACCOUNTS_FOUND = len(ids)
        if ids:
            changed = ids[0] != ACCOUNT
            ACCOUNT = ids[0]
            ACCOUNT_SOURCE = reason
            return changed
    except Exception as exc:
        FEED.last_error = "account discovery: %s" % str(exc)[:140]
        sys.stderr.write("[OANDA accounts] %s: %s\n" % (type(exc).__name__, str(exc)[:160]))
    return False


def config_problem():
    if not TOKEN:
        return "OANDA_API_TOKEN is missing (check the variable name in Render)"
    if not ACCOUNT:
        return "OANDA_ACCOUNT_ID is missing and could not be discovered from the token"
    if ENV_ACCOUNT_IGNORED:
        return "OANDA_ACCOUNT_ID in Render has an unexpected format and was ignored (the id found from the token is used instead)"
    return None


def load_instruments():
    global ALLOWED_SYMBOLS
    try:
        data = oanda_get("/v3/accounts/%s/instruments" % ACCOUNT)
        names = {i.get("name") for i in data.get("instruments", [])}
        avail = frozenset(s for s in SYMBOLS if to_oanda(s) in names)
        if avail:
            ALLOWED_SYMBOLS = avail
        return len(avail)
    except Exception as exc:
        sys.stderr.write("[OANDA instruments] %s: %s\n" % (type(exc).__name__, str(exc)[:160]))
        return 0


# ------------------------------------------------------------------ candles
def _gap_stats(bars, step):
    missing = count = largest = 0
    for a, b in zip(bars, bars[1:]):
        delta = b["time"] - a["time"]
        if step < delta <= 4 * 3600:
            k = int(delta // step) - 1
            if k > 0:
                missing += k
                count += 1
                largest = max(largest, k)
    return {"missingBars": missing, "gapCount": count, "largestGap": largest}


def _fetch_bars(symbol, interval, target):
    params = {"price": "B", "granularity": INTERVAL_MAP[interval], "count": min(1000, max(50, target)),
              "smooth": "false", "alignmentTimezone": "America/New_York", "dailyAlignment": "17"}
    data = oanda_get("/v3/instruments/%s/candles" % to_oanda(symbol), params, timeout=15)
    out = []
    for c in data.get("candles", []):
        try:
            b = c["bid"]
            t = int(float(c["time"]))
            o, h, l, cl = (float(b[k]) for k in ("o", "h", "l", "c"))
        except (KeyError, TypeError, ValueError):
            continue
        if not all(map(math.isfinite, (o, h, l, cl))) or min(o, h, l, cl) <= 0 or h < max(o, cl, l) or l > min(o, cl, h):
            continue
        out.append({"time": t, "open": o, "high": h, "low": l, "close": cl, "volume": float(c.get("volume") or 0),
                    "isOpen": not bool(c.get("complete", True))})
    out.sort(key=lambda x: x["time"])
    out = [b for i, b in enumerate(out) if i == 0 or b["time"] != out[i - 1]["time"]]
    if len(out) < 2:
        raise RuntimeError("OANDA did not return enough candles for this pair and interval")
    gaps = _gap_stats(out, INTERVAL_SECONDS[interval]) if interval in ("1m", "5m", "15m", "30m", "1h") else None
    return {"symbol": symbol, "interval": interval, "bars": out, "source": "OANDA (bid candles)",
            "asOf": utc_iso(time.time()), "gaps": gaps}


_BARS_CACHE = {}
_BARS_LOCK = threading.Lock()
_BARS_INFLIGHT = {}
BARS_TTL = {"1m": 5, "5m": 15, "15m": 30, "30m": 60, "1h": 90, "4h": 240, "1d": 600}
BARS_STALE_OK = 900


def _cache_hit(key, ttl, allow_stale=False):
    with _BARS_LOCK:
        hit = _BARS_CACHE.get(key)
    if not hit:
        return None
    age = time.time() - hit[0]
    if age < ttl or (allow_stale and age < BARS_STALE_OK):
        return dict(hit[1], cached=True, stale=age >= ttl, cacheAgeSeconds=round(age, 1))
    return None


def _fetch_bars_cached(symbol, interval, target):
    key = (symbol, interval, target)
    ttl = BARS_TTL.get(interval, 30)
    hit = _cache_hit(key, ttl)
    if hit:
        return hit
    with _BARS_LOCK:
        lock = _BARS_INFLIGHT.setdefault(key, threading.Lock())
    with lock:
        hit = _cache_hit(key, ttl)
        if hit:
            return hit
        try:
            data = _fetch_bars(symbol, interval, target)
        except Exception:
            stale = _cache_hit(key, ttl, allow_stale=True)
            if stale:
                return stale
            raise
        with _BARS_LOCK:
            _BARS_CACHE[key] = (time.time(), data)
            if len(_BARS_CACHE) > 160:
                _BARS_CACHE.pop(min(_BARS_CACHE, key=lambda k: _BARS_CACHE[k][0]), None)
        return dict(data, cached=False, stale=False, cacheAgeSeconds=0)


def _rest_prices(symbols):
    """Latest prices through REST (used when the stream has not delivered a symbol yet)."""
    items = {}
    syms = list(symbols)
    for i in range(0, len(syms), 20):
        part = syms[i:i + 20]
        data = oanda_get("/v3/accounts/%s/pricing" % ACCOUNT, {"instruments": ",".join(to_oanda(s) for s in part)})
        for p in data.get("prices", []):
            try:
                symbol = str(p["instrument"]).replace("_", "").upper()
                # When the market is closed OANDA may send empty bid/ask ladders; closeout prices are the last quote.
                bid = float(p["bids"][0]["price"]) if p.get("bids") else float(p["closeoutBid"])
                ask = float(p["asks"][0]["price"]) if p.get("asks") else float(p["closeoutAsk"])
                ts = float(p["time"])
            except (KeyError, IndexError, TypeError, ValueError):
                continue
            if symbol in ALLOWED_SYMBOLS and 0 < bid <= ask:
                state = "open" if p.get("tradeable") is not False else "closed"
                items[symbol] = {"symbol": symbol, "bid": bid, "ask": ask, "mid": (bid + ask) / 2, "marketState": state,
                                 "source": "OANDA", "_ts": ts}
    return items


_SNAP = {"at": 0.0, "items": {}}
_SNAP_LOCK = threading.Lock()


def snapshot():
    now = time.time()
    with _SNAP_LOCK:
        if now - _SNAP["at"] < 2 and _SNAP["items"]:
            return {k: FEED.public(v) for k, v in _SNAP["items"].items()}
    items = {}
    with FEED.lock:
        for s, e in FEED.latest.items():
            if now - e["_ts"] < 120:
                items[s] = e
    missing = [s for s in sorted(ALLOWED_SYMBOLS) if s not in items]
    if missing:
        items.update(_rest_prices(missing))
    if not items:
        raise RuntimeError("OANDA returned no prices")
    with _SNAP_LOCK:
        _SNAP.update({"at": now, "items": items})
    return {k: FEED.public(v) for k, v in items.items()}


# ------------------------------------------------------------------ HTTP
class Handler(core.Handler):
    def _send_json(self, status, payload, origin):
        self._send(status, payload, origin, {"Access-Control-Allow-Private-Network": "true"})

    def _client_ip(self):
        if TRUST_PROXY:
            xff = self.headers.get("X-Forwarded-For", "")
            first = xff.split(",")[0].strip() if xff else ""
            if first:
                return first[:64]
        return self.client_address[0]

    def _guard(self):
        host = (self.headers.get("Host") or "").lower()
        if host not in core.ALLOWED_HOSTS:
            self._send(403, {"error": "forbidden host"})
            return False, None
        origin = self.headers.get("Origin")
        if origin is not None and origin not in core.ALLOWED_ORIGINS:
            self._send(403, {"error": "origin not allowed"})
            return False, None
        now = time.time()
        with _GLOBAL_LOCK:
            while _GLOBAL_HITS and now - _GLOBAL_HITS[0] > 60:
                _GLOBAL_HITS.popleft()
            busy = len(_GLOBAL_HITS) >= GLOBAL_LIMIT
            if not busy:
                _GLOBAL_HITS.append(now)
        if busy:
            self._send(429, {"error": "server busy"}, origin, {"Retry-After": "30"})
            return False, None
        if core.rate_limited(self._client_ip()):
            self._send(429, {"error": "too many requests"}, origin, {"Retry-After": str(core.RATE_WINDOW)})
            return False, None
        return True, origin

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/health":
            ok, origin = self._guard()
            if not ok:
                return
            age = round(time.time() - FEED.last_msg, 1) if FEED.last_msg else None
            self._send_json(200, {"ok": True, "adapter": "oanda-forex", "env": ENV,
                                  "token_configured": bool(TOKEN), "account_configured": bool(ACCOUNT),
                                  "account_source": ACCOUNT_SOURCE, "accounts_found": ACCOUNTS_FOUND,
                                  "config_problem": config_problem(),
                                  "stream_connected": any(FEED.connected.values()),
                                  "stream_last_message_age_seconds": age,
                                  "stream_last_error": FEED.last_error or None,
                                  "market_state": forex_market_state(), "trust_proxy": TRUST_PROXY,
                                  "stream_clients": len(FEED.clients), "bars_cached": len(_BARS_CACHE),
                                  "symbols_count": len(ALLOWED_SYMBOLS), "symbols": sorted(ALLOWED_SYMBOLS),
                                  "intervals": sorted(INTERVAL_MAP)}, origin)
            return
        if path not in ("/api/forex/bars", "/api/forex/quote", "/api/forex/stream", "/api/forex/snapshot", "/api/ticker"):
            return super().do_GET()
        ok, origin = self._guard()
        if not ok:
            return
        if path == "/api/ticker":
            try:
                payload = core.build_ticker()
                items = payload.setdefault("items", {})
                notes = payload.setdefault("notes", {})
                for pair, label in (("EURUSD", "EUR/USD"), ("GBPUSD", "GBP/USD")):
                    q = FEED.get_latest(pair)
                    if q and q["quoteAgeSeconds"] <= 90:
                        items[label] = {"price": q["mid"], "source": "OANDA live midpoint", "as_of": q["timestamp"]}
                        notes[label] = "سعر منتصف مباشر من OANDA؛ وقت الرصد مرفق مع السعر"
                self._send_json(200, payload, origin)
            except Exception as exc:
                self._send_json(502, {"error": "ticker_unavailable", "message": str(exc)}, origin)
            return
        if not TOKEN or not ACCOUNT:
            self._send_json(503, {"error": "oanda_not_configured", "message": "Set OANDA_API_TOKEN and OANDA_ACCOUNT_ID on the server."}, origin)
            return
        FEED.start()
        params = parse_qs(urlparse(self.path).query)
        if path == "/api/forex/snapshot":
            try:
                self._send_json(200, {"items": snapshot()}, origin)
            except Exception as exc:
                self._send_json(502, {"error": "forex_snapshot_unavailable", "message": str(exc)}, origin)
            return
        if path == "/api/forex/stream":
            raw = params.get("symbols", [""])[0] or params.get("symbol", [""])[0] or ""
            wanted = []
            for s in raw.replace(" ", "").upper().split(","):
                if s in ALLOWED_SYMBOLS and s not in wanted:
                    wanted.append(s)
            if not wanted:
                self._send_json(400, {"error": "unsupported forex symbol"}, origin)
                return
            self._stream(wanted, origin)
            return
        symbol = (params.get("symbol", [""])[0] or "").upper()
        if symbol not in ALLOWED_SYMBOLS:
            self._send_json(400, {"error": "unsupported forex symbol"}, origin)
            return
        if path == "/api/forex/bars":
            interval = (params.get("interval", ["1m"])[0] or "1m").lower()
            if interval not in INTERVAL_MAP:
                self._send_json(400, {"error": "unsupported interval"}, origin)
                return
            try:
                limit = min(1000, max(50, int(params.get("limit", ["250"])[0])))
                self._send_json(200, _fetch_bars_cached(symbol, interval, limit), origin)
            except Exception as exc:
                sys.stderr.write("[OANDA bars] %s: %s\n" % (type(exc).__name__, exc))
                self._send_json(502, {"error": "forex_history_unavailable", "message": str(exc)}, origin)
            return
        if path == "/api/forex/quote":
            cached = FEED.get_latest(symbol)
            if cached and cached["quoteAgeSeconds"] <= 30:
                self._send_json(200, cached, origin)
                return
            try:
                got = _rest_prices([symbol]).get(symbol)
                if not got:
                    raise RuntimeError("no price")
                self._send_json(200, FEED.public(got), origin)
            except Exception as exc:
                self._send_json(502, {"error": "forex_quote_unavailable", "message": str(exc)}, origin)
            return

    def _stream(self, symbols, origin):
        """Server-Sent Events: the browser receives only public normalized quotes, never the token."""
        cid, q = FEED.add_client(symbols)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-transform")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        if origin:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
        self.end_headers()
        try:
            self.wfile.write(b": NEXFX OANDA Forex stream\n\n")
            self.wfile.flush()
            while True:
                try:
                    event = q.get(timeout=15)
                    payload = json.dumps(FEED.public(event), separators=(",", ":"))
                    self.wfile.write(("data: " + payload + "\n\n").encode("utf-8"))
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            FEED.remove_client(cid)


def start_services():
    """Load the tradable instruments, then open the shared OANDA stream (runs in the background)."""
    def boot():
        discover_account()
        if load_instruments() == 0 and ACCOUNT_SOURCE == "env":
            if discover_account(force=True, reason="auto (Render value rejected)"):
                load_instruments()
        FEED.start()
    threading.Thread(target=boot, daemon=True).start()


def main():
    server = ThreadingHTTPServer((core.HOST, core.PORT), Handler)
    print("NEXFX AI OANDA relay listening on %s:%s (env=%s, token %s)" % (core.HOST, core.PORT, ENV, "set" if TOKEN else "MISSING"))
    start_services()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
