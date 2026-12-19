#!/usr/bin/env python3
"""NEXFX AI SiftingIO Forex adapter.

Run beside the existing server.py with:
    pip install -r requirements-sifting.txt
    SIFTINGIO_API_KEY=... python server_sifting.py

The existing server.py remains responsible for the existing ticker, crypto and
metals endpoints. This adapter adds only SiftingIO Forex bars and an SSE bridge
for the single shared SiftingIO WebSocket connection.
"""
import gzip
import json
import os
import queue
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from http.server import ThreadingHTTPServer
from collections import deque
try:
    from zoneinfo import ZoneInfo
except Exception:  # very old Python
    ZoneInfo = None

import websocket
import server as core

# Opening the test HTML from file:// sends Origin: null. Keep that OFF in production;
# set NEXFX_ALLOW_NULL_ORIGIN=1 only for local tests.
if os.environ.get("NEXFX_ALLOW_NULL_ORIGIN", "0") == "1":
    core.ALLOWED_ORIGINS.add("null")

SIFTING_REST = "https://api.sifting.io/v1"
SIFTING_WS = "wss://stream.sifting.io/ws/v1"
API_KEY = os.environ.get("SIFTINGIO_API_KEY", "").strip()
ALLOWED_SYMBOLS = {"EURUSD", "GBPUSD", "USDJPY", "USDCHF", "AUDUSD"}
REST_INTERVALS = {"1m", "5m", "15m", "30m", "1h", "1d"}
ALL_INTERVALS = REST_INTERVALS | {"4h"}
# Behind Render's proxy every visitor shares the proxy IP, so the per-IP rate limit would be shared by ALL users.
# Trust X-Forwarded-For (leftmost = original client) when running on Render, and add a global safety cap.
TRUST_PROXY = os.environ.get("NEXFX_TRUST_PROXY", "1" if os.environ.get("RENDER") else "0") == "1"
GLOBAL_LIMIT = int(os.environ.get("NEXFX_GLOBAL_LIMIT", "1500"))  # total requests per minute, all visitors
_GLOBAL_HITS = deque()
_GLOBAL_LOCK = threading.Lock()
try:
    NY = ZoneInfo("America/New_York")
except Exception:  # tz database missing on the host: fall back to a UTC-5 approximation
    NY = None


def forex_market_state(now=None):
    """Spot forex trades Sun 17:00 -> Fri 17:00 New York time. Returns "open" or "closed"."""
    now = now or datetime.now(timezone.utc)
    ny = now.astimezone(NY) if NY else now.astimezone(timezone.utc) - timedelta(hours=5)
    wd = ny.weekday()  # Mon=0 .. Sun=6
    if wd == 5:
        return "closed"
    if wd == 4 and ny.hour >= 17:
        return "closed"
    if wd == 6 and ny.hour < 17:
        return "closed"
    return "open"


INTERVAL_SECONDS = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}


def utc_iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def fetch_sifting_json(path, params=None, timeout=12):
    if not API_KEY:
        raise RuntimeError("SIFTINGIO_API_KEY is not configured on the server")
    url = SIFTING_REST + path
    if params:
        url += "?" + urlencode(params)
    req = Request(url, headers={"X-API-Key": API_KEY, "Accept": "application/json", "Accept-Encoding": "gzip", "User-Agent": "NEXFX-AI/1.0"})
    try:
        with urlopen(req, timeout=timeout) as response:
            raw = response.read(4_000_001)
            encoding = response.headers.get("Content-Encoding", "").lower()
    except HTTPError as exc:
        raw = exc.read(64_001)
        try:
            detail = raw.decode("utf-8", "replace")
            try:
                body = json.loads(detail)
                detail = body.get("message") or body.get("error") or detail
            except Exception:
                pass
        except Exception:
            detail = "provider returned an unreadable error body"
        raise RuntimeError("SiftingIO HTTP %s: %s" % (exc.code, str(detail)[:1000])) from exc
    except URLError as exc:
        raise RuntimeError("SiftingIO connection failed: %s" % exc.reason) from exc
    if len(raw) > 4_000_000:
        raise ValueError("SiftingIO compressed response too large")
    if encoding == "gzip":
        raw = gzip.decompress(raw)
    if len(raw) > 4_000_000:
        raise ValueError("SiftingIO decompressed response too large")
    return json.loads(raw.decode("utf-8"))


class ForexFeed:
    """One upstream socket, two ticker symbols plus up to three chart symbols."""
    def __init__(self):
        self.lock = threading.RLock()
        self.clients = {}  # client id -> (symbol, queue)
        self.latest = {}
        self.desired = {"EURUSD", "GBPUSD"}
        self.thread = None
        self.stop_event = threading.Event()
        self.next_client_id = 0

    def start(self):
        if self.thread and self.thread.is_alive():
            return
        self.thread = threading.Thread(target=self._run, name="siftingio-forex-ws", daemon=True)
        self.thread.start()

    def _rebuild_desired(self):
        charts = set()
        for symbols, _q in self.clients.values():
            charts |= set(symbols)
        wanted = {"EURUSD", "GBPUSD"} | charts
        if len(wanted) > 5:
            return False
        self.desired = wanted
        return True

    def add_client(self, symbols):
        """symbols: one symbol (str) or an iterable of symbols for ONE shared browser connection."""
        symbols = frozenset([symbols] if isinstance(symbols, str) else symbols)
        with self.lock:
            self.next_client_id += 1
            client_id = self.next_client_id
            q = queue.Queue(maxsize=200)
            self.clients[client_id] = (symbols, q)
            ok = self._rebuild_desired()
            if not ok:
                del self.clients[client_id]
                self._rebuild_desired()
                return None, None
            for sym in sorted(symbols):
                cached = self.latest.get(sym)
                if cached:
                    try: q.put_nowait(cached)
                    except queue.Full: pass
            return client_id, q

    def remove_client(self, client_id):
        with self.lock:
            self.clients.pop(client_id, None)
            self._rebuild_desired()

    def get_latest(self, symbol):
        with self.lock:
            return self.latest.get(symbol)

    def _publish(self, msg):
        symbol = str(msg.get("s", "")).upper()
        if symbol not in ALLOWED_SYMBOLS:
            return
        try:
            bid, ask, stamp = float(msg["b"]), float(msg["a"]), int(msg["t"])
            if not (0 < bid <= ask and stamp > 0):
                return
        except (KeyError, TypeError, ValueError):
            return
        event = {"symbol": symbol, "bid": bid, "ask": ask, "mid": (bid + ask) / 2,
                 "timestamp": utc_iso(stamp), "quoteAgeSeconds": max(0, (time.time() * 1000 - stamp) / 1000),
                 "marketState": forex_market_state(), "source": "SiftingIO"}
        with self.lock:
            self.latest[symbol] = event
            targets = [q for s, q in self.clients.values() if symbol in s]
        for q in targets:
            try: q.put_nowait(event)
            except queue.Full:
                try: q.get_nowait(); q.put_nowait(event)
                except queue.Empty: pass

    def _run(self):
        while not self.stop_event.is_set():
            ws = None
            try:
                if not API_KEY:
                    time.sleep(3)
                    continue
                ws = websocket.create_connection(SIFTING_WS, timeout=8, enable_multithread=True)
                ws.send(json.dumps({"op": "auth", "key": API_KEY}))
                ack = json.loads(ws.recv())
                if ack.get("f") == "error" or ack.get("op") != "auth":
                    raise RuntimeError("SiftingIO WebSocket authentication failed: " + str(ack))
                subscribed = set()
                last_ping = time.monotonic()
                while not self.stop_event.is_set():
                    with self.lock:
                        wanted = set(self.desired)
                    add, remove = wanted - subscribed, subscribed - wanted
                    if remove:
                        ws.send(json.dumps({"op": "unsubscribe", "product": "fx", "symbols": sorted(remove)}))
                        subscribed -= remove
                    if add:
                        ws.send(json.dumps({"op": "subscribe", "product": "fx", "symbols": sorted(add)}))
                        subscribed |= add
                    if time.monotonic() - last_ping >= 30:
                        ws.send(json.dumps({"op": "ping"}))
                        last_ping = time.monotonic()
                    ws.settimeout(1)
                    try:
                        raw = ws.recv()
                        if raw:
                            msg = json.loads(raw)
                            if msg.get("f") == "tick" and msg.get("class") == "fx":
                                self._publish(msg)
                            elif msg.get("f") == "error":
                                sys.stderr.write("[SiftingIO WS] " + json.dumps(msg) + "\n")
                    except websocket.WebSocketTimeoutException:
                        continue
            except Exception as exc:
                sys.stderr.write("[SiftingIO WS] reconnect: %s: %s\n" % (type(exc).__name__, exc))
                time.sleep(2)
            finally:
                if ws:
                    try: ws.close()
                    except Exception: pass


FEED = ForexFeed()
_SNAPSHOT_LOCK = threading.Lock()
_SNAPSHOT_CACHE = {"at": 0.0, "items": {}}
WATCHLIST_SYMBOLS = ["EURUSD", "GBPUSD", "USDJPY", "USDCHF", "AUDUSD"]


def _fetch_watchlist_snapshot():
    now = time.time()
    with _SNAPSHOT_LOCK:
        if now - _SNAPSHOT_CACHE["at"] < 300 and _SNAPSHOT_CACHE["items"]:
            return _SNAPSHOT_CACHE["items"]
    payload = fetch_sifting_json("/snapshot/forex", {"symbols": ",".join(WATCHLIST_SYMBOLS)})
    rows = payload.get("data", payload.get("items", []))
    if isinstance(rows, dict):
        rows = list(rows.values())
    items = {}
    if isinstance(rows, list):
        for row in rows:
            try:
                symbol = str(row.get("s") or row.get("symbol") or "").upper()
                bid, ask, stamp = float(row["b"]), float(row["a"]), int(row["t"])
                if symbol in WATCHLIST_SYMBOLS and 0 < bid <= ask and stamp > 0:
                    items[symbol] = {"symbol": symbol, "bid": bid, "ask": ask, "mid": (bid + ask) / 2,
                                     "timestamp": utc_iso(stamp), "quoteAgeSeconds": max(0, (now*1000-stamp)/1000),
                                     "marketState": forex_market_state(), "source": "SiftingIO snapshot"}
            except (AttributeError, KeyError, TypeError, ValueError):
                continue
    if not items:
        raise RuntimeError("SiftingIO returned no valid forex watchlist quotes")
    with _SNAPSHOT_LOCK:
        _SNAPSHOT_CACHE.update({"at": now, "items": items})
    return items


def _fetch_bars(symbol, interval, target):
    """Fetch provider OHLC bars; aggregate genuine 1h bars only for 4h."""
    # SiftingIO serves 1d bars natively; only 4h is aggregated from real 1h bars.
    source_interval = interval if interval in REST_INTERVALS else "1h"
    source_seconds = INTERVAL_SECONDS[source_interval]
    target_seconds = INTERVAL_SECONDS[interval]
    now = datetime.now(timezone.utc)
    lookback_seconds = source_seconds * (target * (target_seconds // source_seconds) + 20)
    start = (now - timedelta(seconds=lookback_seconds)).date().isoformat()
    end = (now + timedelta(days=1)).date().isoformat()
    # Forex history requires gzip and supports descending order. Request only the
    # newest page needed for the chart instead of walking from the start of the day.
    params = {"start": start, "end": end, "interval": source_interval,
              "limit": min(2000, max(50, target + 20)), "order": "desc"}
    raw_bars = []
    cursor = None
    for _ in range(8):
        page_params = dict(params)
        if cursor:
            page_params["cursor"] = cursor
        payload = fetch_sifting_json(f"/hist/forex/{symbol}/bars", page_params)
        batch = payload.get("data")
        if not isinstance(batch, list):
            raise ValueError("SiftingIO returned an unexpected OHLC response")
        raw_bars.extend(batch)
        cursor = (payload.get("meta") or {}).get("next_cursor")
        if not cursor:
            break
    clean = []
    for bar in raw_bars:
        try:
            t = int(bar["t"])
            o, h, l, c = float(bar["o"]), float(bar["h"]), float(bar["l"]), float(bar["c"])
            if t > 0 and min(o, h, l, c) > 0 and h >= max(o, c, l) and l <= min(o, c):
                clean.append({"t": t, "o": o, "h": h, "l": l, "c": c})
        except (KeyError, TypeError, ValueError):
            continue
    clean.sort(key=lambda x: x["t"])
    dedup = {b["t"]: b for b in clean}
    clean = list(dedup.values())
    if interval in REST_INTERVALS:
        result = clean[-target:]
    else:
        grouped = {}
        for bar in clean:
            bucket = (bar["t"] // (target_seconds * 1000)) * (target_seconds * 1000)
            if bucket not in grouped:
                grouped[bucket] = {"t": bucket, "o": bar["o"], "h": bar["h"], "l": bar["l"], "c": bar["c"]}
            else:
                g = grouped[bucket]
                g["h"] = max(g["h"], bar["h"])
                g["l"] = min(g["l"], bar["l"])
                g["c"] = bar["c"]
        result = sorted(grouped.values(), key=lambda x: x["t"])[-target:]
    now_ms = int(time.time() * 1000)
    out = []
    for b in result:
        sec = b["t"] // 1000
        out.append({"openTime": sec, "time": sec, "open": b["o"], "high": b["h"], "low": b["l"], "close": b["c"],
                    "volume": 0, "isOpen": (b["t"] + target_seconds * 1000 > now_ms)})
    if len(out) < 2:
        raise RuntimeError("SiftingIO did not return enough real bars for this pair and interval")
    gaps = _gap_stats(out, target_seconds) if interval in ("1m", "5m", "15m", "30m", "1h") else None
    return {"symbol": symbol, "interval": interval, "bars": out, "source": "SiftingIO historical OHLC", "asOf": utc_iso(now_ms), "gaps": gaps}


def _gap_stats(bars, step):
    """Count bars missing inside the trading session (gaps longer than 4h are weekends/closures and are ignored)."""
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


_BARS_CACHE = {}
_BARS_LOCK = threading.Lock()
_BARS_INFLIGHT = {}
BARS_TTL = {"1m": 15, "5m": 30, "15m": 60, "30m": 90, "1h": 120, "4h": 300, "1d": 600}
BARS_STALE_OK = 900  # serve an older copy for up to 15 min if SiftingIO fails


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
    """One upstream request per (pair, interval) per TTL, shared by ALL visitors (protects the free 10k/month quota)."""
    key = (symbol, interval, target)
    ttl = BARS_TTL.get(interval, 60)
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
            if len(_BARS_CACHE) > 120:
                oldest = min(_BARS_CACHE, key=lambda k: _BARS_CACHE[k][0])
                _BARS_CACHE.pop(oldest, None)
        return dict(data, cached=False, stale=False, cacheAgeSeconds=0)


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
            self._send_json(200, {"ok": True, "adapter": "siftingio-forex",
                                  "api_key_configured": bool(API_KEY),
                                  "websocket_thread_alive": bool(FEED.thread and FEED.thread.is_alive()),
                                  "market_state": forex_market_state(),
                                  "trust_proxy": TRUST_PROXY,
                                  "stream_clients": len(FEED.clients),
                                  "bars_cached": len(_BARS_CACHE),
                                  "symbols": sorted(ALLOWED_SYMBOLS),
                                  "intervals": sorted(ALL_INTERVALS)}, origin)
            return
        if path not in ("/api/forex/bars", "/api/forex/quote", "/api/forex/stream", "/api/forex/snapshot", "/api/ticker"):
            return super().do_GET()
        ok, origin = self._guard()
        if not ok:
            return
        params = parse_qs(urlparse(self.path).query)
        if path == "/api/ticker":
            try:
                payload = core.build_ticker()
                items = payload.get("items", {})
                notes = payload.setdefault("notes", {})
                for pair, label in (("EURUSD", "EUR/USD"), ("GBPUSD", "GBP/USD")):
                    quote = FEED.get_latest(pair)
                    if quote and quote.get("quoteAgeSeconds", 999999) <= 90:
                        items[label] = {"price": quote["mid"], "source": "SiftingIO live midpoint", "as_of": quote["timestamp"]}
                        notes[label] = "سعر منتصف مباشر من بث SiftingIO؛ وقت الرصد مرفق مع السعر"
                self._send_json(200, payload, origin)
            except Exception as exc:
                self._send_json(502, {"error": "ticker_unavailable", "message": str(exc)}, origin)
            return
        if path == "/api/forex/snapshot":
            try:
                self._send_json(200, {"items": _fetch_watchlist_snapshot()}, origin)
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
            if interval not in ALL_INTERVALS:
                self._send_json(400, {"error": "unsupported interval"}, origin)
                return
            try:
                limit = min(500, max(50, int(params.get("limit", ["250"])[0])))
                self._send_json(200, _fetch_bars_cached(symbol, interval, limit), origin)
            except Exception as exc:
                sys.stderr.write("[SiftingIO bars] %s: %s\n" % (type(exc).__name__, exc))
                self._send_json(502, {"error": "forex_history_unavailable", "message": str(exc)}, origin)
            return
        if path == "/api/forex/quote":
            cached = FEED.get_latest(symbol)
            if cached and cached["quoteAgeSeconds"] <= 90:
                self._send_json(200, cached, origin)
                return
            try:
                q = fetch_sifting_json(f"/last/quote/forex/{symbol}")
                bid, ask, stamp = float(q["b"]), float(q["a"]), int(q["t"])
                self._send_json(200, {"symbol": symbol, "bid": bid, "ask": ask, "mid": (bid + ask) / 2,
                                      "timestamp": utc_iso(stamp), "quoteAgeSeconds": max(0, (time.time()*1000-stamp)/1000),
                                      "marketState": forex_market_state(), "source": "SiftingIO"}, origin)
            except Exception as exc:
                self._send_json(502, {"error": "forex_quote_unavailable", "message": str(exc)}, origin)
            return

    def _stream(self, symbols, origin):
        """Server-Sent Events: the browser receives only public normalized quotes, never the API key."""
        client_id, client_queue = FEED.add_client(symbols)
        if client_id is None:
            self._send_json(429, {"error": "free_tier_symbol_limit", "message": "The SiftingIO free tier allows five concurrent forex symbols."}, origin)
            return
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
            self.wfile.write(b": NEXFX SiftingIO Forex stream\n\n")
            self.wfile.flush()
            while True:
                try:
                    event = client_queue.get(timeout=15)
                    event = dict(event, marketState=forex_market_state())
                    payload = json.dumps(event, separators=(",", ":"))
                    self.wfile.write(("data: " + payload + "\n\n").encode("utf-8"))
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            FEED.remove_client(client_id)

    def do_OPTIONS(self):
        return super().do_OPTIONS()


def main():
    FEED.start()
    server = ThreadingHTTPServer((core.HOST, core.PORT), Handler)
    print(f"NEXFX AI SiftingIO adapter listening on {core.HOST}:{core.PORT}")
    server.serve_forever()


if __name__ == "__main__":
    main()
