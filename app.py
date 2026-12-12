import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

import model
import scanner

load_dotenv()
BASE = Path(__file__).parent
STATIC_DIR = BASE / "static"
DATA_DIR = BASE / "data"
STATE_FILE = DATA_DIR / "model_state.json"

BYBIT = "https://api.bybit.com"
INTERVALS = {"1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30", "1h": "60", "4h": "240"}
INTERVAL_MS = {"1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000, "4h": 14_400_000}

EVAL_EVERY_SEC = int(os.getenv("EVAL_EVERY_SEC", "1200"))
HISTORY_CANDLES = int(os.getenv("HISTORY_CANDLES", "5000"))
HISTORY_5M = int(os.getenv("HISTORY_5M", "9000"))      # ~31 days of 5m candles for the scanner
SCAN_FILE = DATA_DIR / "scanner_state.json"

STATES = {h: model.new_state(h) for h in model.HORIZONS}
_cache = {}

def _load_state():
    try:
        saved = json.loads(STATE_FILE.read_text())
        for h in model.HORIZONS:
            if str(h) in saved:
                STATES[h].update(saved[str(h)])
    except Exception:
        pass

def _save_state():
    try:
        DATA_DIR.mkdir(exist_ok=True)
        STATE_FILE.write_text(json.dumps({str(h): s for h, s in STATES.items()}))
    except Exception:
        pass

def _row_to_candle(row, step_ms):
    return {
        "time": int(int(row[0]) // 1000), "open": float(row[1]), "high": float(row[2]),
        "low": float(row[3]), "close": float(row[4]), "volume": float(row[5]),
        "closeTime": int(row[0]) + step_ms - 1, "quoteVolume": float(row[6]), "trades": None,
    }

RATE_MARKERS = ("too many visits", "rate limit", "access too frequent")


async def bybit_get(client, path, params):
    """GET with retry + backoff when Bybit rate-limits the (shared) server IP."""
    delay = 1.5
    for attempt in range(4):
        try:
            r = await client.get(f"{BYBIT}{path}", params=params)
            if r.status_code in (403, 429):
                raise RuntimeError("rate-limited (HTTP %d)" % r.status_code)
            r.raise_for_status()
            payload = r.json()
            if payload.get("retCode") != 0:
                msg = str(payload.get("retMsg", "unknown error"))
                if any(m in msg.lower() for m in RATE_MARKERS) or payload.get("retCode") in (10006, 10018):
                    raise RuntimeError(msg)
                raise HTTPException(502, f"Bybit error: {msg}")
            return payload.get("result", {})
        except HTTPException:
            raise
        except Exception as exc:
            if attempt == 3:
                raise HTTPException(502, f"Bybit error: {exc}") from exc
            await asyncio.sleep(delay)
            delay *= 2


async def fetch_1m(total, ttl=0):
    key = ("1m", total)
    hit = _cache.get(key)
    if hit and ttl and time.time() - hit[0] < ttl:
        return hit[1]
    out, end = [], None
    async with httpx.AsyncClient(timeout=20) as client:
        while len(out) < total:
            params = {"category": "linear", "symbol": "BTCUSDT", "interval": "1", "limit": min(1000, total - len(out))}
            if end is not None:
                params["end"] = end
            res = await bybit_get(client, "/v5/market/kline", params)
            rows = res.get("list", [])
            if not rows:
                break
            page = sorted((_row_to_candle(r, 60_000) for r in rows), key=lambda c: c["time"])
            out = page + out
            end = page[0]["time"] * 1000 - 1
            if len(rows) < 2:
                break
    seen, uniq = set(), []
    for c in out:
        if c["time"] not in seen:
            seen.add(c["time"])
            uniq.append(c)
    uniq.sort(key=lambda c: c["time"])
    _cache[key] = (time.time(), uniq)
    return uniq

H5 = {"c": [], "t": 0.0, "src": None, "probe": 0.0}
H5_LOCK = asyncio.Lock()
OKX = "https://www.okx.com"
BINANCE = "https://fapi.binance.com"
CMC_KEY = os.getenv("CMC_API_KEY", "")
PRIMARY = "bybit"


async def _get_json(client, url, params=None, headers=None):
    r = await client.get(url, params=params, headers=headers)
    if r.status_code >= 400:
        raise RuntimeError(f"HTTP {r.status_code} from {url.split('/')[2]}")
    return r.json()


async def pull_bybit(client, limit, before_ms=None):
    params = {"category": "linear", "symbol": "BTCUSDT", "interval": "5", "limit": min(limit, 1000)}
    if before_ms is not None:
        params["end"] = before_ms - 1
    res = await bybit_get(client, "/v5/market/kline", params)
    return sorted((_row_to_candle(r, 300_000) for r in res.get("list", [])), key=lambda c: c["time"])


async def pull_okx(client, limit, before_ms=None):
    params = {"instId": "BTC-USDT-SWAP", "bar": "5m", "limit": min(limit, 100)}
    if before_ms is not None:
        params["after"] = before_ms           # records strictly older than this
    js = await _get_json(client, f"{OKX}/api/v5/market/history-candles", params)
    if js.get("code") != "0":
        raise RuntimeError("OKX: " + str(js.get("msg")))
    return sorted(({
        "time": int(int(r[0]) // 1000), "open": float(r[1]), "high": float(r[2]), "low": float(r[3]),
        "close": float(r[4]), "volume": float(r[5]), "closeTime": int(r[0]) + 299_999,
        "quoteVolume": float(r[7]) if len(r) > 7 else 0.0, "trades": None,
    } for r in js.get("data", []) if len(r) < 9 or r[8] == "1"), key=lambda c: c["time"])


async def pull_binance(client, limit, before_ms=None):
    params = {"symbol": "BTCUSDT", "interval": "5m", "limit": min(limit, 1000)}
    if before_ms is not None:
        params["endTime"] = before_ms - 1
    rows = await _get_json(client, f"{BINANCE}/fapi/v1/klines", params)
    return [{
        "time": int(int(r[0]) // 1000), "open": float(r[1]), "high": float(r[2]), "low": float(r[3]),
        "close": float(r[4]), "volume": float(r[5]), "closeTime": int(r[6]),
        "quoteVolume": float(r[7]), "trades": int(r[8]),
    } for r in rows]


PULLERS = {"bybit": (pull_bybit, 1000, 0.4), "okx": (pull_okx, 100, 0.15), "binance": (pull_binance, 1000, 0.3)}


async def _load_from(src, total, have, now):
    pull, page_size, pause = PULLERS[src]
    async with httpx.AsyncClient(timeout=20) as client:
        last = have[-1]["time"] if have else 0
        if have and H5["src"] == src and now - last < 150 * 300:          # same source, small gap
            fresh = await pull(client, 20)
            merged = {c["time"]: c for c in have}
            merged.update({c["time"]: c for c in fresh})
            return sorted(merged.values(), key=lambda c: c["time"])
        out, before = [], None                                              # full load from this source
        while len(out) < total:
            page = await pull(client, min(page_size, total - len(out)), before)
            if not page:
                break
            out = page + out
            before = page[0]["time"] * 1000
            await asyncio.sleep(pause)
            if len(page) < 2:
                break
        if len(out) < 500:
            raise RuntimeError(f"{src}: too little data ({len(out)})")
        return out


async def fetch_5m(total, ttl=0):
    """5m history with automatic fallback Bybit -> OKX -> Binance. One full load, then tiny incremental calls."""
    async with H5_LOCK:
        now = time.time()
        if H5["c"] and ttl and now - H5["t"] < ttl:
            return H5["c"]
        order = [PRIMARY] + [k for k in PULLERS if k != PRIMARY]
        cur = H5["src"]
        if cur and cur != PRIMARY and now - H5["probe"] < 900:               # stay on the working fallback for a while
            order = [cur] + [k for k in order if k != cur]
        elif cur and cur != PRIMARY:
            H5["probe"] = now                                                # periodically retry the primary
        errors = []
        for src in order:
            try:
                out = await _load_from(src, total, H5["c"], now)
                H5["c"], H5["t"] = out[-total:], now
                if H5["src"] != src:
                    print(f"data source: {H5['src']} -> {src}")
                H5["src"] = src
                if src != PRIMARY and not H5["probe"]:
                    H5["probe"] = now
                return H5["c"]
            except Exception as exc:
                errors.append(f"{src}: {exc}")
        if H5["c"]:
            print("fetch_5m: all sources failed, using cached history:", errors)
            H5["t"] = now - max(0, ttl - 20)
            return H5["c"]
        raise HTTPException(502, "كل مصادر البيانات فشلت: " + " | ".join(errors))


async def get_price():
    """Live price with fallback: Bybit -> OKX -> Binance -> CoinMarketCap (optional key)."""
    errs = []
    async with httpx.AsyncClient(timeout=8) as client:
        for name, fn in (
            ("bybit", lambda: bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})),
            ("okx", lambda: _get_json(client, f"{OKX}/api/v5/market/ticker", {"instId": "BTC-USDT-SWAP"})),
            ("binance", lambda: _get_json(client, f"{BINANCE}/fapi/v1/ticker/price", {"symbol": "BTCUSDT"})),
        ):
            try:
                r = await fn()
                if name == "bybit":
                    return float(r["list"][0]["lastPrice"]), name
                if name == "okx":
                    return float(r["data"][0]["last"]), name
                return float(r["price"]), name
            except Exception as exc:
                errs.append(f"{name}: {exc}")
        if CMC_KEY:
            try:
                r = await _get_json(client, "https://pro-api.coinmarketcap.com/v2/cryptocurrency/quotes/latest",
                                    {"symbol": "BTC", "convert": "USD"}, {"X-CMC_PRO_API_KEY": CMC_KEY})
                return float(r["data"]["BTC"][0]["quote"]["USD"]["price"]), "coinmarketcap"
            except Exception as exc:
                errs.append(f"cmc: {exc}")
    raise HTTPException(502, "لا مصدر سعر متاح: " + " | ".join(errs))


def closed_5m(candles):
    now = time.time()
    return [c for c in candles if c["time"] + 300 <= now]

def closed_only(candles):
    now = time.time()
    return [c for c in candles if c["time"] + 60 <= now]

async def evaluation_loop():
    await asyncio.sleep(3)
    while True:
        try:
            candles = closed_only(await fetch_1m(HISTORY_CANDLES))
            for h in model.HORIZONS:
                await asyncio.to_thread(model.evaluate_horizon, candles, h, STATES[h])
            _save_state()
        except Exception as exc:
            print("evaluation_loop error:", exc)
        await asyncio.sleep(EVAL_EVERY_SEC)

async def live_loop():
    pending = []
    last_made = {h: 0 for h in model.HORIZONS}
    await asyncio.sleep(10)
    while True:
        try:
            candles = closed_only(await fetch_1m(400))
            if len(candles) > 120:
                by_time = {c["time"]: c for c in candles}
                last = candles[-1]
                close_ts = last["time"] + 60
                
                for h in model.HORIZONS:
                    if close_ts - last_made[h] >= h * 60:
                        fc = model.forecast(candles, h, STATES[h])
                        direction = fc.get("direction", 0)
                        if direction == 0:
                            direction = 1 if candles[-1]["close"] > candles[-10]["close"] else -1
                        
                        last_made[h] = close_ts
                        pending.append({"h": h, "made": close_ts, "entry": last["close"], "dir": direction})
                
                still = []
                for p in pending:
                    due_open = p["made"] + p["h"] * 60 - 60
                    if due_open in by_time:
                        res = by_time[due_open]["close"]
                        hit = (res - p["entry"]) * p["dir"] > 0
                        lv = STATES[p["h"]]["live"]
                        lv["total"] += 1
                        lv["hits"] += 1 if hit else 0
                        gross = p["dir"] * (res / p["entry"] - 1) * 100
                        lv["recent"].insert(0, {
                            "t": p["made"], "dir": p["dir"], "entry": p["entry"], "result": res, "hit": hit,
                            "gross_pct": round(gross, 4), "net_pct": round(gross - 0.11, 4),
                        })
                        del lv["recent"][10:]
                    elif due_open > last["time"]:
                        still.append(p)
                pending = still
                _save_state()
        except Exception as exc:
            print("live_loop error:", exc)
        await asyncio.sleep(30)

@asynccontextmanager
async def lifespan(app):
    _load_state()
    await load_ledger()
    tasks = [asyncio.create_task(scan_loop())]
    if os.getenv("ENABLE_LEGACY_MODEL", "0") == "1":      # old 1m forecast loops: unused by the UI, heavy on API limits
        tasks += [asyncio.create_task(evaluation_loop()), asyncio.create_task(live_loop())]
    yield
    for t in tasks:
        t.cancel()

app = FastAPI(title="Bitcoin Futures Lab", version="2.0.0", lifespan=lifespan)
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

@app.get("/")
def home():
    for candidate in (STATIC_DIR / "index.html", BASE / "index.html"):
        if candidate.is_file():
            return FileResponse(candidate)
    raise HTTPException(404, "index.html not found")

@app.get("/api/health")
def health():
    return {"ok": True, "symbol": "BTCUSDT", "mode": "research-only", "data_source": H5["src"]}

@app.get("/api/klines")
async def klines(interval: str = Query("1m"), limit: int = Query(1000, ge=50, le=1000)):
    params = {"category": "linear", "symbol": "BTCUSDT", "interval": INTERVALS[interval], "limit": limit}
    async with httpx.AsyncClient(timeout=15) as client:
        res = await bybit_get(client, "/v5/market/kline", params)
    result = [_row_to_candle(r, INTERVAL_MS[interval]) for r in res.get("list", [])]
    result.sort(key=lambda c: c["time"])
    return result

@app.get("/api/ticker")
async def ticker():
    price, src = await get_price()
    return {"symbol": "BTCUSDT", "price": price, "source": src}

@app.get("/api/derivatives")
async def derivatives():
    out = {}
    async with httpx.AsyncClient(timeout=12) as client:
        t_task = bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
        lr_task = bybit_get(client, "/v5/market/account-ratio", {"category": "linear", "symbol": "BTCUSDT", "period": "15min", "limit": 1})
        t, lr = await asyncio.gather(t_task, lr_task, return_exceptions=True)
    
    if not isinstance(t, Exception) and t.get("list"):
        r = t["list"][0]
        out.update({
            "funding_rate_pct": round(float(r.get("fundingRate", 0)) * 100, 4),
            "change_24h_pct": round(float(r.get("price24hPcnt", 0)) * 100, 3),
        })
    if not isinstance(lr, Exception) and lr.get("list"):
        r = lr["list"][0]
        out["long_ratio"] = float(r.get("buyRatio", 0.5))
    return out

async def _get_orderbook_imbalance() -> float:
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            res = await bybit_get(client, "/v5/market/orderbook", {"category": "linear", "symbol": "BTCUSDT", "limit": 50})
        bids, asks = res.get("b", []), res.get("a", [])
        if not bids or not asks: return 0
        bid_vol = sum(float(b[1]) for b in bids[:10])
        ask_vol = sum(float(a[1]) for a in asks[:10])
        return round((bid_vol - ask_vol) / (bid_vol + ask_vol), 3) if (bid_vol + ask_vol) else 0
    except Exception:
        return 0

@app.get("/api/forecast")
async def forecast(horizon: int = Query(15)):
    candles = closed_only(await fetch_1m(400, ttl=10))
    if len(candles) < 120: raise HTTPException(503, "Not enough candles")
    return model.forecast(candles, horizon, STATES[horizon])

@app.get("/api/model")
def model_status():
    return {str(h): {k: s[k] for k in ("params", "status", "metrics", "updated", "events", "approvals", "live")} for h, s in STATES.items()}

# ==========================================
# Scanner: validated high-profit setups (see scanner.py)
# ==========================================
SCAN_ACCEPT = {}          # (lev, profit) -> {"t": ts, "accepted": [...], "diag": {...}}
LEDGER = []               # newest first; every trade the scanner issued
WATCH = {(25, 30)}        # (lev, profit) combos the background loop keeps checking
SCAN_LOCK = asyncio.Lock()


KV_URL = os.getenv("UPSTASH_REDIS_REST_URL", "").rstrip("/")
KV_TOKEN = os.getenv("UPSTASH_REDIS_REST_TOKEN", "")
KV_KEY = "btc_scanner_ledger_v1"
_last_saved = {"h": None}


async def _kv(cmd):
    async with httpx.AsyncClient(timeout=10) as client:
        r = await client.post(KV_URL, headers={"Authorization": f"Bearer {KV_TOKEN}"}, json=cmd)
        r.raise_for_status()
        return r.json().get("result")


async def load_ledger():
    """Permanent ledger: Upstash Redis if configured (survives restarts/sleep), else local file."""
    try:
        if KV_URL and KV_TOKEN:
            raw = await _kv(["GET", KV_KEY])
            if raw:
                LEDGER[:] = json.loads(raw)
        else:
            LEDGER[:] = json.loads(SCAN_FILE.read_text()).get("ledger", [])
    except Exception as exc:
        print("load_ledger:", exc)
    _last_saved["h"] = json.dumps(LEDGER, sort_keys=True)


async def save_ledger():
    data = json.dumps(LEDGER[:2000], sort_keys=True)
    if data == _last_saved["h"]:
        return
    try:
        if KV_URL and KV_TOKEN:
            await _kv(["SET", KV_KEY, data])
        else:
            DATA_DIR.mkdir(exist_ok=True)
            SCAN_FILE.write_text(json.dumps({"ledger": LEDGER[:2000]}))
        _last_saved["h"] = data
    except Exception as exc:
        print("save_ledger:", exc)


def ledger_stats():
    done = [x for x in LEDGER if x["status"] != "open" and x.get("pnl") is not None]
    wins = [x for x in done if x["pnl"] > 0]
    return {
        "total": len(LEDGER), "closed": len(done), "open": len(LEDGER) - len(done),
        "wins": len(wins), "win_rate": round(len(wins) / len(done), 4) if done else None,
        "net_per_100": round(sum(x["pnl"] for x in done), 1),
        "persistent": bool(KV_URL and KV_TOKEN),
        "first": LEDGER[-1].get("issued") if LEDGER else None,
    }


async def scan_core(lev: int, profit: int):
    candles = closed_5m(await fetch_5m(HISTORY_5M, ttl=30))
    if len(candles) < 2000:
        raise HTTPException(503, "بيانات 5 دقائق غير كافية بعد")
    b = await asyncio.to_thread(scanner.Bars, candles)
    key = (lev, profit)
    async with SCAN_LOCK:
        cached = SCAN_ACCEPT.get(key)
        if not cached or time.time() - cached["t"] > 3600:
            accepted, diag = await asyncio.to_thread(scanner.scan_history, b, lev, profit)
            cached = SCAN_ACCEPT[key] = {"t": time.time(), "accepted": accepted, "diag": diag}
    accepted = cached["accepted"]
    try:
        price = float((await ticker())["price"])
    except Exception:
        price = b.c[-1]
    trades = scanner.live_signals(b, accepted, lev, price)

    # ledger: log new trades once, then resolve open ones against the candles
    known = {(x["setup_id"], x["bar_time"], x["lev"], x.get("profit")) for x in LEDGER}
    for t in trades:
        t["profit"] = profit
    for t in trades[:1]:      # log only the best trade per signal bar (others are the same idea)
        if (t["setup_id"], t["bar_time"], lev, profit) not in known and not any(
                x["bar_time"] == t["bar_time"] and x["lev"] == lev and x.get("profit") == profit and x["side"] == t["side"] for x in LEDGER):
            LEDGER.insert(0, {**t, "status": "open", "pnl": None, "issued": scanner.now_iso()})
    for idx, row in enumerate(LEDGER):
        if row["status"] == "open":
            done = scanner.resolve_trade(b, row)
            if done:
                LEDGER[idx] = done
    del LEDGER[2000:]
    await save_ledger()

    return {
        "price": price, "lev": lev, "profit": profit,
        "trades": trades,
        "watch": scanner.watch_triggers(b, accepted, lev),
        "setups": [{k: a[k] for k in ("id", "label", "hold_label", "stop_margin_pct", "metrics")} for a in accepted],
        "diag": cached["diag"], "validated_at": int(cached["t"]),
        "atr": round(b.atr[-1], 1), "last_bar": b.t[-1], "data_source": H5["src"],
        "ledger": LEDGER[:10], "ledger_stats": ledger_stats(),
    }


@app.get("/api/scan")
async def api_scan(lev: int = Query(25, ge=10, le=100), profit: int = Query(30, ge=10, le=300)):
    WATCH.add((lev, profit))
    try:
        out = await scan_core(lev, profit)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"market data unavailable: {exc}") from exc
    deriv, ofi = await asyncio.gather(derivatives(), _get_orderbook_imbalance())
    out["context"] = {"funding_rate_pct": deriv.get("funding_rate_pct"), "long_ratio": deriv.get("long_ratio"), "ofi": ofi}
    return out


@app.get("/api/ledger")
async def api_ledger(limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0)):
    return {"stats": ledger_stats(), "rows": LEDGER[offset:offset + limit]}


async def scan_loop():
    await asyncio.sleep(8)
    while True:
        for lev, profit in list(WATCH):
            try:
                await scan_core(lev, profit)
            except Exception as exc:
                print("scan_loop error:", exc)
        await asyncio.sleep(60)
