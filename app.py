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

STATES = {h: model.new_state(h) for h in model.HORIZONS}
_cache = {}

# ----------------------------------------------------------------- helpers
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

async def bybit_get(client, path, params):
    r = await client.get(f"{BYBIT}{path}", params=params)
    r.raise_for_status()
    payload = r.json()
    if payload.get("retCode") != 0:
        raise HTTPException(502, f"Bybit error: {payload.get('retMsg', 'unknown error')}")
    return payload.get("result", {})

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

def closed_only(candles):
    now = time.time()
    return [c for c in candles if c["time"] + 60 <= now]

# ------------------------------------------------------------ background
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
                        f = model.forecast(candles, h, STATES[h])
                        last_made[h] = close_ts
                        if f["direction"] != 0:
                            pending.append({"h": h, "made": close_ts, "entry": last["close"], "dir": f["direction"]})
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
                            "gross_pct": round(gross, 4), "net_pct": round(gross - model.ROUND_TRIP_COST * 100, 4),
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
    tasks = [asyncio.create_task(evaluation_loop()), asyncio.create_task(live_loop())]
    yield
    for t in tasks:
        t.cancel()

# ==========================================
# تعريف التطبيق
# ==========================================
app = FastAPI(title="Bitcoin Futures Lab", version="0.6.0", lifespan=lifespan)
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

# ------------------------------------------------------------------ routes
@app.get("/")
def home():
    for candidate in (STATIC_DIR / "index.html", BASE / "index.html"):
        if candidate.is_file():
            return FileResponse(candidate)
    raise HTTPException(404, "index.html not found")

@app.get("/api/health")
def health():
    return {"ok": True, "symbol": "BTCUSDT", "mode": "research-only"}

@app.get("/api/klines")
async def klines(interval: str = Query("1m"), limit: int = Query(1000, ge=50, le=1000)):
    params = {"category": "linear", "symbol": "BTCUSDT", "interval": INTERVALS[interval], "limit": limit}
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            res = await bybit_get(client, "/v5/market/kline", params)
        result = [_row_to_candle(r, INTERVAL_MS[interval]) for r in res.get("list", [])]
        result.sort(key=lambda c: c["time"])
        return result
    except Exception as exc:
        raise HTTPException(502, f"Bybit market data unavailable: {exc}") from exc

@app.get("/api/ticker")
async def ticker():
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            res = await bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
        rows = res.get("list", [])
        if not rows: raise HTTPException(502, "No data")
        return {"symbol": "BTCUSDT", "price": rows[0]["lastPrice"]}
    except Exception as exc:
        raise HTTPException(502, f"Ticker error: {exc}") from exc

@app.get("/api/derivatives")
async def derivatives():
    out = {"source": "Bybit"}
    async with httpx.AsyncClient(timeout=12) as client:
        t_task = bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
        oi_task = bybit_get(client, "/v5/market/open-interest", {"category": "linear", "symbol": "BTCUSDT", "intervalTime": "5min", "limit": 13})
        t, oi = await asyncio.gather(t_task, oi_task, return_exceptions=True)
    if not isinstance(t, Exception) and t.get("list"):
        r = t["list"][0]
        out.update({
            "funding_rate_pct": round(float(r.get("fundingRate", 0)) * 100, 4),
            "open_interest_value_usd": float(r.get("openInterestValue", 0)),
            "change_24h_pct": round(float(r.get("price24hPcnt", 0)) * 100, 3),
        })
    if not isinstance(oi, Exception) and oi.get("list"):
        rows = oi["list"]
        now_v, old_v = float(rows[0]["openInterest"]), float(rows[-1]["openInterest"])
        out["oi_change_1h_pct"] = round((now_v - old_v) / old_v * 100, 3) if old_v else 0
    return out

@app.get("/api/forecast")
async def forecast(horizon: int = Query(15)):
    candles = closed_only(await fetch_1m(400, ttl=10))
    if len(candles) < 120: raise HTTPException(503, "Not enough candles")
    out = model.forecast(candles, horizon, STATES[horizon])
    return out

@app.get("/api/model")
def model_status():
    return {str(h): {k: s[k] for k in ("params", "status", "metrics", "updated", "events", "approvals", "live")} for h, s in STATES.items()}

# ==========================================
# القرار النهائي (النسخة العملية v0.6)
# ==========================================
@app.get("/api/decision")
async def api_decision():
    timeframes = [5, 15, 30]
    results = []
    
    try:
        candles = closed_only(await fetch_1m(400, ttl=10))
        if len(candles) < 120: 
            raise Exception("Not enough candles")
    except Exception as exc:
        raise HTTPException(502, f"market data unavailable: {exc}") from exc

    price = float(candles[-1]["close"])
    
    # حساب التقلب (ATR) لآخر 14 دقيقة
    atr = 0
    for i in range(1, 15):
        high_low = candles[-i]["high"] - candles[-i]["low"]
        high_close = abs(candles[-i]["high"] - candles[-i-1]["close"])
        low_close = abs(candles[-i]["low"] - candles[-i-1]["close"])
        atr += max(high_low, high_close, low_close)
    atr = atr / 14 

    for tf in timeframes:
        fc = model.forecast(candles, tf, STATES[tf])
        direction = fc.get("direction", 0)
        
        # إذا لم يحدد النموذج اتجاهاً، نستخدم الزخم
        if direction == 0:
            direction = 1 if candles[-1]["close"] > candles[-10]["close"] else -1
            
        side = "BUY" if direction == 1 else "SELL"
        
        # الهدف لا يقل عن 150 نقطة
        min_target = 150.0
        target_distance = max(min_target, atr * 2.5)
        stop_distance = target_distance / 2.0 

        if side == "BUY":
            entry = price
            sl = entry - stop_distance
            tp = entry + target_distance
        else:
            entry = price
            sl = entry + stop_distance
            tp = entry - target_distance

        # الحسابات المالية (رأس مال 100 دولار، رافعة 10x)
        capital = 100.0
        leverage = 10.0 
        
        profit_pct = (target_distance / entry) * 100
        loss_pct = (stop_distance / entry) * 100
        
        position_size = capital * leverage
        profit_usd = position_size * (profit_pct / 100)
        loss_usd = position_size * (loss_pct / 100)
        
        fees_usd = position_size * 0.0011
        net_profit_usd = profit_usd - fees_usd

        item = {
            "tf": tf,
            "side": side,
            "price": round(price, 2),
            "entry": round(entry, 2),
            "tp": round(tp, 2),
            "sl": round(sl, 2),
            "points": round(target_distance, 0),
            "profit_pct": round(profit_pct, 2),
            "net_profit_usd": round(net_profit_usd, 2),
            "loss_usd": round(loss_usd, 2),
        }
        results.append(item)

    return {"price": round(price, 2), "scenarios": results}
