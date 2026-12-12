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

# سجل التنبؤات الذكي (يتبع شروط نافذة القرار)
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
                        # حساب الإشارة والهدف (نفس منطق نافذة القرار)
                        fc = model.forecast(candles, h, STATES[h])
                        direction = fc.get("direction", 0)
                        
                        if direction == 0:
                            direction = 1 if candles[-1]["close"] > candles[-10]["close"] else -1
                        
                        # حساب التقلب (ATR) لتحديد الهدف
                        atr = 0
                        for i in range(1, 15):
                            atr += max(candles[-i]["high"] - candles[-i]["low"], 
                                      abs(candles[-i]["high"] - candles[-i-1]["close"]), 
                                      abs(candles[-i]["low"] - candles[-i-1]["close"]))
                        atr = atr / 14
                        
                        target_distance = max(150.0, atr * 2.5)
                        
                        last_made[h] = close_ts
                        # نسجل فقط إذا كان الهدف 150 أو أكثر (وهو دائماً كذلك الآن)
                        pending.append({
                            "h": h, "made": close_ts, "entry": last["close"], 
                            "dir": direction, "target": target_distance
                        })
                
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
                        fees = 0.11 # رسوم
                        lv["recent"].insert(0, {
                            "t": p["made"], "dir": p["dir"], "entry": p["entry"], "result": res, "hit": hit,
                            "gross_pct": round(gross, 4), "net_pct": round(gross - fees, 4),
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

app = FastAPI(title="Bitcoin Futures Lab", version="0.7.0", lifespan=lifespan)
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
    async with httpx.AsyncClient(timeout=15) as client:
        res = await bybit_get(client, "/v5/market/kline", params)
    result = [_row_to_candle(r, INTERVAL_MS[interval]) for r in res.get("list", [])]
    result.sort(key=lambda c: c["time"])
    return result

@app.get("/api/ticker")
async def ticker():
    async with httpx.AsyncClient(timeout=10) as client:
        res = await bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
    rows = res.get("list", [])
    return {"symbol": "BTCUSDT", "price": rows[0]["lastPrice"]} if rows else {}

@app.get("/api/derivatives")
async def derivatives():
    out = {}
    async with httpx.AsyncClient(timeout=12) as client:
        t = await bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
    if t.get("list"):
        r = t["list"][0]
        out.update({
            "funding_rate_pct": round(float(r.get("fundingRate", 0)) * 100, 4),
            "change_24h_pct": round(float(r.get("price24hPcnt", 0)) * 100, 3),
        })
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
# القرار النهائي (v0.7)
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
    
    # حساب التقلب (ATR) لمعرفة حركة السوق
    atr = 0
    for i in range(1, 15):
        high_low = candles[-i]["high"] - candles[-i]["low"]
        high_close = abs(candles[-i]["high"] - candles[-i-1]["close"])
        low_close = abs(candles[-i]["low"] - candles[-i-1]["close"])
        atr += max(high_low, high_close, low_close)
    atr = atr / 14 

    ofi = await _get_orderbook_imbalance()
    deriv = await derivatives()
    funding = deriv.get("funding_rate_pct", 0) or 0

    for tf in timeframes:
        fc = model.forecast(candles, tf, STATES[tf])
        direction = fc.get("direction", 0)
        prob = float(fc.get("probability", 0.5) or 0.5)
        
        # شروط الإشارة
        side = "WAIT"
        reason = "انتظر — لا توجد سيولة كافية"
        
        buy_cond = (direction == 1 and prob > 0.5 and ofi > 0.05 and funding < 0.05)
        sell_cond = (direction == -1 and prob > 0.5 and ofi < -0.05 and funding > -0.05)
        
        if buy_cond:
            side = "BUY"
            reason = "شراء (زخم + سيولة شراء)"
        elif sell_cond:
            side = "SELL"
            reason = "بيع (زخم + سيولة بيع)"
        
        # إذا لم تتحقق شروط السيولة، نجبر الإشارة على الانتظار
        if side == "WAIT":
            results.append({"tf": tf, "side": "WAIT", "reason": reason, "price": round(price, 2)})
            continue
            
        # حساب الهدف ديناميكياً (150 نقطة حد أدنى)
        target_distance = max(150.0, atr * 2.5)
        stop_distance = target_distance / 2.0

        if side == "BUY":
            entry = price
            sl = entry - stop_distance
            tp = entry + target_distance
        else:
            entry = price
            sl = entry + stop_distance
            tp = entry - target_distance

        # الحسابات المالية (رأس مال 100 دولار، رافعة 25x)
        capital = 100.0
        leverage = 25.0 
        
        profit_pct = (target_distance / entry) * 100
        loss_pct = (stop_distance / entry) * 100
        
        position_size = capital * leverage
        profit_usd = position_size * (profit_pct / 100)
        loss_usd = position_size * (loss_pct / 100)
        
        fees_usd = position_size * 0.0011
        net_profit_usd = profit_usd - fees_usd

        results.append({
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
            "reason": reason
        })

    return {"price": round(price, 2), "scenarios": results}
