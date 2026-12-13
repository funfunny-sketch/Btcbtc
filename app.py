import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

import httpx
import numpy as np
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from sklearn.ensemble import GradientBoostingClassifier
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

# ==========================================
# 1. دوال مساعدة
# ==========================================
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

# ==========================================
# 2. الخلفية (المراقبة الحية)
# ==========================================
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
                        last_made[h] = close_ts
                        if fc["direction"] != 0:
                            pending.append({"h": h, "made": close_ts, "entry": last["close"], "dir": fc["direction"]})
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
    tasks = [asyncio.create_task(evaluation_loop()), asyncio.create_task(live_loop())]
    yield
    for t in tasks:
        t.cancel()

app = FastAPI(title="AI Signal Hunter", version="2.3", lifespan=lifespan)
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

# ==========================================
# 3. المسارات الأساسية
# ==========================================
@app.get("/")
def home():
    for candidate in (STATIC_DIR / "index.html", BASE / "index.html"):
        if candidate.is_file():
            return FileResponse(candidate)
    raise HTTPException(404, "index.html not found")

@app.get("/api/health")
def health():
    return {"ok": True, "mode": "research-only"}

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

@app.get("/api/forecast")
async def forecast(horizon: int = Query(15)):
    candles = closed_only(await fetch_1m(400, ttl=10))
    if len(candles) < 120: raise HTTPException(503, "Not enough candles")
    return model.forecast(candles, horizon, STATES[horizon])

@app.get("/api/model")
def model_status():
    return {str(h): {k: s[k] for k in ("params", "status", "metrics", "updated", "events", "approvals", "live")} for h, s in STATES.items()}

# ==========================================
# 4. بيانات المشتقات
# ==========================================
async def _get_derivatives_data() -> dict:
    out = {}
    async with httpx.AsyncClient(timeout=12) as client:
        t_task = bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
        lr_task = bybit_get(client, "/v5/market/account-ratio", {"category": "linear", "symbol": "BTCUSDT", "period": "15min", "limit": 1})
        t, lr = await asyncio.gather(t_task, lr_task, return_exceptions=True)
    if not isinstance(t, Exception) and t.get("list"):
        r = t["list"][0]
        out["funding_rate_pct"] = float(r.get("fundingRate", 0)) * 100
        out["oi_value"] = float(r.get("openInterestValue", 0))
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

# ==========================================
# 5. الذكاء الاصطناعي (AI)
# ==========================================
def _train_ai_model(candles: list, deriv: dict, ofi: float):
    if len(candles) < 200: return None
    X, y = [], []
    for i in range(50, len(candles)-15):
        c = candles[i]
        ret1 = (c["close"] - candles[i-1]["close"]) / candles[i-1]["close"]
        ret3 = (c["close"] - candles[i-3]["close"]) / candles[i-3]["close"]
        ret5 = (c["close"] - candles[i-5]["close"]) / candles[i-5]["close"]
        features = [ret1, ret3, ret5, ofi, deriv.get("funding_rate_pct", 0), deriv.get("long_ratio", 0.5)]
        X.append(features)
        future_ret = (candles[i+15]["close"] - c["close"]) / c["close"]
        y.append(1 if future_ret > 0.001 else 0)
    if len(X) < 50: return None
    try:
        clf = GradientBoostingClassifier(n_estimators=50, max_depth=3, random_state=42)
        clf.fit(np.array(X), np.array(y))
        return clf
    except Exception:
        return None

# ==========================================
# 6. القرار النهائي (هدف 10% ورافعة 10x)
# ==========================================
@app.get("/api/decision")
async def api_decision():
    try:
        candles = closed_only(await fetch_1m(400, ttl=5))
        if len(candles) < 120: 
            raise Exception("Not enough candles")
    except Exception as exc:
        raise HTTPException(502, f"market data unavailable: {exc}") from exc

    price = float(candles[-1]["close"])
    deriv = await _get_derivatives_data()
    ofi = await _get_orderbook_imbalance()
    
    ai_model = _train_ai_model(candles, deriv, ofi)
    ai_prob = 0.5
    if ai_model:
        ret1 = (candles[-1]["close"] - candles[-2]["close"]) / candles[-2]["close"]
        ret3 = (candles[-1]["close"] - candles[-4]["close"]) / candles[-4]["close"]
        ret5 = (candles[-1]["close"] - candles[-6]["close"]) / candles[-6]["close"]
        features = np.array([[ret1, ret3, ret5, ofi, deriv.get("funding_rate_pct", 0), deriv.get("long_ratio", 0.5)]])
        ai_prob = ai_model.predict_proba(features)[0][1]
    
    side = "WAIT"
    reason = "انتظر — لا توجد إشارة واضحة"
    
    if ai_prob > 0.58 and ofi > 0.05:
        side = "BUY"
        reason = f"شراء (AI: {round(ai_prob*100)}% + سيولة)"
    elif ai_prob < 0.42 and ofi < -0.05:
        side = "SELL"
        reason = f"بيع (AI: {round((1-ai_prob)*100)}% + سيولة)"

    capital = 100.0
    leverage = 10.0 
    position_size = capital * leverage

    if side == "WAIT":
        return {
            "price": round(price, 2), "side": "WAIT", "reason": reason,
            "ai_prob": round(ai_prob*100, 1), "ofi": ofi
        }

    tp_pct = 10.0 / leverage 
    sl_pct = 5.0 / leverage 

    if side == "BUY":
        entry = price
        sl = entry * (1 - sl_pct/100)
        tp = entry * (1 + tp_pct/100)
    else:
        entry = price
        sl = entry * (1 + sl_pct/100)
        tp = entry * (1 - tp_pct/100)

    profit_usd = (position_size * (tp_pct/100)) - (position_size * 0.0011)
    loss_usd = position_size * (sl_pct/100)

    return {
        "price": round(price, 2),
        "side": side,
        "entry": round(entry, 2),
        "sl": round(sl, 2),
        "tp": round(tp, 2),
        "profit_usd": round(profit_usd, 2),
        "loss_usd": round(loss_usd, 2),
        "ai_prob": round(ai_prob*100, 1),
        "reason": reason,
        "ofi": ofi
    }
