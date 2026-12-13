import asyncio
import json
import math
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

import model

load_dotenv()
BASE = Path(__file__).parent
STATIC_DIR = BASE / "static"
DATA_DIR = BASE / "data"
LEARN_FILE = DATA_DIR / "self_learning.json"

BYBIT = "https://api.bybit.com"
INTERVALS = {"1m": "1", "15m": "15"}
INTERVAL_MS = {"1m": 60_000, "15m": 900_000}

STATES = {h: model.new_state(h) for h in model.HORIZONS}
_cache = {}

# ==========================================
# 1. نظام السجلات والتعلم الذاتي
# ==========================================
LEARNING_DATA = {
    "win1": 0, "loss1": 0, "win2": 0, "loss2": 0, 
    "history1": [], "history2": [],
    "last_trade_time1": 0, "last_trade_time2": 0
}

def _load_learning():
    global LEARNING_DATA
    try:
        if LEARN_FILE.exists():
            LEARNING_DATA.update(json.loads(LEARN_FILE.read_text()))
    except Exception:
        pass

def _save_learning():
    try:
        DATA_DIR.mkdir(exist_ok=True)
        LEARN_FILE.write_text(json.dumps(LEARNING_DATA, ensure_ascii=False, indent=2))
    except Exception:
        pass

def _log_prediction(window_id, side, entry, tp, sl, reason, hist_win_rate):
    global LEARNING_DATA
    expire_time = int(time.time()) + 600 
    
    record = {
        "id": f"{window_id}_{int(time.time())}",
        "time": int(time.time()),
        "expire_time": expire_time,
        "side": side,
        "entry": entry,
        "tp": tp,
        "sl": sl,
        "reason": reason,
        "hist_win_rate": hist_win_rate,
        "result": "pending",
        "close_price": None
    }
    key = f"history{window_id}"
    LEARNING_DATA[key].insert(0, record) 
    LEARNING_DATA[f"last_trade_time{window_id}"] = int(time.time())
    _save_learning()

# ==========================================
# 2. دوال مساعدة
# ==========================================
def _row_to_candle(row, step_ms):
    return {
        "time": int(int(row[0]) // 1000), "open": float(row[1]), "high": float(row[2]),
        "low": float(row[3]), "close": float(row[4]), "volume": float(row[5]),
        "closeTime": int(row[0]) + step_ms - 1,
    }

async def bybit_get(client, path, params):
    r = await client.get(f"{BYBIT}{path}", params=params)
    r.raise_for_status()
    payload = r.json()
    if payload.get("retCode") != 0:
        raise HTTPException(502, f"Bybit error: {payload.get('retMsg', 'unknown error')}")
    return payload.get("result", {})

async def fetch_candles(interval: str, total: int, ttl=0):
    key = (interval, total)
    hit = _cache.get(key)
    if hit and ttl and time.time() - hit[0] < ttl:
        return hit[1]
    step_ms = INTERVAL_MS[interval]
    bybit_interval = INTERVALS[interval]
    out, end = [], None
    async with httpx.AsyncClient(timeout=20) as client:
        while len(out) < total:
            params = {"category": "linear", "symbol": "BTCUSDT", "interval": bybit_interval, "limit": min(1000, total - len(out))}
            if end is not None:
                params["end"] = end
            res = await bybit_get(client, "/v5/market/kline", params)
            rows = res.get("list", [])
            if not rows: break
            page = sorted((_row_to_candle(r, step_ms) for r in rows), key=lambda c: c["time"])
            out = page + out
            end = page[0]["time"] * 1000 - 1
            if len(rows) < 2: break
    seen, uniq = set(), []
    for c in out:
        if c["time"] not in seen:
            seen.add(c["time"])
            uniq.append(c)
    uniq.sort(key=lambda c: c["time"])
    _cache[key] = (time.time(), uniq)
    return uniq

def closed_only(candles, interval="1m"):
    now = time.time()
    sec = INTERVAL_MS[interval] // 1000
    return [c for c in candles if c["time"] + sec <= now]

# ==========================================
# 3. دوال التحقق التاريخي (Backtesting)
# ==========================================
def calc_historical_winrate_1m(candles, current_ofi):
    if len(candles) < 100: return 0.5
    wins, total = 0, 0
    for i in range(20, len(candles)-15):
        ret1 = (candles[i]["close"] - candles[i-1]["close"]) / candles[i-1]["close"]
        ret3 = (candles[i]["close"] - candles[i-3]["close"]) / candles[i-3]["close"]
        score = (current_ofi * 0.5) + (ret1 * 100 * 0.3) + (ret3 * 100 * 0.2)
        prob = 1 / (1 + math.exp(-score * 10))
        
        if prob > 0.65:
            future_close = candles[i+15]["close"]
            tp = candles[i]["close"] * 1.01
            if future_close >= tp:
                wins += 1
            total += 1
    return wins / total if total > 0 else 0.5

def calc_historical_winrate_2(c15):
    if len(c15) < 50: return 0.5
    wins, total = 0, 0
    for i in range(20, len(c15)-10):
        trend_line = sum([c15[j]["close"] for j in range(i-20, i)]) / 20
        if c15[i]["close"] > trend_line + 15:
            future_close = c15[i+10]["close"]
            tp = c15[i]["close"] * 1.01
            if future_close >= tp:
                wins += 1
            total += 1
    return wins / total if total > 0 else 0.5

# ==========================================
# 4. الخلفية: حلقة تقييم النتائج
# ==========================================
async def learning_loop():
    await asyncio.sleep(15)
    while True:
        try:
            candles_1m = closed_only(await fetch_candles("1m", 50), "1m")
            if len(candles_1m) > 10:
                current_price = candles_1m[-1]["close"]
                now_ts = int(time.time())
                for w_id in [1, 2]:
                    key = f"history{w_id}"
                    for record in LEARNING_DATA[key]:
                        if record["result"] == "pending" and now_ts >= record["expire_time"]:
                            is_win = current_price >= record["tp"] if record["side"] == "BUY" else current_price <= record["tp"]
                            record["result"] = "win" if is_win else "loss"
                            record["close_price"] = current_price
                            if is_win: LEARNING_DATA[f"win{w_id}"] += 1
                            else: LEARNING_DATA[f"loss{w_id}"] += 1
            _save_learning()
        except Exception as exc:
            print("learning_loop error:", exc)
        await asyncio.sleep(60)

@asynccontextmanager
async def lifespan(app):
    _load_learning()
    tasks = [asyncio.create_task(learning_loop())]
    yield
    for t in tasks:
        t.cancel()

app = FastAPI(title="AI Signal Hunter", version="6.0", lifespan=lifespan)
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

# ==========================================
# 5. المسارات والقرارات
# ==========================================
@app.get("/")
def home():
    return FileResponse(STATIC_DIR / "index.html")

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

def _calc_trade_params(price, side, capital=100.0, leverage=10.0):
    position_size = capital * leverage
    tp_pct = 10.0 / leverage 
    sl_pct = 5.0 / leverage 

    if side == "BUY":
        sl = price * (1 - sl_pct/100)
        tp = price * (1 + tp_pct/100)
    else:
        sl = price * (1 + sl_pct/100)
        tp = price * (1 - tp_pct/100)

    profit_usd = (position_size * (tp_pct/100)) - (position_size * 0.0011)
    loss_usd = position_size * (sl_pct/100)
    
    return {"entry": round(price, 2), "tp": round(tp, 2), "sl": round(sl, 2), "profit_usd": round(profit_usd, 2), "loss_usd": round(loss_usd, 2)}

@app.get("/api/decision1")
async def api_decision1():
    try:
        candles = closed_only(await fetch_candles("1m", 400, ttl=5), "1m")
        if len(candles) < 120: raise Exception("Not enough candles")
    except Exception as exc:
        raise HTTPException(502, f"Error: {exc}")

    price = float(candles[-1]["close"])
    ofi = await _get_orderbook_imbalance()
    
    hist_winrate = calc_historical_winrate_1m(candles, ofi)
    
    ret1 = (candles[-1]["close"] - candles[-2]["close"]) / candles[-2]["close"]
    ret3 = (candles[-1]["close"] - candles[-4]["close"]) / candles[-4]["close"]
    score = (ofi * 0.5) + (ret1 * 100 * 0.3) + (ret3 * 100 * 0.2)
    ai_prob = 1 / (1 + math.exp(-score * 10))

    time_since_last = time.time() - LEARNING_DATA["last_trade_time1"]
    
    side = "WAIT"
    reason = "انتظار — جودة الإشارة منخفضة"
    
    if ai_prob > 0.65 and ofi > 0.2 and time_since_last > 600:
        if hist_winrate >= 0.6:
            side = "BUY"
            reason = f"شراء قوي (AI: {round(ai_prob*100)}% | تاريخياً: {round(hist_winrate*100)}%)"
        else:
            reason = f"تم رفض الشراء (التاريخ: {round(hist_winrate*100)}% فقط)"
            
    elif ai_prob < 0.35 and ofi < -0.2 and time_since_last > 600:
        if hist_winrate >= 0.6:
            side = "SELL"
            reason = f"بيع قوي (AI: {round((1-ai_prob)*100)}% | تاريخياً: {round(hist_winrate*100)}%)"
        else:
            reason = f"تم رفض البيع (التاريخ: {round(hist_winrate*100)}% فقط)"

    if side == "WAIT":
        return {"price": round(price, 2), "side": "WAIT", "reason": reason, "learning": LEARNING_DATA}

    trade = _calc_trade_params(price, side)
    _log_prediction(1, side, trade["entry"], trade["tp"], trade["sl"], reason, round(hist_winrate*100, 1))
    
    return {"price": round(price, 2), "side": side, "reason": reason, "learning": LEARNING_DATA, **trade}

@app.get("/api/decision2")
async def api_decision2():
    try:
        c15 = closed_only(await fetch_candles("15m", 500, ttl=60), "15m")
        c1 = closed_only(await fetch_candles("1m", 100, ttl=5), "1m")
        if len(c15) < 100 or len(c1) < 5: raise Exception("Not enough candles")
    except Exception as exc:
        raise HTTPException(502, f"Error: {exc}")

    price = float(c1[-1]["close"])
    
    hist_winrate = calc_historical_winrate_2(c15)
    
    trend_line = sum([c["close"] for c in c15[-20:]]) / 20
    c_last = c1[-1]
    c_prev = c1[-2]

    time_since_last = time.time() - LEARNING_DATA["last_trade_time2"]
    side = "WAIT"
    reason = "انتظر — لم يكسر الاتجاه بقوة"
    
    if c_last["close"] > trend_line + 15 and c_prev["close"] > trend_line and time_since_last > 600:
        if hist_winrate >= 0.6:
            side = "BUY"
            reason = f"كسر صاعد مؤكد (تاريخياً: {round(hist_winrate*100)}%)"
        else:
            reason = f"تم رفض الكسر الصاعد (التاريخ: {round(hist_winrate*100)}% فقط)"
            
    elif c_last["close"] < trend_line - 15 and c_prev["close"] < trend_line and time_since_last > 600:
        if hist_winrate >= 0.6:
            side = "SELL"
            reason = f"كسر هابط مؤكد (تاريخياً: {round(hist_winrate*100)}%)"
        else:
            reason = f"تم رفض الكسر الهابط (التاريخ: {round(hist_winrate*100)}% فقط)"

    if side == "WAIT":
        return {"price": round(price, 2), "side": "WAIT", "reason": reason, "trend_line": round(trend_line, 2), "learning": LEARNING_DATA}

    trade = _calc_trade_params(price, side)
    _log_prediction(2, side, trade["entry"], trade["tp"], trade["sl"], reason, round(hist_winrate*100, 1))
    
    return {"price": round(price, 2), "side": side, "reason": reason, "trend_line": round(trend_line, 2), "learning": LEARNING_DATA, **trade}

@app.get("/api/logs")
def get_logs():
    return {
        "win1": LEARNING_DATA.get("win1", 0), "loss1": LEARNING_DATA.get("loss1", 0),
        "win2": LEARNING_DATA.get("win2", 0), "loss2": LEARNING_DATA.get("loss2", 0),
        "history1": LEARNING_DATA.get("history1", []),
        "history2": LEARNING_DATA.get("history2", [])
    }
