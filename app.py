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
STATE_FILE = DATA_DIR / "model_state.json"
LEARN_FILE = DATA_DIR / "self_learning.json"

BYBIT = "https://api.bybit.com"
INTERVALS = {"1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30", "1h": "60", "4h": "240"}
INTERVAL_MS = {"1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000, "4h": 14_400_000}

EVAL_EVERY_SEC = int(os.getenv("EVAL_EVERY_SEC", "1200"))
HISTORY_CANDLES = int(os.getenv("HISTORY_CANDLES", "5000"))

STATES = {h: model.new_state(h) for h in model.HORIZONS}
_cache = {}

# ==========================================
# 1. دوال التعلم الذاتي والسجل
# ==========================================
# هيكل التعلم: {"win1": 0, "loss1": 0, "win2": 0, "loss2": 0, "weight1": 1.0, "weight2": 1.0}
LEARNING_DATA = {
    "win1": 0, "loss1": 0, "win2": 0, "loss2": 0, 
    "weight1": 1.0, "weight2": 1.0,
    "history1": [], "history2": []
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

def _log_prediction(window_id, side, entry, tp, sl, reason):
    """تسجيل التنبؤ الجديد"""
    global LEARNING_DATA
    record = {
        "time": int(time.time()),
        "side": side,
        "entry": entry,
        "tp": tp,
        "sl": sl,
        "reason": reason,
        "result": "pending"
    }
    key = f"history{window_id}"
    LEARNING_DATA[key].insert(0, record)
    LEARNING_DATA[key] = LEARNING_DATA[key][:50] # نحتفظ بآخر 50
    _save_learning()

# ==========================================
# 2. دوال مساعدة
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
            if not rows:
                break
            page = sorted((_row_to_candle(r, step_ms) for r in rows), key=lambda c: c["time"])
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

def closed_only(candles, interval="1m"):
    now = time.time()
    sec = INTERVAL_MS[interval] // 1000
    return [c for c in candles if c["time"] + sec <= now]

# ==========================================
# 3. الخلفية (تحديث السجل وتحليل النتائج)
# ==========================================
async def learning_loop():
    """حلقة لمراجعة التنبؤات المعلقة وإعطائها نتيجة (نجاح/فشل)"""
    await asyncio.sleep(15)
    while True:
        try:
            # جلب السعر الحالي والبيانات
            candles_1m = closed_only(await fetch_candles("1m", 50), "1m")
            if len(candles_1m) > 10:
                current_price = candles_1m[-1]["close"]
                for w_id in [1, 2]:
                    key = f"history{w_id}"
                    win_key = f"win{w_id}"
                    loss_key = f"loss{w_id}"
                    weight_key = f"weight{w_id}"
                    
                    for record in LEARNING_DATA[key]:
                        if record["result"] == "pending":
                            # مر وقت كافٍ؟
                            if time.time() - record["time"] > (15*60 if w_id==1 else 30*60):
                                hit = False
                                if record["side"] == "BUY":
                                    hit = current_price >= record["tp"] or (current_price > record["entry"] and current_price < record["sl"])
                                else:
                                    hit = current_price <= record["tp"] or (current_price < record["entry"] and current_price > record["sl"])
                                
                                record["result"] = "win" if hit else "loss"
                                if hit:
                                    LEARNING_DATA[win_key] += 1
                                    # زيادة الوزن بنسبة 5% كتعزيز إيجابي
                                    LEARNING_DATA[weight_key] = min(1.5, LEARNING_DATA[weight_key] + 0.05)
                                else:
                                    LEARNING_DATA[loss_key] += 1
                                    # تقليل الوزن بنسبة 5% كعقاب
                                    LEARNING_DATA[weight_key] = max(0.5, LEARNING_DATA[weight_key] - 0.05)
            _save_learning()
        except Exception as exc:
            print("learning_loop error:", exc)
        await asyncio.sleep(60)

# ------------------------------------------------------------
@asynccontextmanager
async def lifespan(app):
    _load_state()
    _load_learning()
    tasks = [asyncio.create_task(learning_loop())]
    yield
    for t in tasks:
        t.cancel()

app = FastAPI(title="AI Signal Hunter", version="4.0", lifespan=lifespan)
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

# ==========================================
# 4. المسارات
# ==========================================
@app.get("/")
def home():
    for candidate in (STATIC_DIR / "index.html", BASE / "index.html"):
        if candidate.is_file():
            return FileResponse(candidate)
    raise HTTPException(404, "index.html not found")

@app.get("/api/ticker")
async def ticker():
    async with httpx.AsyncClient(timeout=10) as client:
        res = await bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
    rows = res.get("list", [])
    return {"symbol": "BTCUSDT", "price": rows[0]["lastPrice"]} if rows else {}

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
# 5. دوال القرار (مع مراعاة أوزان التعلم)
# ==========================================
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
    
    ret1 = (candles[-1]["close"] - candles[-2]["close"]) / candles[-2]["close"]
    ret3 = (candles[-1]["close"] - candles[-4]["close"]) / candles[-4]["close"]
    score = (ofi * 0.5) + (ret1 * 100 * 0.3) + (ret3 * 100 * 0.2)
    ai_prob = 1 / (1 + math.exp(-score * 10))

    # تطبيق وزن التعلم على العتبة
    threshold = 0.58 * LEARNING_DATA["weight1"] 
    
    side = "WAIT"
    reason = "انتظار — لا توجد إشارة قوية"
    if ai_prob > threshold and ofi > 0.05:
        side = "BUY"
        reason = f"شراء (AI: {round(ai_prob*100)}% + سيولة)"
    elif ai_prob < (1-threshold) and ofi < -0.05:
        side = "SELL"
        reason = f"بيع (AI: {round((1-ai_prob)*100)}% + سيولة)"

    if side == "WAIT":
        return {"price": round(price, 2), "side": "WAIT", "reason": reason, "ai_prob": round(ai_prob*100, 1), "ofi": ofi, "learning": LEARNING_DATA}

    trade = _calc_trade_params(price, side)
    _log_prediction(1, side, trade["entry"], trade["tp"], trade["sl"], reason)
    
    return {"price": round(price, 2), "side": side, "reason": reason, "ai_prob": round(ai_prob*100, 1), "ofi": ofi, "learning": LEARNING_DATA, **trade}

@app.get("/api/decision2")
async def api_decision2():
    try:
        c15 = closed_only(await fetch_candles("15m", 100, ttl=30), "15m")
        c1 = closed_only(await fetch_candles("1m", 100, ttl=5), "1m")
        if len(c15) < 20 or len(c1) < 5: raise Exception("Not enough candles")
    except Exception as exc:
        raise HTTPException(502, f"Error: {exc}")

    price = float(c1[-1]["close"])
    closes_15 = [c["close"] for c in c15[-20:]]
    trend_line = sum(closes_15) / len(closes_15)
    
    c_last = c1[-1]
    c_prev = c1[-2]

    # تطبيق وزن التعلم
    margin = 10.0 * LEARNING_DATA["weight2"] 
    
    side = "WAIT"
    reason = "انتظر — السعر لم يكسر خط الاتجاه"
    
    if c_last["close"] > trend_line + margin and c_prev["close"] > trend_line:
        side = "BUY"
        reason = f"كسر صاعد (السعر فوق خط 15د)"
    elif c_last["close"] < trend_line - margin and c_prev["close"] < trend_line:
        side = "SELL"
        reason = f"كسر هابط (السعر تحت خط 15د)"

    if side == "WAIT":
        return {"price": round(price, 2), "side": "WAIT", "reason": reason, "trend_line": round(trend_line, 2), "learning": LEARNING_DATA}

    trade = _calc_trade_params(price, side)
    _log_prediction(2, side, trade["entry"], trade["tp"], trade["sl"], reason)
    
    return {"price": round(price, 2), "side": side, "reason": reason, "trend_line": round(trend_line, 2), "learning": LEARNING_DATA, **trade}
