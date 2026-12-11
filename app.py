import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional
import math

import httpx
import numpy as np
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from sklearn.linear_model import LogisticRegression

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
# 1. دوال جلب البيانات الأساسية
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
# 2. الخلفية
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

app = FastAPI(title="Bitcoin Futures Lab", version="0.5.0", lifespan=lifespan)
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

# ==========================================
# 3. المسارات القديمة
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
    params = {"category": "linear", "symbol": "BTCUSDT", "interval": INTERVALS.get(interval, "1"), "limit": limit}
    async with httpx.AsyncClient(timeout=15) as client:
        res = await bybit_get(client, "/v5/market/kline", params)
    result = [_row_to_candle(r, INTERVAL_MS.get(interval, 60000)) for r in res.get("list", [])]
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
    out = model.forecast(candles, horizon, STATES[horizon])
    out["disclaimer"] = "تنبؤ إحصائي تجريبي."
    return out

@app.get("/api/model")
def model_status():
    return {str(h): {k: s[k] for k in ("params", "status", "metrics", "updated", "events", "approvals", "live")} for h, s in STATES.items()}

# ==========================================
# 4. البيانات المتقدمة (الفيوتشر + السيولة)
# ==========================================
@app.get("/api/derivatives")
async def derivatives():
    out = {}
    async with httpx.AsyncClient(timeout=12) as client:
        t_task = bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
        oi_task = bybit_get(client, "/v5/market/open-interest", {"category": "linear", "symbol": "BTCUSDT", "intervalTime": "5min", "limit": 13})
        t, oi = await asyncio.gather(t_task, oi_task, return_exceptions=True)

    if not isinstance(t, Exception) and t.get("list"):
        r = t["list"][0]
        out.update({
            "last_price": float(r.get("lastPrice", 0)),
            "funding_rate_pct": float(r.get("fundingRate", 0)) * 100,
            "open_interest_value_usd": float(r.get("openInterestValue", 0)),
            "change_24h_pct": float(r.get("price24hPcnt", 0)) * 100,
        })
    
    if not isinstance(oi, Exception) and oi.get("list"):
        rows = oi["list"]
        now_v, old_v = float(rows[0]["openInterest"]), float(rows[-1]["openInterest"])
        out["oi_change_1h_pct"] = round((now_v - old_v) / old_v * 100, 3) if old_v else 0
    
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

async def _get_liq_heatmap(price: float) -> dict:
    """تقدير مناطق التصفية بناءً على الرافعة (10x, 25x, 50x)"""
    # عادةً يتم التصفية عند تحرك السعر 1/الرافعة عكس المركز
    # مع إضافة هامش صيانة تقريبي 0.5%
    levs = [10, 25, 50]
    long_liqs = [round(price * (1 - (1/l) + 0.005), 2) for l in levs]
    short_liqs = [round(price * (1 + (1/l) - 0.005), 2) for l in levs]
    return {"long_liq_zones": long_liqs, "short_liq_zones": short_liqs}

# ==========================================
# 5. نموذج التعلم الآلي (Logistic Regression)
# ==========================================
def _train_ml_model(candles: list, deriv: dict, ofi: float):
    """يدرب نموذج بسيط بناءً على آخر 100 شمعة لمعرفة علاقة العوامل بالصعود/الهبوط"""
    if len(candles) < 100: return None
    
    X, y = [], []
    for i in range(20, len(candles)-5):
        c = candles[i]
        # الميزات: [تغير السعر 1%, التغير 3%, OFI, Funding, OI Delta]
        ret1 = (c["close"] - candles[i-1]["close"]) / candles[i-1]["close"]
        ret3 = (c["close"] - candles[i-3]["close"]) / candles[i-3]["close"]
        
        # نستخدم OFI والتمويل كقيم تقريبية (لأننا لا نملك تاريخاً لهما)
        # في الواقع، هذا النموذج يحتاج بيانات تاريخية حقيقية للتدريب الفعال.
        features = [ret1, ret3, ofi, deriv.get("funding_rate_pct", 0), deriv.get("oi_change_1h_pct", 0)]
        X.append(features)
        
        # الهدف: هل السعر صعد خلال 5 شموع قادمة؟
        future_ret = (candles[i+5]["close"] - c["close"]) / c["close"]
        y.append(1 if future_ret > 0 else 0)
        
    if len(X) < 50: return None
    
    try:
        clf = LogisticRegression(random_state=42, class_weight='balanced')
        clf.fit(np.array(X), np.array(y))
        return clf
    except Exception:
        return None

# ==========================================
# 6. القرار النهائي المدمج (Decision Panel)
# ==========================================
@app.get("/api/decision")
async def api_decision(tf: int = Query(15, ge=5, le=30), risk: float = Query(10.0),
                       capital: float = Query(100.0, gt=0), lev: float = Query(10.0, gt=0), rr: float = Query(1.8)):
    
    horizon = tf if tf in model.HORIZONS else min(model.HORIZONS, key=lambda h: abs(h - tf))
    candles = closed_only(await fetch_1m(400, ttl=10))
    if len(candles) < 120: raise HTTPException(503, "Not enough candles")

    fc = model.forecast(candles, horizon, STATES[horizon])
    price = float(candles[-1]["close"])
    
    # جلب العوامل
    deriv = await derivatives()
    ofi = await _get_orderbook_imbalance()
    liq_zones = await _get_liq_heatmap(price)
    
    direction = fc.get("direction", 0)
    prob = float(fc.get("probability", 0.5) or 0.5)
    funding = deriv.get("funding_rate_pct", 0)
    oi_change = deriv.get("oi_change_1h_pct", 0)

    # تدريب النموذج (يتم بسرعة في الذاكرة)
    ml_model = _train_ml_model(candles, deriv, ofi)
    ml_prob = 0.5
    if ml_model:
        # الميزات اللحظية الحالية
        ret1 = (candles[-1]["close"] - candles[-2]["close"]) / candles[-2]["close"]
        ret3 = (candles[-1]["close"] - candles[-4]["close"]) / candles[-4]["close"]
        current_features = np.array([[ret1, ret3, ofi, funding, oi_change]])
        ml_prob = ml_model.predict_proba(current_features)[0][1] # احتمال الصعود
    
    # ===== منطق القرار (Confluence) =====
    side = "WAIT"
    reason = "انتظر — لا توجد إشارة واضحة"
    confidence = abs(prob - 0.5) * 2.0
    
    # شروط الدخول
    buy_signal = (direction == 1 and prob > 0.52 and ofi > 0.1 and funding < 0.05 and oi_change > 0)
    sell_signal = (direction == -1 and prob > 0.52 and ofi < -0.1 and funding > -0.05 and oi_change > 0)
    
    # استخدام ML كفلتر إضافي (لا ندخل إلا إذا كان ML يدعم الاتجاه)
    if buy_signal and ml_prob > 0.55:
        side = "BUY"
        reason = "شراء قوي (زخم + سيولة + ML)"
    elif sell_signal and ml_prob < 0.45:
        side = "SELL"
        reason = "بيع قوي (زخم + سيولة + ML)"
    elif buy_signal or sell_signal:
        side = "WAIT"
        reason = "انتظر — عوامل متعارضة أو ثقة منخفضة"

    stop_pct = {5: 0.35, 15: 0.70, 30: 1.10}.get(tf, 0.70)
    
    base = {
        "side": side, "price": round(price, 2), "advice_ar": reason,
        "ofi": ofi, "funding": funding, "ml_prob": round(ml_prob * 100, 1),
        "liq_zones": liq_zones, "timeframe_min": horizon, "rr": rr,
    }

    if side == "WAIT":
        return base

    # إدارة المخاطر
    max_loss_usd = capital * (risk / 100.0)
    position_usd = max_loss_usd / (stop_pct / 100.0)
    margin_usd = position_usd / lev
    if margin_usd > capital:
        margin_usd = capital
        position_usd = margin_usd * lev
        max_loss_usd = position_usd * (stop_pct / 100.0)
    qty_btc = position_usd / price

    if side == "BUY":
        entry, sl, tp = price, price * (1 - stop_pct/100), price * (1 + (stop_pct*rr)/100)
    else:
        entry, sl, tp = price, price * (1 + stop_pct/100), price * (1 - (stop_pct*rr)/100)

    profit_usd = position_usd * (abs(tp - entry) / entry)
    loss_usd   = position_usd * (abs(sl - entry) / entry)

    base.update({
        "entry": round(entry, 2), "tp": round(tp, 2), "sl": round(sl, 2),
        "position_usd": round(position_usd, 2), "margin_usd": round(margin_usd, 2),
        "qty_btc": round(qty_btc, 6),
        "expected_profit_usd": round(profit_usd, 2), "expected_loss_usd": round(loss_usd, 2),
        "expected_profit_pct": round(profit_usd / capital * 100, 2),
        "expected_loss_pct": round(loss_usd / capital * 100, 2),
    })
    return base
