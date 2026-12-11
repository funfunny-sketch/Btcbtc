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

EVAL_EVERY_SEC = int(os.getenv("EVAL_EVERY_SEC", "1200"))   # re-evaluate the model every 20 min
HISTORY_CANDLES = int(os.getenv("HISTORY_CANDLES", "5000"))  # 1m candles used for evaluation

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
    """Fetch `total` most recent 1m candles (ascending), paged by 1000. Optional cache."""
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
    """Drop the still-forming last candle."""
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
        except Exception as exc:  # never kill the loop
            print("evaluation_loop error:", exc)
        await asyncio.sleep(EVAL_EVERY_SEC)


async def live_loop():
    """Records live predictions and later checks them against the real price."""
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
                for h in model.HORIZONS:                       # record new predictions
                    if close_ts - last_made[h] >= h * 60:
                        f = model.forecast(candles, h, STATES[h])
                        last_made[h] = close_ts
                        if f["direction"] != 0:
                            pending.append({"h": h, "made": close_ts, "entry": last["close"], "dir": f["direction"]})
                still = []
                for p in pending:                              # resolve due ones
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


app = FastAPI(title="Bitcoin Futures Lab", version="0.3.0", lifespan=lifespan)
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
    return {"ok": True, "symbol": "BTCUSDT", "source": "Bybit linear perpetual", "mode": "research-only", "orders_enabled": False}


@app.get("/api/klines")
async def klines(
    interval: str = Query("1m", pattern="^(1m|3m|5m|15m|30m|1h|4h)$"),
    limit: int = Query(1000, ge=50, le=1000),
    startTime: Optional[int] = None,
    endTime: Optional[int] = None,
):
    params = {"category": "linear", "symbol": "BTCUSDT", "interval": INTERVALS[interval], "limit": limit}
    if startTime is not None:
        params["start"] = startTime
    if endTime is not None:
        params["end"] = endTime
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            res = await bybit_get(client, "/v5/market/kline", params)
        result = [_row_to_candle(r, INTERVAL_MS[interval]) for r in res.get("list", [])]
        result.sort(key=lambda c: c["time"])
        return result
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Bybit market data unavailable: {exc}") from exc


@app.get("/api/ticker")
async def ticker():
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            res = await bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
        rows = res.get("list", [])
        if not rows:
            raise HTTPException(502, "Bybit returned no BTCUSDT ticker data")
        return {"symbol": "BTCUSDT", "price": rows[0]["lastPrice"], "source": "Bybit linear perpetual"}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Bybit ticker unavailable: {exc}") from exc


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


@app.get("/api/derivatives")
async def derivatives():
    """Open interest, funding, long/short ratio, basis: all public Bybit data, no key."""
    out = {"source": "Bybit linear perpetual (public)"}
    async with httpx.AsyncClient(timeout=12) as client:
        t_task = bybit_get(client, "/v5/market/tickers", {"category": "linear", "symbol": "BTCUSDT"})
        oi_task = bybit_get(client, "/v5/market/open-interest",
                            {"category": "linear", "symbol": "BTCUSDT", "intervalTime": "5min", "limit": 13})
        lr_task = bybit_get(client, "/v5/market/account-ratio",
                            {"category": "linear", "symbol": "BTCUSDT", "period": "5min", "limit": 1})
        t, oi, lr = await asyncio.gather(t_task, oi_task, lr_task, return_exceptions=True)

    if not isinstance(t, Exception) and t.get("list"):
        r = t["list"][0]
        mark, index = _f(r.get("markPrice")), _f(r.get("indexPrice"))
        out.update({
            "last_price": _f(r.get("lastPrice")),
            "mark_price": mark,
            "index_price": index,
            "basis_pct": round((mark - index) / index * 100, 4) if mark and index else None,
            "funding_rate_pct": round(_f(r.get("fundingRate")) * 100, 4) if _f(r.get("fundingRate")) is not None else None,
            "next_funding_ms": int(r["nextFundingTime"]) if r.get("nextFundingTime") else None,
            "open_interest_value_usd": _f(r.get("openInterestValue")),
            "open_interest_btc": _f(r.get("openInterest")),
            "turnover_24h_usd": _f(r.get("turnover24h")),
            "change_24h_pct": round(_f(r.get("price24hPcnt")) * 100, 3) if _f(r.get("price24hPcnt")) is not None else None,
        })
    else:
        out["ticker_error"] = str(t)

    if not isinstance(oi, Exception) and oi.get("list"):
        rows = oi["list"]                       # newest first
        now_v, old_v = _f(rows[0]["openInterest"]), _f(rows[-1]["openInterest"])
        out["oi_change_1h_pct"] = round((now_v - old_v) / old_v * 100, 3) if now_v and old_v else None
    else:
        out["oi_error"] = str(oi)

    if not isinstance(lr, Exception) and lr.get("list"):
        r = lr["list"][0]
        out["long_ratio"], out["short_ratio"] = _f(r.get("buyRatio")), _f(r.get("sellRatio"))
    else:
        out["ratio_error"] = str(lr)
    return out


@app.get("/api/forecast")
async def forecast(horizon: int = Query(15)):
    if horizon not in model.HORIZONS:
        raise HTTPException(400, f"horizon must be one of {list(model.HORIZONS)}")
    try:
        candles = closed_only(await fetch_1m(400, ttl=10))
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Bybit market data unavailable: {exc}") from exc
    if len(candles) < 120:
        raise HTTPException(503, "Not enough candles yet")
    out = model.forecast(candles, horizon, STATES[horizon])
    out["disclaimer"] = "تنبؤ إحصائي تجريبي وليس توصية. دقة الاتجاهات القصيرة قريبة من الصدفة."
    return out


@app.get("/api/model")
def model_status():
    return {
        str(h): {k: s[k] for k in ("params", "status", "metrics", "updated", "events", "approvals", "live")}
        for h, s in STATES.items()
    }


# ============================================================
# Decision Panel  —  /api/decision
# ============================================================
import math as _math

# مسافة الوقف الافتراضية حسب المدة الزمنية (% من السعر)
_TF_STOP_PCT = {5: 0.35, 15: 0.70, 30: 1.10}


async def _get_price_now() -> float:
    """سعر لحظي مباشر من Bybit."""
    async with httpx.AsyncClient(timeout=8) as client:
        res = await bybit_get(client, "/v5/market/tickers",
                              {"category": "linear", "symbol": "BTCUSDT"})
    rows = res.get("list", [])
    if not rows:
        raise HTTPException(502, "No BTCUSDT ticker")
    return float(rows[0]["lastPrice"])


async def _get_derivatives_raw() -> dict:
    """نسخة داخلية من بيانات المشتقات (بدون HTTP loopback)."""
    try:
        return await derivatives()
    except Exception:
        return {}


def _build_decision(price: float, fc: dict, deriv: dict,
                    tf_minutes: int = 15,
                    capital_usd: float = 100.0,
                    leverage: float = 10.0,
                    risk_choice: float = 10.0,
                    rr: float = 1.8) -> dict:
    """يبني القرار النهائي الكامل."""
    direction = fc.get("direction", 0)        # 1 up, -1 down, 0 neutral
    prob = float(fc.get("probability", 0.5) or 0.5)
    funding = float(deriv.get("funding_rate_pct") or 0.0) / 100.0  # نسبة عشرية

    # ---- القرار ----
    side = "WAIT"
    confidence = abs(prob - 0.5) * 2.0        # 0..1
    if direction == 1 and prob >= 0.55:
        side = "BUY"
    elif direction == -1 and prob >= 0.55:
        side = "SELL"
    elif prob >= 0.52 and direction != 0:
        side = "BUY" if direction == 1 else "SELL"

    # فلاتر ضد التمويل العنيف
    if side == "BUY" and funding > 0.0005:
        side = "WAIT"
    if side == "SELL" and funding < -0.0005:
        side = "WAIT"

    # ---- مسافة الوقف ----
    stop_pct = _TF_STOP_PCT.get(tf_minutes, 0.70)   # % من السعر

    base = {
        "side": side,
        "price": round(price, 2),
        "timeframe_min": tf_minutes,
        "confidence_pct": round(confidence * 100, 1),
        "risk_choice_pct": risk_choice,
        "capital_usd": capital_usd,
        "leverage": leverage,
        "stop_distance_pct": round(stop_pct, 2),
        "rr": rr,
        "exit_rule_ar": f"إن لم يتحقق الهدف خلال {tf_minutes} دقيقة → اخرج بسعر السوق",
        "note": "قرار آلي للبحث فقط — ليس نصيحة مالية.",
        "ts": int(time.time()),
    }

    if side == "WAIT":
        base["advice_ar"] = "انتظر — لا توجد إشارة واضحة"
        base["note"] = "لا تدخل بدون إشارة. راقب النافذة بعد دقائق."
        return base

    # ---- حجم المركز من المخاطرة ----
    max_loss_usd = capital_usd * (risk_choice / 100.0)
    position_usd = max_loss_usd / (stop_pct / 100.0)
    margin_usd = position_usd / leverage

    # لا تتجاوز رأس المال كهامش
    if margin_usd > capital_usd:
        margin_usd = capital_usd
        position_usd = margin_usd * leverage
        max_loss_usd = position_usd * (stop_pct / 100.0)

    qty_btc = position_usd / price

    # ---- SL/TP ----
    if side == "BUY":
        entry = price
        sl = entry * (1 - stop_pct / 100.0)
        tp = entry * (1 + (stop_pct * rr) / 100.0)
    else:
        entry = price
        sl = entry * (1 + stop_pct / 100.0)
        tp = entry * (1 - (stop_pct * rr) / 100.0)

    profit_usd = position_usd * (abs(tp - entry) / entry)
    loss_usd   = position_usd * (abs(sl - entry) / entry)

    advice = "شراء" if side == "BUY" else "بيع"
    base.update({
        "advice_ar": f"{advice} — ثقة {round(confidence*100,1)}%",
        "entry": round(entry, 2),
        "tp": round(tp, 2),
        "sl": round(sl, 2),
        "position_usd": round(position_usd, 2),
        "margin_usd": round(margin_usd, 2),
        "qty_btc": round(qty_btc, 6),
        "expected_profit_usd": round(profit_usd, 2),
        "expected_loss_usd": round(loss_usd, 2),
        "expected_profit_pct_of_capital": round(profit_usd / capital_usd * 100, 2),
        "expected_loss_pct_of_capital": round(loss_usd / capital_usd * 100, 2),
    })
    return base


@app.get("/api/decision")
async def api_decision(
    tf: int = Query(15, ge=5, le=30),
    risk: float = Query(10.0),
    capital: float = Query(100.0, gt=0),
    lev: float = Query(10.0, gt=0),
    rr: float = Query(1.8, gt=0),
):
    # ابحث عن أقرب أفق متاح (5/15/30)
    horizon = tf if tf in model.HORIZONS else min(model.HORIZONS, key=lambda h: abs(h - tf))
    try:
        candles = closed_only(await fetch_1m(400, ttl=10))
    except Exception as exc:
        raise HTTPException(502, f"market data unavailable: {exc}") from exc
    if len(candles) < 120:
        raise HTTPException(503, "Not enough candles yet")

    fc = model.forecast(candles, horizon, STATES[horizon])
    price = float(candles[-1]["close"])
    deriv = await _get_derivatives_raw()

    return _build_decision(price, fc, deriv,
                           tf_minutes=horizon,
                           capital_usd=capital,
                           leverage=lev,
                           risk_choice=risk,
                           rr=rr)
