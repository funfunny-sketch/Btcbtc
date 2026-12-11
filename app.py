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
