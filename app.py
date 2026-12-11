# ============================================================
# ADVANCED DECISION PANEL (Multi-Timeframe)
# ============================================================

@app.get("/api/decision")
async def api_decision():
    # الفترات الثلاث المطلوبة
    timeframes = [5, 15, 30]
    results = []
    
    try:
        candles = closed_only(await fetch_1m(400, ttl=10))
        if len(candles) < 120: 
            raise Exception("Not enough candles")
    except Exception as exc:
        raise HTTPException(502, f"market data unavailable: {exc}") from exc

    price = float(candles[-1]["close"])
    deriv = await derivatives()
    ofi = await _get_orderbook_imbalance()
    
    funding = deriv.get("funding_rate_pct", 0)
    oi_change = deriv.get("oi_change_1h_pct", 0)

    for tf in timeframes:
        fc = model.forecast(candles, tf, STATES[tf])
        direction = fc.get("direction", 0)
        prob = float(fc.get("probability", 0.5) or 0.5)
        
        # تحديد وقف الخسارة والهدف تلقائياً بناءً على الفترة
        # (كلما زاد الوقت، زادت مساحة التذبذب المسموح بها)
        stop_pct = {5: 0.20, 15: 0.40, 30: 0.60}.get(tf, 0.40) # نسبة مئوية من السعر
        rr = 1.5 # نسبة الربح للخسارة 1.5
        
        side = "WAIT"
        reason = "انتظر — لا توجد إشارة واضحة"
        
        # شروط الدخول (Confluence)
        buy_signal = (direction == 1 and prob > 0.52 and ofi > 0.1 and funding < 0.05)
        sell_signal = (direction == -1 and prob > 0.52 and ofi < -0.1 and funding > -0.05)
        
        if buy_signal:
            side = "BUY"
            reason = "شراء (زخم + سيولة)"
        elif sell_signal:
            side = "SELL"
            reason = "بيع (زخم + سيولة)"

        item = {
            "tf": tf,
            "side": side,
            "reason": reason,
            "price": round(price, 2),
            "ofi": ofi,
            "funding": funding
        }

        if side != "WAIT":
            if side == "BUY":
                entry = price
                sl = entry * (1 - stop_pct / 100.0)
                tp = entry * (1 + (stop_pct * rr) / 100.0)
            else:
                entry = price
                sl = entry * (1 + stop_pct / 100.0)
                tp = entry * (1 - (stop_pct * rr) / 100.0)

            profit_pct = abs(tp - entry) / entry * 100
            loss_pct = abs(sl - entry) / entry * 100

            item.update({
                "entry": round(entry, 2),
                "tp": round(tp, 2),
                "sl": round(sl, 2),
                "profit_pct": round(profit_pct, 2),
                "loss_pct": round(loss_pct, 2)
            })
            
        results.append(item)

    return {"price": round(price, 2), "scenarios": results}
