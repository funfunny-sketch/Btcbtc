"""
Forecast model for BTCUSDT (pure Python, no numpy/pandas -> fast deploys).

What it does
- For each horizon (5 / 15 / 30 minutes) it scores a transparent EMA + momentum
  rule on 1-minute candles and predicts direction (up / down / none).
- `evaluate_horizon` walk-forward tests a small grid of parameter sets on
  chronologically separated train / validation / test periods.
- A candidate REPLACES the active parameters only if it passes the acceptance
  gate (out-of-sample accuracy + minimum trades + beats the current model).
  Otherwise the active model is kept and the rejection is logged.

What it does NOT do
- It does not guarantee accuracy or profit. Short-horizon BTC direction is close
  to a coin flip; the reported probability is the *measured* out-of-sample hit
  rate shrunk toward 50%, never a promise.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone

HORIZONS = (1, 5, 15, 30)
FEE_SLIP_SIDE = 0.0007            # 0.05% fee + 0.02% slippage per side
ROUND_TRIP_COST = 2 * FEE_SLIP_SIDE
WARMUP = 100                      # candles skipped so indicators are warmed up

# Acceptance gate (all must hold)
MIN_ACC = 0.52                    # validation and test accuracy among signals
MIN_TEST_TRADES = 25
MIN_VAL_TRADES = 25
MIN_TRAIN_TRADES = 50
BEAT_CURRENT_BY = 0.005           # must beat current model's test accuracy by 0.5pp


def ema(vals, span):
    a = 2 / (span + 1)
    out, prev = [], None
    for v in vals:
        prev = v if prev is None else v * a + prev * (1 - a)
        out.append(prev)
    return out


def atr_series(highs, lows, closes, n=14):
    tr = [highs[0] - lows[0]]
    for i in range(1, len(closes)):
        tr.append(max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])))
    out, run = [], 0.0
    for i, t in enumerate(tr):
        run += t
        if i >= n:
            run -= tr[i - n]
        out.append(run / min(i + 1, n))
    return out


class Series:
    """Candles + cached indicators."""

    def __init__(self, candles):
        self.c = [x["close"] for x in candles]
        self.h = [x["high"] for x in candles]
        self.l = [x["low"] for x in candles]
        self.t = [x["time"] for x in candles]
        self.n = len(self.c)
        self.atr = atr_series(self.h, self.l, self.c)
        self._ema = {}

    def ema(self, span):
        if span not in self._ema:
            self._ema[span] = ema(self.c, span)
        return self._ema[span]


def default_params(h):
    return {"fast": 9, "slow": 21, "lookback": h, "mode": "trend", "theta": 0.0}


def candidate_grid(h):
    for f in (5, 9, 12):
        for s in (21, 30, 48):
            for lb in (h, 2 * h):
                for mode in ("trend", "reversion"):
                    for th in (0.0, 0.5):
                        yield {"fast": f, "slow": s, "lookback": lb, "mode": mode, "theta": th}


def score_at(ser: Series, p, i):
    lb = p["lookback"]
    if i < lb:
        return 0.0
    a = ser.atr[i] or 1e-9
    s = (ser.ema(p["fast"])[i] - ser.ema(p["slow"])[i]) / a + (ser.c[i] - ser.c[i - lb]) / a
    return -s if p["mode"] == "reversion" else s


def direction_at(ser: Series, p, i):
    s = score_at(ser, p, i)
    if abs(s) <= p["theta"]:
        return 0, s
    return (1 if s > 0 else -1), s


def sample_indices(n, h):
    step = max(1, h // 2)
    return list(range(WARMUP, n - h - 1, step)), step


def run_eval(ser: Series, p, h, idxs, step):
    trades = hits = 0
    net = 0.0
    for i in idxs:
        d, _ = direction_at(ser, p, i)
        if d == 0:
            continue
        r = ser.c[i + h] / ser.c[i] - 1
        trades += 1
        if d * r > 0:
            hits += 1
        net += d * r - ROUND_TRIP_COST
    return {
        "trades": trades,
        "hits": hits,
        "acc": hits / trades if trades else None,
        "avg_net_pct": round(net / trades * 100, 4) if trades else None,
        # overlapping samples -> roughly independent count
        "n_eff": round(trades * step / h, 1),
    }


def split(idxs):
    a, b = int(len(idxs) * 0.6), int(len(idxs) * 0.8)
    return idxs[:a], idxs[a:b], idxs[b:]


def horizon_returns(ser: Series, h):
    return [ser.c[i + h] / ser.c[i] - 1 for i in range(0, ser.n - h, max(1, h // 2))]


def distribution(rets):
    if len(rets) < 30:
        return None
    s = sorted(rets)
    q = lambda f: s[min(len(s) - 1, max(0, int(f * (len(s) - 1))))]
    abs_s = sorted(abs(x) for x in rets)
    return {"q10": q(0.10), "q90": q(0.90), "med_abs": abs_s[len(abs_s) // 2]}


def new_state(h):
    return {
        "horizon": h,
        "params": default_params(h),
        "status": "baseline",          # baseline = not yet statistically accepted
        "metrics": None,
        "dist": None,
        "updated": None,
        "events": [],
        "approvals": [],
        "live": {"hits": 0, "total": 0, "recent": []},
    }


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def evaluate_horizon(candles, h, state):
    """Walk-forward evaluate; adopt a better candidate only if the gate passes."""
    ser = Series(candles)
    idxs, step = sample_indices(ser.n, h)
    if len(idxs) < 200:
        state["events"].insert(0, {"t": _now(), "result": "skipped", "note": "بيانات غير كافية"})
        del state["events"][12:]
        return state
    tr, va, te = split(idxs)

    cur = state["params"]
    cur_m = {k: run_eval(ser, cur, h, ix, step) for k, ix in (("train", tr), ("val", va), ("test", te))}

    best, best_m, best_score = None, None, -1.0
    for p in candidate_grid(h):
        m_tr = run_eval(ser, p, h, tr, step)
        m_va = run_eval(ser, p, h, va, step)
        if m_tr["trades"] < MIN_TRAIN_TRADES or m_va["trades"] < MIN_VAL_TRADES:
            continue
        score = min(m_tr["acc"], m_va["acc"])      # robust: must hold in both periods
        if score > best_score:
            best, best_score = p, score
            best_m = {"train": m_tr, "val": m_va}
    # The test period is touched only once, for the single selected candidate.
    event = {"t": _now(), "result": "kept", "note": "لا مرشح اجتاز شروط القبول"}
    if best is not None:
        best_m["test"] = run_eval(ser, best, h, te, step)
        t = best_m["test"]
        passed = (
            best_m["val"]["acc"] >= MIN_ACC
            and t["trades"] >= MIN_TEST_TRADES
            and t["acc"] is not None
            and t["acc"] >= MIN_ACC
        )
        cur_test_acc = cur_m["test"]["acc"] or 0.0
        beats = state["status"] != "accepted" or t["acc"] is None or t["acc"] >= cur_test_acc + BEAT_CURRENT_BY
        same = best == cur
        if passed and beats:
            newly = (not same) or state["status"] != "accepted"
            state["params"], state["status"], state["metrics"] = best, "accepted", best_m
            if newly:
                state.setdefault("approvals", []).insert(0, {
                    "t": _now(), "params": best,
                    "val_acc": best_m["val"]["acc"], "test_acc": t["acc"], "test_trades": t["trades"],
                })
                del state["approvals"][30:]
            event = {
                "t": _now(), "result": "applied" if not same else "confirmed",
                "note": f"اجتاز الاختبار: دقة خارج العينة {t['acc']*100:.1f}% على {t['trades']} إشارة",
            }
        else:
            state["metrics"] = cur_m
            event = {
                "t": _now(), "result": "rejected",
                "note": f"أفضل مرشح لم يجتز الاختبار (اختبار {('%.1f' % (t['acc']*100)) if t['acc'] is not None else '—'}%، "
                        f"إشارات {t['trades']}) فبقي النموذج الحالي",
            }
    else:
        state["metrics"] = cur_m

    state["dist"] = distribution(horizon_returns(ser, h))
    state["updated"] = _now()
    state["events"].insert(0, event)
    del state["events"][12:]
    return state


def forecast(candles, h, state, price=None):
    """Forecast from the latest CLOSED candles (pass candles without the live one)."""
    ser = Series(candles)
    i = ser.n - 1
    p = state["params"]
    d, s = direction_at(ser, p, i)
    entry = price or ser.c[i]
    dist = state.get("dist") or distribution(horizon_returns(ser, h)) or {"q10": -0.002, "q90": 0.002, "med_abs": 0.001}

    m = state.get("metrics") or {}
    hits = sum((m.get(k) or {}).get("hits", 0) for k in ("val", "test"))
    n = sum((m.get(k) or {}).get("trades", 0) for k in ("val", "test"))
    p_hit = (hits + 20) / (n + 40)               # shrink toward 50%
    accepted = state["status"] == "accepted"

    if d == 0:
        label = "لا إشارة"
    else:
        if accepted:
            label = "صعود محتمل" if d > 0 else "هبوط محتمل"
        else:
            label = "ميل صاعد (غير معتمد)" if d > 0 else "ميل هابط (غير معتمد)"
    prob_up = 0.5 if d == 0 else (p_hit if d > 0 else 1 - p_hit)
    if d == 0:
        conf = "—"
    elif accepted and p_hit >= 0.54:
        conf = "متوسطة"
    elif accepted:
        conf = "ضعيفة"
    else:
        conf = "غير معتمدة إحصائياً"

    move = dist["med_abs"]
    return {
        "horizon": h,
        "direction": d,
        "label": label,
        "prob_up": round(prob_up, 4),
        "prob_down": round(1 - prob_up, 4),
        "confidence": conf,
        "model_status": state["status"],
        "entry": entry,
        "target": entry * (1 + d * move) if d else None,
        "expected_move_pct": round(move * 100, 3),
        "range_low": entry * (1 + dist["q10"]),
        "range_high": entry * (1 + dist["q90"]),
        "score": round(s, 3),
        "params": p,
        "metrics": state.get("metrics"),
        "updated": state.get("updated"),
        "live": state["live"],
        "events": state["events"][:6],
        "approvals": state.get("approvals", [])[:10],
        "candle_time": ser.t[i],
    }
