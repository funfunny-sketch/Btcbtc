"""
Setup scanner: finds *meaningful* futures trades and shows only validated ones.

Idea (how serious bots / strategy-alert tools work)
- A "setup" is a rule (breakout, squeeze release, reversal, pullback) on 5-minute candles.
- Each setup is back-tested with TRIPLE-BARRIER outcomes:
    target  = price move needed for >= `profit`% net profit on margin at leverage L
    stop    = 10% or 20% loss of margin (price distance = pct / L)
    time    = max holding time (1h / 2h / 4h); exit at market if neither is hit
  Fees + slippage are subtracted. If target and stop are touched inside one candle
  the stop is assumed (conservative).
- Chronological train / validation / test split. A setup is *accepted* only if it
  makes money after costs in all three periods with enough trades. Otherwise it is
  never shown. When nothing is accepted the app says "no trade" - by design.
- Accepted setups are watched live; every issued trade is written to a ledger and
  later resolved with the same barrier rules (forward test).

Nothing here guarantees profit. Past results can fail in new market conditions, and
with many candidates tested some can pass by luck: the live ledger is the real judge.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone

import model

COST = model.ROUND_TRIP_COST            # fees + slippage, fraction of notional (round trip)
WARM = 210                              # bars skipped for indicator warm-up
HOLD_BARS = {12: "1h", 24: "2h", 48: "4h"}   # 5-minute bars
STOP_MARGIN_PCT = (10, 20)              # stop-loss as % of margin
LEVERAGES = (25, 50, 75, 100)

MIN_TRAIN, MIN_VAL, MIN_TEST, MIN_TOTAL = 10, 6, 6, 30


# --------------------------------------------------------------- indicators
def rsi_series(c, n=14):
    out = [50.0] * len(c)
    if len(c) <= n:
        return out
    gain = loss = 0.0
    for i in range(1, n + 1):
        d = c[i] - c[i - 1]
        gain += max(d, 0)
        loss += max(-d, 0)
    gain, loss = gain / n, loss / n
    for i in range(n, len(c)):
        if i > n:
            d = c[i] - c[i - 1]
            gain = (gain * (n - 1) + max(d, 0)) / n
            loss = (loss * (n - 1) + max(-d, 0)) / n
        out[i] = 100.0 if loss == 0 else 100 - 100 / (1 + gain / loss)
    return out


class Bars:
    def __init__(self, candles):
        self.t = [x["time"] for x in candles]
        self.o = [x["open"] for x in candles]
        self.h = [x["high"] for x in candles]
        self.l = [x["low"] for x in candles]
        self.c = [x["close"] for x in candles]
        self.v = [x["volume"] for x in candles]
        self.n = len(self.c)
        self.atr = model.atr_series(self.h, self.l, self.c)
        self.rsi = rsi_series(self.c)
        self.e50 = model.ema(self.c, 50)
        self.e200 = model.ema(self.c, 200)
        n = self.n
        # volume ratio vs previous 20-bar average
        self.vr = [1.0] * n
        run = 0.0
        for i in range(n):
            if i >= 20:
                self.vr[i] = self.v[i] / (run / 20 or 1e-9)
                run -= self.v[i - 20]
            run += self.v[i]
        # Bollinger (20, 2)
        self.mid, self.up, self.lo, self.bw = [0.0] * n, [0.0] * n, [0.0] * n, [0.0] * n
        for i in range(19, n):
            w = self.c[i - 19:i + 1]
            m = sum(w) / 20
            sd = math.sqrt(sum((x - m) ** 2 for x in w) / 20)
            self.mid[i], self.up[i], self.lo[i] = m, m + 2 * sd, m - 2 * sd
            self.bw[i] = (4 * sd) / m if m else 0
        # squeeze rank of bandwidth vs the previous 200 bars (0..100)
        self.rank = [100.0] * n
        for i in range(219, n):
            win = self.bw[i - 200:i]
            self.rank[i] = 100.0 * sum(1 for x in win if x < self.bw[i]) / 200
        self._dc = {}

    def donchian(self, N):
        if N not in self._dc:
            hh, ll = [0.0] * self.n, [0.0] * self.n
            for i in range(N, self.n):
                hh[i] = max(self.h[i - N:i])
                ll[i] = min(self.l[i - N:i])
            self._dc[N] = (hh, ll)
        return self._dc[N]


# ------------------------------------------------------------------ setups
def setup_grid():
    for n in (24, 48, 96):
        for vol in (1.3, 2.0):
            yield "donchian", {"n": n, "vol": vol}
    for rk in (10, 20):
        yield "squeeze", {"rank": rk}
    for rs in (20, 15):
        yield "reversal", {"rsi": rs}
    for rs in (40, 35):
        yield "pullback", {"rsi": rs}


def signal_at(b: Bars, kind, p, i):
    if i < WARM:
        return 0
    c = b.c[i]
    if kind == "donchian":
        hh, ll = b.donchian(p["n"])
        if b.vr[i] >= p["vol"]:
            if c > hh[i]:
                return 1
            if c < ll[i]:
                return -1
    elif kind == "squeeze":
        if b.rank[i - 1] <= p["rank"]:
            if c > b.up[i]:
                return 1
            if c < b.lo[i]:
                return -1
    elif kind == "reversal":
        if b.l[i] < b.lo[i] and c > b.o[i] and b.rsi[i] <= p["rsi"]:
            return 1
        if b.h[i] > b.up[i] and c < b.o[i] and b.rsi[i] >= 100 - p["rsi"]:
            return -1
    elif kind == "pullback":
        if b.e50[i] > b.e200[i] and c > b.e50[i] and b.rsi[i - 1] < p["rsi"] <= b.rsi[i]:
            return 1
        if b.e50[i] < b.e200[i] and c < b.e50[i] and b.rsi[i - 1] > 100 - p["rsi"] >= b.rsi[i]:
            return -1
    return 0


def setup_label(kind, p):
    return {
        "donchian": f"اختراق قمة/قاع {p.get('n')} شمعة بحجم ≥ {p.get('vol')}×" if p else "اختراق",
        "squeeze": f"انفجار بعد انضغاط التذبذب (أدنى {p.get('rank')}%)" if p else "انضغاط",
        "reversal": f"انعكاس من تشبّع (RSI {p.get('rsi')})" if p else "انعكاس",
        "pullback": f"عودة مع الاتجاه (RSI {p.get('rsi')})" if p else "ارتداد",
    }[kind]


# ---------------------------------------------------------- triple barrier
def targets(lev, profit_pct, stop_margin_pct):
    T = profit_pct / 100 / lev + COST          # price move for >= profit% NET of costs
    S = stop_margin_pct / 100 / lev            # price distance of the stop
    return T, S


def outcome(b: Bars, i, d, T, S, H):
    """Returns (result, price_return). Needs i+H <= n-1 (caller checks)."""
    e = b.c[i]
    tgt, stp = e * (1 + d * T), e * (1 - d * S)
    for j in range(i + 1, i + H + 1):
        if d > 0:
            hit_t, hit_s = b.h[j] >= tgt, b.l[j] <= stp
        else:
            hit_t, hit_s = b.l[j] <= tgt, b.h[j] >= stp
        if hit_s:
            return "stop", -S
        if hit_t:
            return "target", T
    return "time", d * (b.c[i + H] / e - 1)


def pnl_margin_pct(ret, lev):
    return (ret - COST) * lev * 100          # = dollars per $100 margin


def run_range(b: Bars, sig, lo, hi, T, S, H, lev):
    n = w = s = tm = 0
    tot = 0.0
    i = lo
    while i < hi:
        d = sig[i]
        if d and i + H <= b.n - 1:
            res, ret = outcome(b, i, d, T, S, H)
            n += 1
            w += res == "target"
            s += res == "stop"
            tm += res == "time"
            tot += pnl_margin_pct(ret, lev)
            i += H                              # no overlapping trades
        else:
            i += 1
    return {"n": n, "wins": w, "stops": s, "timeouts": tm,
            "win_rate": round(w / n, 4) if n else None,
            "avg_pnl": round(tot / n, 3) if n else None}


def scan_history(b: Bars, lev, profit_pct):
    """Evaluate every candidate; return accepted ones (best first) and diagnostics."""
    if b.n < 2000:
        return [], {"tested": 0, "note": "بيانات تاريخية غير كافية"}
    sigs = {}
    for kind, p in setup_grid():
        sigs[(kind, tuple(sorted(p.items())))] = (kind, p, [signal_at(b, kind, p, i) for i in range(b.n)])
    usable = b.n - max(HOLD_BARS) - 1
    a = WARM + int((usable - WARM) * 0.5)
    v = WARM + int((usable - WARM) * 0.75)
    cands = []
    for key, (kind, p, sig) in sigs.items():
        for H in HOLD_BARS:
            for sm in STOP_MARGIN_PCT:
                T, S = targets(lev, profit_pct, sm)
                tr = run_range(b, sig, WARM, a, T, S, H, lev)
                va = run_range(b, sig, a, v, T, S, H, lev)
                if tr["n"] < MIN_TRAIN or va["n"] < MIN_VAL or tr["avg_pnl"] <= 0 or va["avg_pnl"] <= 0:
                    continue
                cands.append((min(tr["avg_pnl"], va["avg_pnl"]), kind, p, H, sm, T, S, tr, va, sig))
    cands.sort(key=lambda x: x[0], reverse=True)
    accepted = []
    for score, kind, p, H, sm, T, S, tr, va, sig in cands[:6]:       # test period looked at only for top 6
        te = run_range(b, sig, v, usable, T, S, H, lev)
        total = tr["n"] + va["n"] + te["n"]
        if te["n"] >= MIN_TEST and te["avg_pnl"] is not None and te["avg_pnl"] > 0 and total >= MIN_TOTAL:
            wins = tr["wins"] + va["wins"] + te["wins"]
            accepted.append({
                "id": f"{kind}-{'-'.join(str(x) for x in p.values())}-{H}-{sm}",
                "kind": kind, "params": p, "label": setup_label(kind, p),
                "hold_bars": H, "hold_label": HOLD_BARS[H], "stop_margin_pct": sm,
                "T": T, "S": S,
                "metrics": {"train": tr, "val": va, "test": te, "trades": total,
                            "win_rate": round(wins / total, 4),
                            "avg_pnl": round((tr["avg_pnl"] * tr["n"] + va["avg_pnl"] * va["n"] + te["avg_pnl"] * te["n"]) / total, 3)},
            })
    best = {}
    for a in accepted:                       # same rule+hold with 10% and 20% stop -> keep the better
        k = (a["kind"], tuple(sorted(a["params"].items())), a["hold_bars"])
        if k not in best or a["metrics"]["avg_pnl"] > best[k]["metrics"]["avg_pnl"]:
            best[k] = a
    accepted = sorted(best.values(), key=lambda a: a["metrics"]["avg_pnl"], reverse=True)
    diag = {"tested": len(sigs) * len(HOLD_BARS) * len(STOP_MARGIN_PCT), "passed_train_val": len(cands)}
    return accepted, diag


# --------------------------------------------------------------- live part
def per_100(entry, d, T, S):
    """P/L in dollars for $100 margin at several leverages, same prices."""
    rows = []
    for L in LEVERAGES:
        rows.append({
            "lev": L,
            "win": round((T - COST) * L * 100, 1),
            "loss_stop": round(-(S + COST) * L * 100, 1),
            "liq_pct": round(100 / L, 2),             # approx. price move to liquidation
        })
    return rows


def make_trade(b: Bars, setup, d, price, lev):
    T, S = setup["T"], setup["S"]
    e = price
    S10 = (10 / 100 / lev)
    S20 = (20 / 100 / lev)
    return {
        "setup_id": setup["id"], "label": setup["label"], "direction": d,
        "side": "BUY" if d > 0 else "SELL",
        "entry": e, "target": e * (1 + d * T),
        "stop": e * (1 - d * S), "stop10": e * (1 - d * S10), "stop20": e * (1 - d * S20),
        "target_pct": round(T * 100, 3), "stop_pct": round(S * 100, 3),
        "hold_bars": setup["hold_bars"], "hold_label": setup["hold_label"],
        "exit_by": int(b.t[-1] + 300 + setup["hold_bars"] * 300),
        "net_profit_margin_pct": round((T - COST) * lev * 100, 1),
        "loss_margin_pct": round(-(S + COST) * lev * 100, 1),
        "per100": per_100(e, d, T, S),
        "metrics": setup["metrics"], "lev": lev,
        "bar_time": b.t[-1], "bar_close": b.c[-1],
    }


def live_signals(b: Bars, accepted, lev, price):
    out = []
    i = b.n - 1
    for s in accepted:
        d = signal_at(b, s["kind"], s["params"], i)
        if d:
            out.append(make_trade(b, s, d, price, lev))
    out.sort(key=lambda t: t["metrics"]["avg_pnl"], reverse=True)
    return out


def watch_triggers(b: Bars, accepted, lev):
    """Pre-computed conditional orders for donchian setups: where a trade WOULD trigger."""
    out, seen = [], set()
    for s in accepted:
        if s["kind"] != "donchian":
            continue
        hh, ll = b.donchian(s["params"]["n"])
        i = b.n - 1
        # next bar will compare its close with the max/min of the last N bars incl. current bar
        up = max(b.h[i - s["params"]["n"] + 1:i + 1])
        dn = min(b.l[i - s["params"]["n"] + 1:i + 1])
        for d, trig in ((1, up), (-1, dn)):
            key = (d, round(trig, 1))
            if key in seen:
                continue
            seen.add(key)
            T, S = s["T"], s["S"]
            out.append({
                "setup_id": s["id"], "label": s["label"], "side": "BUY" if d > 0 else "SELL",
                "trigger": trig, "target": trig * (1 + d * T), "stop": trig * (1 - d * S),
                "hold_label": s["hold_label"], "need_volume": f"{s['params']['vol']}×",
                "win_rate": s["metrics"]["win_rate"], "avg_pnl": s["metrics"]["avg_pnl"],
            })
    return out


def resolve_trade(b: Bars, tr, lev_pnl=True):
    """Resolve a ledger trade against candles after its signal bar. Returns updated dict or None if still open."""
    try:
        i = b.t.index(tr["bar_time"])
    except ValueError:
        return None
    H = tr["hold_bars"]
    if i + H > b.n - 1:
        # still running: check early exit on target/stop so far
        d, e = tr["direction"], tr["bar_close"]
        tgt, stp = tr["target"], tr["stop"]
        for j in range(i + 1, b.n):
            if d > 0:
                ht, hs = b.h[j] >= tgt, b.l[j] <= stp
            else:
                ht, hs = b.l[j] <= tgt, b.h[j] >= stp
            if hs or ht:
                res, ret = ("stop", -tr["stop_pct"] / 100) if hs else ("target", tr["target_pct"] / 100)
                return {**tr, "status": res, "pnl": round(pnl_margin_pct(ret, tr["lev"]), 1)}
        return None
    d = tr["direction"]
    T, S = tr["target_pct"] / 100, tr["stop_pct"] / 100
    res, ret = outcome(b, i, d, T, S, H)
    return {**tr, "status": res, "pnl": round(pnl_margin_pct(ret, tr["lev"]), 1)}


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")
