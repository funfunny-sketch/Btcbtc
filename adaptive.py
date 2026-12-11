"""
Transparent walk-forward evaluation; does NOT auto-deploy a new strategy.
Run: python adaptive.py
"""
import json, os
from pathlib import Path
from datetime import datetime, timezone
import httpx
import pandas as pd
import numpy as np

OUT = Path("data")
OUT.mkdir(exist_ok=True)
URL = "https://api.bybit.com/v5/market/kline"

def fetch():
    rows=[]
    end=None
    # Pull several pages of 1m candles from Bybit linear perpetuals (public, no key).
    for _ in range(8):
        params={"category":"linear","symbol":"BTCUSDT","interval":"1","limit":1000}
        if end is not None: params["end"]=end
        r=httpx.get(URL,params=params,timeout=20); r.raise_for_status()
        payload=r.json()
        if payload.get("retCode")!=0:
            raise RuntimeError(f"Bybit error: {payload.get('retMsg')}")
        page=payload["result"]["list"]  # newest first
        if not page: break
        page=sorted(page,key=lambda x:int(x[0]))
        rows=page+rows
        end=int(page[0][0])-1
        if len(rows)>=8000: break
    df=pd.DataFrame(rows,columns=["ms","open","high","low","close","volume","turnover"])
    df["ms"]=df["ms"].astype("int64")
    df=df.drop_duplicates("ms").sort_values("ms")
    for c in ["open","high","low","close","volume"]: df[c]=df[c].astype(float)
    return df.reset_index(drop=True)

def run_strategy(df, fast, slow, fee_bps=5, slip_bps=2):
    c=df.close
    ef=c.ewm(span=fast,adjust=False).mean()
    es=c.ewm(span=slow,adjust=False).mean()
    # Signal formed at candle close; position applies to next candle return to reduce look-ahead.
    sig=np.where(ef>es,1,np.where(ef<es,-1,0))
    pos=pd.Series(sig).shift(1).fillna(0).to_numpy()
    ret=c.pct_change().fillna(0).to_numpy()
    changes=np.abs(np.diff(np.r_[0,pos]))
    costs=changes*(fee_bps+slip_bps)/10000
    net=pos*ret-costs
    equity=np.cumprod(1+net)
    peak=np.maximum.accumulate(equity)
    dd=equity/peak-1
    return {
        "net_return_pct": round(float((equity[-1]-1)*100),3),
        "max_drawdown_pct": round(float(dd.min()*100),3),
        "trades_proxy": int((changes>0).sum()),
        "win_candle_pct": round(float((net[net!=0]>0).mean()*100),2) if (net!=0).any() else 0
    }

def main():
    df=fetch()
    n=len(df)
    if n<3000: raise RuntimeError("Not enough candles to run walk-forward evaluation.")
    train=df.iloc[:int(n*.6)].reset_index(drop=True)
    valid=df.iloc[int(n*.6):int(n*.8)].reset_index(drop=True)
    test=df.iloc[int(n*.8):].reset_index(drop=True)
    candidates=[]
    for fast in [5,8,10,12,16]:
        for slow in [20,24,30,36,48]:
            if fast>=slow: continue
            tr=run_strategy(train,fast,slow)
            va=run_strategy(valid,fast,slow)
            te=run_strategy(test,fast,slow)
            candidates.append({"fast_ema":fast,"slow_ema":slow,"train":tr,"validation":va,"test":te})
    baseline=run_strategy(test,10,30)
    candidates.sort(key=lambda x: (x["validation"]["net_return_pct"],x["validation"]["max_drawdown_pct"]), reverse=True)
    best=candidates[0]
    # Conservative acceptance gate: positive OOS return, better than baseline and drawdown not worse by > 1pp.
    accepted=(
        best["test"]["net_return_pct"] > 0 and
        best["test"]["net_return_pct"] > baseline["net_return_pct"] and
        best["test"]["max_drawdown_pct"] >= baseline["max_drawdown_pct"]-1.0
    )
    report={
        "generated_at":datetime.now(timezone.utc).isoformat(),
        "symbol":"BTCUSDT","interval":"1m","candles":n,
        "assumptions":{"fee_bps_each_side":5,"slippage_bps_each_side":2,"funding_included":False,"orderbook_simulation":False},
        "baseline_test":baseline,"best_candidate":best,
        "candidate_accepted_for_human_review":bool(accepted),
        "warning":"Small grid search on recent data is vulnerable to regime changes and overfitting. Acceptance is not a guarantee and does not change any live strategy."
    }
    (OUT/"evaluation_report.json").write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
if __name__=="__main__": main()
