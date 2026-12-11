import os
from pathlib import Path
from typing import Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

load_dotenv()
app = FastAPI(title="Bitcoin Futures Lab", version="0.2.0")
BASE = Path(__file__).parent
STATIC_DIR = BASE / "static"
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

BYBIT = "https://api.bybit.com"
COINGLASS = "https://open-api-v4.coinglass.com"
INTERVALS = {"1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30", "1h": "60", "4h": "240"}
INTERVAL_MS = {"1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000, "4h": 14_400_000}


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
            response = await client.get(f"{BYBIT}/v5/market/kline", params=params)
            response.raise_for_status()
            payload = response.json()
        if payload.get("retCode") != 0:
            raise HTTPException(502, f"Bybit market data error: {payload.get('retMsg', 'unknown error')}")
        raw = payload.get("result", {}).get("list", [])
        step = INTERVAL_MS[interval]
        result = [{
            "time": int(int(row[0]) // 1000),
            "open": float(row[1]),
            "high": float(row[2]),
            "low": float(row[3]),
            "close": float(row[4]),
            "volume": float(row[5]),
            "closeTime": int(row[0]) + step - 1,
            "quoteVolume": float(row[6]),
            "trades": None
        } for row in raw]
        result.sort(key=lambda candle: candle["time"])
        return result
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Bybit market data unavailable: {exc}") from exc


@app.get("/api/ticker")
async def ticker():
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.get(
                f"{BYBIT}/v5/market/tickers",
                params={"category": "linear", "symbol": "BTCUSDT"}
            )
            response.raise_for_status()
            payload = response.json()
        if payload.get("retCode") != 0:
            raise HTTPException(502, f"Bybit ticker error: {payload.get('retMsg', 'unknown error')}")
        rows = payload.get("result", {}).get("list", [])
        if not rows:
            raise HTTPException(502, "Bybit returned no BTCUSDT ticker data")
        return {"symbol": "BTCUSDT", "price": rows[0]["lastPrice"], "source": "Bybit linear perpetual"}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Bybit ticker unavailable: {exc}") from exc


@app.get("/api/coinglass/open-interest")
async def coinglass_open_interest():
    key = os.getenv("COINGLASS_API_KEY", "").strip()
    if not key:
        raise HTTPException(424, "CoinGlass API key not configured. Add COINGLASS_API_KEY as a server environment variable.")
    headers = {"accept": "application/json", "CG-API-KEY": key}
    params = {"exchange": "Bybit", "symbol": "BTCUSDT", "interval": "1h"}
    async with httpx.AsyncClient(timeout=15) as client:
        try:
            response = await client.get(f"{COINGLASS}/api/futures/open-interest", headers=headers, params=params)
            if response.status_code >= 400:
                raise HTTPException(response.status_code, f"CoinGlass returned HTTP {response.status_code}: check API plan and endpoint docs.")
            return response.json()
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(502, f"CoinGlass request failed: {exc}") from exc
