# Bitcoin Futures Lab (BTCUSDT)

Arabic-first research dashboard for Bybit USDT linear perpetual futures. It is a research and paper-trading tool, **not an automated trading bot**.

## Included
- Live BTCUSDT price via Bybit v5 public WebSocket (`tickers.BTCUSDT`), with REST `/api/ticker` fallback every 5s.
- Historical candles from Bybit v5 public REST API (1m/3m/5m/15m/30m/1h/4h, max 1000 per request). No API key needed.
- TradingView chart widget for chart visualization. The widget is embedded; this app does **not** claim to obtain TradingView market data through a private TradingView API.
- Optional CoinGlass API proxy for derivatives metrics. Add your CoinGlass API key server-side in `.env`.
- EMA/VWAP/ATR-based illustrative signal logic, stop/target calculator, fee/slippage-aware backtest.
- Walk-forward strategy evaluation script that only recommends a candidate when out-of-sample results beat the baseline under configured rules.
- No exchange trading keys, no order execution, and no real-money trading by default.

## Important reality check
No software can promise future accuracy or improve merely by running. The adaptive module evaluates candidates on separate out-of-sample data and logs whether a candidate meets thresholds. It does not guarantee profits. Backtests can be misleading due to overfitting, missing order-book effects, funding, latency, liquidation rules, and execution differences.

## Run locally
Requires Python 3.11+.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app:app --reload
```
Open http://127.0.0.1:8000

## CoinGlass
Create a CoinGlass API key and put it in `.env`:
```
COINGLASS_API_KEY=your_key_here
```
The API is optional. Endpoint availability, plan permissions, quotas, and response schema can change. The proxy currently requests open-interest data using CoinGlass API v4; if your plan uses a different endpoint, update `app.py` to match the official API docs for your account. The key stays on the server and is never placed in browser code.

## Backtest
The browser backtest uses fetched historical candles and user-entered assumptions for taker fees and slippage. Treat results as approximate: it does not simulate full order-book fills, funding payments, liquidation, or all exchange rules.

## Periodic evaluation (manual/scheduled)
```bash
python adaptive.py
```
This downloads recent historical candles, splits them chronologically into train/validation/test periods, tests a small set of transparent EMA parameters, and writes `data/evaluation_report.json`. It does not silently replace a live strategy. Review the report before using any candidate. Run it on a scheduler (GitHub Actions or a server cron) if desired. Never put secrets in a public repository.

## Deploy to GitHub
1. Create a new repository on GitHub.
2. Upload the contents of this ZIP or push the folder with Git.
3. For a live app (a `render.yaml` is included for Render), deploy the Python service to a Python host (Render, Railway, Fly.io, or your own server). **GitHub Pages alone cannot run FastAPI or keep a CoinGlass API key secret.**
4. Add `COINGLASS_API_KEY` as a secret environment variable on the host.
5. Bybit public market data needs no key (note: Bybit may block some hosting regions/IPs). Do not add exchange API keys. This project intentionally has no trade-execution credentials.

## Sources
- Bybit v5 Kline: https://bybit-exchange.github.io/docs/v5/market/kline
- Bybit v5 Tickers: https://bybit-exchange.github.io/docs/v5/market/tickers
- Bybit v5 WebSocket: https://bybit-exchange.github.io/docs/v5/ws/connect
- CoinGlass API docs: https://docs.coinglass.com/
- TradingView widgets: https://www.tradingview.com/widget/

## API check
`/api/health`, `/api/ticker`, `/api/klines?interval=1m&limit=50`

## Disclaimer
Educational and research software. Not financial advice. Futures and leverage can cause rapid losses. Use paper trading first.
