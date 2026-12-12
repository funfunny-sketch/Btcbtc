# Bitcoin Futures Lab (BTCUSDT)

Arabic-first research dashboard for Bybit USDT linear perpetual futures. It is a research and paper-trading tool, **not an automated trading bot**.

## Included
- Live BTCUSDT price via Bybit v5 public WebSocket (`tickers.BTCUSDT`), with REST `/api/ticker` fallback every 5s.
- Historical candles from Bybit v5 public REST API (1m/3m/5m/15m/30m/1h/4h, max 1000 per request). No API key needed.
- TradingView chart widget for chart visualization. The widget is embedded; this app does **not** claim to obtain TradingView market data through a private TradingView API.
- Free derivatives metrics from Bybit (OI, funding, long/short, basis) and a self-evaluating 5/15/30-minute forecast.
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
cp .env.example .env   # optional
uvicorn app:app --reload
```
Open http://127.0.0.1:8000

## Derivatives data (free, no key)
`/api/derivatives` returns open interest, 1h OI change, funding rate, long/short ratio, basis and 24h turnover from Bybit's public API.

## Forecast (5 / 15 / 30 minutes)
`/api/forecast?horizon=5|15|30` returns direction, probability, expected move and range. The model (`model.py`) is a transparent EMA + momentum rule on 1-minute candles.
- **Self-improvement with a gate:** every 20 minutes (`EVAL_EVERY_SEC`) a grid of parameter sets is walk-forward tested on separate train / validation / test periods. A candidate is **applied only if it passes** (validation and test accuracy >= 52%, >= 25 test signals, and it beats the current model); otherwise the current model is kept and the rejection is logged (`/api/model`).
- **Honest probabilities:** the shown probability is the measured out-of-sample hit rate shrunk toward 50%. Live predictions are also recorded and checked against real prices ("live accuracy").
- On Render's free plan the service sleeps when idle and its disk is ephemeral, so the learned state and live statistics reset on restart.
- Short-horizon BTC direction is close to a coin flip. No accuracy is guaranteed.

## Backtest
The browser backtest uses fetched historical candles and user-entered assumptions for taker fees and slippage. Treat results as approximate: it does not simulate full order-book fills, funding payments, liquidation, or all exchange rules.

## Periodic evaluation (manual/scheduled)
```bash
pip install -r requirements-adaptive.txt
python adaptive.py
```
This downloads recent historical candles, splits them chronologically into train/validation/test periods, tests a small set of transparent EMA parameters, and writes `data/evaluation_report.json`. It does not silently replace a live strategy. Review the report before using any candidate. Run it on a scheduler (GitHub Actions or a server cron) if desired. Never put secrets in a public repository.

## Deploy to GitHub
1. Create a new repository on GitHub.
2. Upload the contents of this ZIP or push the folder with Git.
3. For a live app (a `render.yaml` is included for Render), deploy the Python service to a Python host (Render, Railway, Fly.io, or your own server). **GitHub Pages alone cannot run FastAPI or run the background model.**
4. No secrets are required.
5. Bybit public market data needs no key (note: Bybit may block some hosting regions/IPs). Do not add exchange API keys. This project intentionally has no trade-execution credentials.

## Sources
- Bybit v5 Kline: https://bybit-exchange.github.io/docs/v5/market/kline
- Bybit v5 Tickers: https://bybit-exchange.github.io/docs/v5/market/tickers
- Bybit v5 WebSocket: https://bybit-exchange.github.io/docs/v5/ws/connect
- Bybit v5 Open Interest: https://bybit-exchange.github.io/docs/v5/market/open-interest
- Bybit v5 Long/Short ratio: https://bybit-exchange.github.io/docs/v5/market/long-short-ratio
- TradingView widgets: https://www.tradingview.com/widget/

## API check
`/api/health`, `/api/ticker`, `/api/klines?interval=1m&limit=50`

## Disclaimer
Educational and research software. Not financial advice. Futures and leverage can cause rapid losses. Use paper trading first.

## Scanner v2 (validated high-profit setups)
`/api/scan?lev=25&profit=30` (see `scanner.py`). Rule-based setups (volume breakout, squeeze release, exhaustion reversal, trend pullback) on 5m candles are back-tested with triple-barrier outcomes (target = net profit >= `profit`% of margin at leverage `lev`, stop = 10%/20% of margin, time limit 1h/2h/4h) after fees+slippage, on separate train/validation/test periods. Only setups profitable in all three are shown; otherwise the app says "no trade". Issued trades are logged in a live ledger and resolved automatically (forward test). Nothing is guaranteed; leverage can liquidate quickly.
