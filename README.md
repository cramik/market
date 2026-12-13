# market

Tracks one number, the S&P 500 E-mini (ES) futures price, across ~40 venues at once:
S&P and SPY perps, tokenised SPY on CEXes and DEXes, on-chain pools, broker CFDs,
Polymarket, Kalshi and TradingView. Every venue is converted into ES points, so you can
see who is fast, who lags and who is simply wrong.

There are two dashboards over the same venue list:

| | Live (Python) | Static (browser) |
|---|---|---|
| Run | `python dashboard.py` → http://127.0.0.1:8765/ | https://cramik.github.io/market/ |
| Feeds | Python threads, pushed to the page over a local websocket | the page connects to every venue itself, no server |
| Venues | all | all except TradingView, Kalshi, PrimeXBT and Eightcap (browsers can't reach them) |
| ES anchor | TradingView CME tape | impliedopen.com futures price |
| Update rate | `--hz` (default 10/s) | header button `rate · h`: every display frame, or a fixed rate |

## Files

| File | What it is |
|---|---|
| `futures_tracker.py` | Venue feeds, normalisation to ES points, consensus, reference ranking. Also a console table: `python futures_tracker.py` |
| `dashboard.py` | Local web UI (tiles + `/overlay` chart) fed by the tracker |
| `static_engine.js` | Browser port of the feeds and snapshot maths, used by the static build |
| `build_static.py` | Wraps dashboard.py's pages around the engine → `static/index.html`, `static/overlay.html` |
| `.github/workflows/pages.yml` | Builds the static pages and deploys them to GitHub Pages |
| `spx_tracker.py`, `score_open.py`, `backtest*.py` | Earlier cash-open scoring and backtests |

## Setup

```
pip install -r requirements.txt
cp .env.example .env        # optional: ALCHEMY_KEY for the keyed pool RPCs
python dashboard.py
```

Keys live only in `.env` (gitignored). An environment variable of the same name takes
precedence. Without a key, the pool rows use public RPC nodes. The static build never
contains a key.

## Reference ranking

`dev` on every row is measured from the reference: the first live venue in `REF_RANK`
(`futures_tracker.py`), which is B2-SPXUSD, EC-SPX500, CAP-US500, POLY-PERP, KALSHI, then
BITGET (from personal cash session testing, potentially less accurate in aftermarket). If none of them is live, the freshest venue that agrees with the consensus is used.

## Publishing the static site

`.github/workflows/pages.yml` runs `build_static.py` and deploys the result to
https://cramik.github.io/market/ on every push to `main`, on demand from the Actions tab,
and daily on Jan 2-10 so the year-to-date base (the prior year's last ES close, fetched at
build time) rolls over. `data/` (captures, logs, backtest inputs) and `static/` (local build output) are not
committed.
