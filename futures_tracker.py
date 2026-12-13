#!/usr/bin/env python3
"""
futures_tracker.py -- Track ONE number (the S&P 500 E-mini futures price) across
five venues at once, and measure each venue's speed, lag and error against the
fastest live source.

Why futures: ES trades ~23h/day (Globex), so overnight -- with cash SPX/SPY shut --
there is still a live tape while the venues that quote it (binary markets, perps)
are thin. Low volume = wide books and slow updates, which is exactly the regime
where you can see who is fast, who lags and who is simply wrong.

Transport per venue (probed, fastest working path for each):

  KALSHI     KXUS500PERP          REST GET external-api/trade-api/v2/margin/markets/
                                  with a keep-alive urllib3 pool -> ~350-500 ms.
                                  The public WS (api.elections.kalshi.com/trade-api/
                                  ws/v2) returns 401 without an API key, and
                                  external-api has no /ws/v2, so REST is the floor.
                                  Gives ms-precision settlement_mark_price.ts_ms,
                                  the best exchange timestamp of the five.

  IMPLIEDOPEN api/v1/implied/s-and-p-500
                                  plain JSON, ~340 ms, no browser: the implied
                                  cash open plus the futures price and VIX it used.
                                  Its `timestamp` is *their* computation time, not
                                  an exchange tick, so it is never used as
                                  exch_ts -- else this poll source would always
                                  look freshest and hijack the reference.

  POLY-SPX   spx-up-or-down-on-november-2-2026
  POLY-SPY   spy-up-or-down-on-november-2-2026
                                  One CLOB market websocket
                                  (ws-subscriptions-clob.polymarket.com/ws/market)
                                  for both assets: book snapshot + incremental
                                  price_change, ~50-200 ms, best_bid/best_ask push.
                                  gamma RSC/JSON endpoints are 400-1400 ms by
                                  comparison and only refresh per second.

  TRADINGVIEW CME_MINI:ES1!       socket.io quote session on
                                  data.tradingview.com (quote_create_session ->
                                  quote_add_symbols). Fast transport (~200 ms), BUT
                                  an anonymous token is entitled only to
                                  update_mode=delayed_streaming_600: the tape is
                                  600 s behind. Kept in on purpose -- it is the
                                  cleanest lag measurement in the set.
  TV-US500F  PEPPERSTONE:US500F   Same socket/session, more symbols. Pepperstone's
  TV-US500   PEPPERSTONE:US500    CFDs come back update_mode=streaming to an
  TV-SPY     AMEX:SPY             anonymous token (realtime, ~1.2 pushes/s), so
                                  US500F (the Dec forward, ~ES) and US500 (cash
                                  CFD) are live ES proxies on TV while ES1! is
                                  10 min late. SPY is realtime too but only moves
                                  in its sessions (bid/ask 0 overnight). Each gets
                                  its own anchor class so its basis to ES is
                                  learned separately, not blended.

  TRADEXYZ   xyz:SP500            trade[XYZ]'s S&P 500 perp on the builder-
                                  deployed Hyperliquid dex `xyz`. Two frontends,
                                  one book: app.trade.xyz/?market=SP500 and
                                  app.hyperliquid.xyz/trade/xyz:SP500. Measured
                                  A/B (45 s, same block times) the native page's
                                  backend api-ui.hyperliquid.xyz and this feed's
                                  api.hyperliquid.xyz deliver identical bbo: 330
                                  msgs/min each, 0 price mismatches over 276
                                  shared exchange timestamps, median arrival
                                  delta +0.2 ms. So one subscription covers both
                                  -- a second one only duplicates the socket.
                                  Public WS (wss://api.hyperliquid.xyz/ws, bbo +
                                  trades, ms exchange time, ~1 block per push)
                                  with a REST metaAndAssetCtxs(dex=xyz) snapshot
                                  for quiet spells. No key, no browser.

  SPY-COMPLEX 13 sockets + 9 REST  The SPY-ETF / S&P perp complex from the "try
                                  these out" list. Public tick socket wherever
                                  one accepts a subscribe: BITGET SPYUSDT
                                  (ws/bitget/v2, ~8 pushes/s), MEXC SPY_USDT
                                  (contract.mexc.com/edge -- /ws answers a 404
                                  redirect), HTX SPY-USDT (gzip binary frames),
                                  DERIBIT SPY_USDC-PERPETUAL (100 ms channel),
                                  GATE SPX500_USDT (index, so it gets its own
                                  anchor). All push ms exchange timestamps, so
                                  they enter the lag table like any level venue.
                                  REST is the floor for ARCUS SPY-USD (no tick
                                  socket, no timestamp at all), PHEMEX's tradfi
                                  symbol (ws.phemex.com answers 6001 invalid
                                  argument to every subscribe form), MEXC's
                                  USDC/USD1 index contracts, Binance's tokenized
                                  SPYB (only through the data-api.binance.vision
                                  market-data mirror -- api.binance.com and
                                  fapi.binance.com answer 451 from this box),
                                  Bitget's spot RSPY, and Jupiter's three Solana
                                  mints (SPYB, SPYx, SPYon), which carry a
                                  blockId instead of a timestamp.
                                  Every symbol matching SPY / SPX500 / US500 on
                                  each reachable venue is wired here, one row per
                                  instrument, so a venue quoting several of them
                                  (Bitget, MEXC, Gate, HTX, OKX) appears once per
                                  instrument instead of once in total.

Normalization: every venue is expressed as ES futures points.
  level venues (TV, KALSHI) -> direct ES price. KALSHI quotes a perp on a scaled
    index (~13.4 vs ES ~7634), so it is anchored once by ratio and reported as
    ES-equivalent; residual drift is venue error.
  perp venues (POLY-PERP, TRADEXYZ, the SPY complex) -> quote x learned ratio. The
    SPY-ETF group shares one ratio (~10x), the SPX-index perps theirs (~1.003);
    each is learned against TV's print at TV's own timestamp (the venue's quote
    from 600 s ago, not now), so the delay does not leak into the level, and
    drift from that ratio is the error the venue contributes.
  binary venues (POLY-SPX, POLY-SPY) -> p(Up) mid. For those we also compute the
    *fair* p implied by the live futures tape (lognormal, sigma to Monday's close),
    so their mispricing shows up as an error in probability and in ES points:
        err_pts = (p_obs - p_fair) * sigma * S / phi(z)

Output: live table to stdout + one JSON object per poll in
data/futures_history.jsonl (raw venue values, latencies, ages, lag samples).
  Each table also prints a cross-venue consensus (median of the live rows, off-median
  rows trimmed and named) and the CME tape -- TradingView -- measured against it,
  so a stale or mispriced feed is visible instead of implied. Note that TV is
  delayed 600 s, and it is now the only ES-native quote in the set; the anchors
  pair it with each venue's quote at the same past instant, so only the slowly
  drifting basis -- not the 600 s of market move -- is learned from it.

Run:
  python futures_tracker.py                     # until Ctrl-C
  python futures_tracker.py --seconds 300       # 5 min capture
"""
import argparse, asyncio, gzip, json, math, os, re, statistics, sys, threading, time
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import urllib3
import websocket

try:
    import orjson
except ImportError:                      # stdlib json is the fallback, not a requirement
    orjson = None

# ~20 feed threads share one GIL. At the default 5 ms switch interval a socket
# reader that wakes while another thread holds the GIL waits up to 5 ms, and
# once Python demand nears one core the readers fall seconds behind (measured:
# p50 1.6 s at ~2 cores of demand). 0.5 ms keeps the hand-off well under the
# venues' own jitter for a few % of extra switching overhead.
sys.setswitchinterval(0.0005)

DATA = "data"
HIST = os.path.join(DATA, "futures_history.jsonl")

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

TV_SYMBOL = "CME_MINI:ES1!"
# venue name -> TradingView symbol, all on one quote session. "TV" (ES1!) is the
# CME tape everything else is anchored to; the rest are anchored rows.
TV_SYMBOLS = {"TV": TV_SYMBOL,
              "TV-US500F": "PEPPERSTONE:US500F",
              "TV-US500": "PEPPERSTONE:US500",
              "TV-SPY": "AMEX:SPY"}
# Broker S&P 500 CFDs straight from the broker (see BROKER CFDs section).
CAP_WS = ("wss://pusher-cc.backend-capital.com/app/app_key"
          "?protocol=7&client=js&version=8.4.0&flash=false")
CAP_CHANNEL = os.environ.get("CAP_CHANNEL", "21680337780298948")   # US500
EC_CFG = "https://www.eightcap.com/api/pricing-ws/?region=en"   # no-slash form 308s
EC_SYMBOL = "SPX500"
PX_BARS = "https://api.primexbt.com/v3/trading/bars?symbol=US500&barSize=1M&limit=1"
PX_EVERY = 0.25
B2_WS = "wss://bbp-ts-api-b2primemu.flexprotect.org/marketdata/v5/guest/"
B2_MARKET = "cfd.spx_usd"
TN_WS = "wss://delayed.tradenation.com/socket.io/?EIO=3&transport=websocket"
TN_QUOTE = 872703                       # "US 500 (Per 1.0)"
BROKERS = {"CAP-US500": "cap500", "EC-SPX500": "ec500", "PX-US500": "px500",
           "B2-SPXUSD": "b2spx", "TN-US500": "tn500"}

KALSHI_TICKER = "KXUS500PERP"
KALSHI_URL = (f"https://external-api.kalshi.com/trade-api/v2/margin/markets/"
              f"{KALSHI_TICKER}")

IOPEN_URL = "https://impliedopen.com/api/v1/implied/s-and-p-500"

# Polymarket Perps (api.perpetuals.polymarket.com). SP500-USD is quoted in plain
# index points -- no scaling -- and its socket attests ts vs ets (server send vs
# newest reflected event, both ms), so exchange delay is measurable directly.
PPERP_BASE = "https://api.perpetuals.polymarket.com"
PPERP_WS = "wss://ws.perpetuals.polymarket.com/v1/ws"
PPERP_SYMBOL = os.environ.get("PPERP_SYMBOL", "SP500-USD")

# trade[XYZ] (app.trade.xyz): the `xyz` builder-deployed perp dex on Hyperliquid.
# SP500 quotes in plain index points, same anchor treatment as POLY-PERP.
TRADEXYZ_COIN = os.environ.get("TRADEXYZ_COIN", "xyz:SP500")
TRADEXYZ_DEX = TRADEXYZ_COIN.split(":")[0] or "xyz"
HL_INFO = "https://api.hyperliquid.xyz/info"
HL_WS = "wss://api.hyperliquid.xyz/ws"

POLY_SLUGS = {
    "POLY-SPX": "spx-up-or-down-on-november-2-2026",
    "POLY-SPY": "spy-up-or-down-on-november-2-2026",
}
POLY_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

# SPY-complex venues. `kind` picks the message shape in SpySocketFeed; `anchor`
# names the anchor class (SPY ETF vs SPX index) used to express them in ES points.
PHEMEX_SPOT = "SSPYONUSDT"       # the only live Phemex listing on this underlying
WS_SPY = [
    {"name": "BITGET", "kind": "bitget", "tag": "SPYUSDT perp", "anchor": "spy",
     "url": "wss://ws.bitget.com/v2/ws/public", "origin": "www.bitget.com",
     "sub": {"op": "subscribe", "args": [{"instType": "USDT-FUTURES",
                                          "channel": "ticker",
                                          "instId": "SPYUSDT"}]}},
    {"name": "MEXC", "kind": "mexc", "tag": "SPY_USDT perp", "anchor": "spy",
     "url": "wss://contract.mexc.com/edge", "origin": "www.mexc.com",
     "sub": {"method": "sub.ticker", "param": {"symbol": "SPY_USDT"}}},
    {"name": "HTX", "kind": "htx", "tag": "SPY-USDT swap", "anchor": "spy",
     "url": "wss://api.hbdm.com/linear-swap-ws", "origin": "www.htx.com",
     "sub": {"sub": "market.SPY-USDT.detail", "id": "spy"}},
    {"name": "DERIBIT", "kind": "deribit", "tag": "SPY_USDC perp", "anchor": "spy",
     "url": "wss://www.deribit.com/ws/api/v2", "origin": "www.deribit.com",
     "sub": {"jsonrpc": "2.0", "id": 1, "method": "public/subscribe",
             "params": {"channels": ["ticker.SPY_USDC-PERPETUAL.100ms"]}}},
    {"name": "BG-SP500", "kind": "bitget", "tag": "SP500USDT perp", "anchor": "spx",
     "url": "wss://ws.bitget.com/v2/ws/public", "origin": "www.bitget.com",
     "sub": {"op": "subscribe", "args": [{"instType": "USDT-FUTURES",
                                          "channel": "ticker",
                                          "instId": "SP500USDT"}]}},
    # RSPY spot used to be a 1.5 s REST poll of /spot/market/tickers, which put
    # its quote 3 s behind the same venue's perp. The spot ticker channel carries
    # the same lastPr/ts at ~3 pushes/s, so the row now costs a socket and no poll.
    {"name": "BG-RSPY", "kind": "bitget", "tag": "RSPY spot", "anchor": "spy",
     "url": "wss://ws.bitget.com/v2/ws/public", "origin": "www.bitget.com",
     "sub": {"op": "subscribe", "args": [{"instType": "SPOT", "channel": "ticker",
                                          "instId": "RSPYUSDT"}]}},
    {"name": "MX-500", "kind": "mexc", "tag": "SPX500_USDT perp", "anchor": "spx",
     "url": "wss://contract.mexc.com/edge", "origin": "www.mexc.com",
     "sub": {"method": "sub.ticker", "param": {"symbol": "SPX500_USDT"}}},
    # These two were REST polls of /contract/ticker; the same edge socket pushes
    # both at ~2.5/s with a timestamp, so they cost nothing extra to stream.
    {"name": "MX-500C", "kind": "mexc", "tag": "SPX500_USDC perp", "anchor": "spx",
     "url": "wss://contract.mexc.com/edge", "origin": "www.mexc.com",
     "sub": {"method": "sub.ticker", "param": {"symbol": "SPX500_USDC"}}},
    {"name": "MX-500D1", "kind": "mexc", "tag": "SPX500_USD1 perp", "anchor": "spx",
     "url": "wss://contract.mexc.com/edge", "origin": "www.mexc.com",
     "sub": {"method": "sub.ticker", "param": {"symbol": "SPX500_USD1"}}},
    {"name": "HTX-500", "kind": "htx", "tag": "SPX500-USDT swap", "anchor": "spx",
     "url": "wss://api.hbdm.com/linear-swap-ws", "origin": "www.htx.com",
     "sub": {"sub": "market.SPX500-USDT.detail", "id": "spx"}},
    {"name": "GT-SPY", "kind": "gate", "tag": "SPY_USDT perp", "anchor": "spy",
     "url": "wss://fx-ws.gateio.ws/v4/ws/usdt", "origin": "www.gate.com",
     "sub": {"channel": "futures.tickers", "event": "subscribe",
             "payload": ["SPY_USDT"]}},
    {"name": "OKX-XSPY", "kind": "okx", "tag": "XSPY-USDT spot", "anchor": "spy",
     "url": "wss://ws.okx.com:8443/ws/v5/public", "origin": "www.okx.com",
     "sub": {"op": "subscribe", "args": [{"channel": "tickers",
                                          "instId": "XSPY-USDT"}]}},
    {"name": "OKX-SWAP", "kind": "okx", "tag": "SPY-USDT-SWAP", "anchor": "spy",
     "url": "wss://ws.okx.com:8443/ws/v5/public", "origin": "www.okx.com",
     "sub": {"op": "subscribe", "args": [{"channel": "tickers",
                                          "instId": "SPY-USDT-SWAP"}]}},
    {"name": "OKX-XSPC", "kind": "okx", "tag": "XSPY-USDC spot", "anchor": "spy",
     "url": "wss://ws.okx.com:8443/ws/v5/public", "origin": "www.okx.com",
     "sub": {"op": "subscribe", "args": [{"channel": "tickers",
                                          "instId": "XSPY-USDC"}]}},
    {"name": "OKX-500", "kind": "okx", "tag": "US500-USDT-SWAP", "anchor": "spx",
     "url": "wss://ws.okx.com:8443/ws/v5/public", "origin": "www.okx.com",
     "sub": {"op": "subscribe", "args": [{"channel": "tickers",
                                          "instId": "US500-USDT-SWAP"}]}},
    {"name": "GATE", "kind": "gate", "tag": "SPX500_USDT perp", "anchor": "spx",
     "url": "wss://fx-ws.gateio.ws/v4/ws/usdt", "origin": "www.gate.com",
     "sub": {"channel": "futures.tickers", "event": "subscribe",
             "payload": ["SPX500_USDT"]}},
    # The SPYXUSDT perp this row used to poll is no longer in Phemex's product
    # list: md/v3/ticker still answers for the symbol, but it has no ws channel
    # and tick.subscribe acks without ever pushing. The venue does stream spot
    # SPYon (the same Ondo underlying as SPYON-SOL), so the row follows the live
    # instrument instead of a phantomed quote. spot_market24h carries every spot
    # symbol one per frame and stamps in ns.
    {"name": "PHEMEX", "kind": "phemex", "tag": "SPYon spot", "anchor": "spy",
     "url": "wss://ws.phemex.com", "origin": "phemex.com",
     "sub": {"id": 1, "method": "spot_market24h.subscribe", "params": []}},
]

# No public tick socket for these, so REST is the floor -- noted as such in the table.
# The three Solana mints share one Jupiter request: price/v3 takes a comma list,
# and three separate calls per poll ran the keyless quota into 429s.
JUP_IDS = {"SPYON-SOL": "k18WJUULWheRkSpSquYGdNNmtuE2Vbw1hpuUi92ondo",
           "SPYB-SOL": "SPYBo66VJPFjh1pXMb9Le53kDYWTK1zzYVDeVRWtsbi",
           "SPYx-SOL": "XsoCS1TfEyfFhfvj8EtZ528L3CaKBDBRqRapnBbDF2W"}
JUP_URL = "https://api.jup.ag/price/v3?ids=" + ",".join(JUP_IDS.values())
BN_SPYB_URL = "https://data-api.binance.vision/api/v3/ticker/24hr?symbol=SPYBUSDT"
ARCUS_URL = "https://api.arcus.xyz/v1/markets"

# Base seconds between polls per REST endpoint; anything not listed polls at
# --interval. Set from a 4 Hz probe of each venue (2026-11-28) -- the floor is
# the venue's own refresh or its rate limit, whichever bites first:
#   KALSHI  no 429 at 4/s (x-ratelimit-limit 400); mark ts_ms moves every 2.5-5 s
#           even on a weekend, so 0.5 s cuts mean staleness ~0.8 s -> ~0.3 s.
#   BN-SPYB no 429 at 4/s, 134 of 6000 weight/min; closeTime has 1 s grain.
#   ARCUS   429s above ~2.4/s -> 1 s leaves headroom.
#   IOPEN   429s above ~2/s and sends Cache-Control max-age=10: 3 s is plenty.
#   JUP     keyless quota 429s at one call per 1.5 s.
#   dexscreener (DexFeed) is a Cloudflare HIT with max-age=30, so polling it
#   harder only re-reads the cache; it stays on its own slower cadence.
# Every poller backs off on 429 (Pacer) and relaxes back to these.
REST_EVERY = {KALSHI_URL: 0.5, BN_SPYB_URL: 0.5, ARCUS_URL: 1.0,
              IOPEN_URL: 3.0, JUP_URL: 3.0}
REST_SPY = [
    # openPrice is the rolling-24 h open, the same window as a DEX pool's h24,
    # so it is the day reference the SPYB rows can be checked against.
    {"name": "BN-SPYB", "tag": "SPYB spot", "anchor": "spy",
     "url": BN_SPYB_URL,
     "price": ("lastPrice",), "ts": ("closeTime",), "prev": ("openPrice",)},
    {"name": "SPYON-SOL", "tag": "SPYon Ondo", "anchor": "spy", "url": JUP_URL,
     "pick_key": JUP_IDS["SPYON-SOL"], "price": ("usdPrice",), "ts": None},
    {"name": "SPYB-SOL", "tag": "SPYB Solana", "anchor": "spy", "url": JUP_URL,
     "pick_key": JUP_IDS["SPYB-SOL"], "price": ("usdPrice",), "ts": None},
    {"name": "SPYx-SOL", "tag": "SPYx xStock", "anchor": "spy", "url": JUP_URL,
     "pick_key": JUP_IDS["SPYx-SOL"], "price": ("usdPrice",), "ts": None},
    {"name": "ARCUS", "tag": "SPY-USD perp", "anchor": "spy", "pick": "arcus",
     "url": ARCUS_URL,
     "price": ("lastTradePrice",), "ts": None},
]

# Tokenised SPY on generic DEXes: no tick socket, and one contract is quoted by
# many pools, so the row is the pool complex -- liquidity-weighted median, not
# the deepest single pool (Robinhood Chain's biggest pool sat 2 pts rich of its
# own peers at probe time). `addr` is the token contract: several of the
# dexscreener pair links resolve to the same one. Deliberately excluded: the
# XRPL `SPY.rnmJEi..._XRP` market, which is a $0.20 memecoin using the ticker,
# and BSC 0x7aa6.../0x7e8d..., which have no pairs at all.
DEX_SPY = [
    {"name": "RH-SPY", "tag": "Robinhood Chain SPY", "anchor": "spy",
     "addr": "0x117cc2133c37B721F49dE2A7a74833232B3B4C0C"},
    {"name": "ETH-SPYON", "tag": "Ethereum SPYon Ondo", "anchor": "spy",
     "addr": "0xFeDC5f4a6c38211c1338aa411018DFAf26612c08"},
    {"name": "BSC-SPYON", "tag": "BSC SPYon Ondo", "anchor": "spy",
     "addr": "0x6a708EAD771238919D85930b5a0f10454E1C331a"},
    {"name": "BSC-SPYB", "tag": "BSC SPYB", "anchor": "spy",
     "addr": "0x7138b48df7D98D7e3cc221BfE7192D0a178182D8"},
    {"name": "SPYx-DEX", "tag": "SPYx xStock pools", "anchor": "spy",
     "addr": "XsoCS1TfEyfFhfvj8EtZ528L3CaKBDBRqRapnBbDF2W"},
    {"name": "SPYB-DEX", "tag": "SPYB Solana pools", "anchor": "spy",
     "addr": "SPYBo66VJPFjh1pXMb9Le53kDYWTK1zzYVDeVRWtsbi"},
]

# Direct pool reads. A DEX aggregator poll is seconds behind the book, but the
# pool itself emits a Swap event whose third data word is the new sqrtPriceX96,
# so a log subscription reproduces the aggregator number without its polling
# delay -- and both chains answer eth_subscribe on free public nodes (chain 4663
# Robinhood, 56 BSC; from chainlist). One v3 pool per token, chosen because its
# quote side is a $1 stable (USDG 6 dp / USDT 18 dp), so no second price feed is
# needed to express it in dollars. HyperEVM (999) is excluded: it carries no SPY
# token at all -- the S&P perp there is HyperCore, already streaming via
# TRADEXYZ -- and the chain registry's eip155-999.json is stale Wanchain data.
SWAP_V3 = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
POOLS = [
    {"name": "RH-POOL", "tag": "Robinhood SPY/USDG uni v3", "anchor": "spy",
     "http": "https://robinhood.drpc.org", "ws": "wss://robinhood.drpc.org",
     "pool": "0xa7Bb1AC63BBaB0C44316E6c8C455213441689167",
     "base": "0x117cc2133c37B721F49dE2A7a74833232B3B4C0C",
     "quote": "0x5fc5360D0400a0Fd4f2af552ADD042D716F1d168",
     "dec_base": 18, "dec_quote": 6},
    {"name": "BSC-POOL", "tag": "BSC SPYB/USDT pancake v3", "anchor": "spy",
     "http": "https://bsc-dataseed.bnbchain.org", "ws": "wss://bsc-rpc.publicnode.com",
     "pool": "0x7aA6d92Fc369A8C1EDc631A3aAc44eFB0808ddbF",
     "base": "0x7138b48df7D98D7e3cc221BfE7192D0a178182D8",
     "quote": "0x55d398326f99059fF775485246999027B3197955",
     "dec_base": 18, "dec_quote": 18},
]

# Private RPC endpoints are templates in the source, never keys: {key} is filled
# at runtime from ALCHEMY_KEY (environment, or the gitignored .env next to this
# file -- see .env.example). With no key the public "http"/"ws" above stays in
# force, so a fresh checkout never dials an endpoint its owner has no access to.
KEYED = {
    "RH-POOL": ("https://robinhood-mainnet.g.alchemy.com/v2/{key}",
                "wss://robinhood-mainnet.g.alchemy.com/v2/{key}"),
    "BSC-POOL": ("https://bnb-mainnet.g.alchemy.com/v2/{key}",
                 "wss://bnb-mainnet.g.alchemy.com/v2/{key}"),
}
ENV_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
PUBLIC_URLS = {sp["name"]: (sp["http"], sp["ws"]) for sp in POOLS}


def load_env(path=ENV_FILE):
    """KEY=value lines from .env into os.environ; a variable already set wins."""
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip("'\""))
    except OSError:
        pass


load_env()


def rpc_key():
    """API key for the keyed endpoints, from the environment (or .env)."""
    for name in ("ALCHEMY_KEY", "ALCHEMY_API_KEY"):
        if os.environ.get(name, "").strip():
            return os.environ[name].strip()
    return ""


def resolve_pools():
    """Use the keyed endpoint when a key is held, else the public one.

    Rebuilt from PUBLIC_URLS every call, so re-resolving after the key is gone
    restores the public URL rather than leaving a keyed one behind.
    """
    key = rpc_key()
    for sp in POOLS:
        sp["http"], sp["ws"] = PUBLIC_URLS[sp["name"]]
        sp["rpc"] = "public"
        if key and sp["name"] in KEYED:
            sp["http"], sp["ws"] = (u.format(key=key) for u in KEYED[sp["name"]])
            sp["rpc"] = "alchemy"
    return key

LEVEL = ("POLY-PERP", "TRADEXYZ",
         "BITGET", "BG-SP500", "BG-RSPY", "MEXC", "MX-500", "MX-500C", "MX-500D1",
         "HTX", "HTX-500", "DERIBIT", "PHEMEX", "GATE", "GT-SPY",
         "OKX-XSPY", "OKX-SWAP", "OKX-XSPC", "OKX-500", "ARCUS", "BN-SPYB",
         "SPYB-SOL", "SPYx-SOL", "SPYON-SOL",
         "RH-SPY", "ETH-SPYON", "BSC-SPYON", "BSC-SPYB", "SPYx-DEX", "SPYB-DEX",
         "RH-POOL", "BSC-POOL",
         "TV-US500F", "TV-US500", "TV-SPY",
         *BROKERS,
         "IMPLIEDOPEN", "TV", "KALSHI")
# Each broker CFD gets its own class: the brokers' cash CFDs carry different
# fair-value/dividend adjustments, so their basis to ES is learned separately.
ANCHORED = {"POLY-PERP": "pperp", "TRADEXYZ": "txyz", "KALSHI": "kal",
            "TV-US500F": "tv500f", "TV-US500": "tv500", "TV-SPY": "tvspy",
            **BROKERS,
            **{s["name"]: s["anchor"] for s in WS_SPY + REST_SPY + DEX_SPY + POOLS}}
ANCHOR_CLASS = {}
for _n, _k in ANCHORED.items():
    ANCHOR_CLASS.setdefault(_k, []).append(_n)
ANCHOR_ALPHA = 0.2                        # per TV print; basis drifts slowly
ES_TAPE = ("TV",)                # venues that quote ES itself (delayed 600 s)
TAPE_FRESH_S = 30.0                       # how stale a tape may be to anchor
XFER_MAX = 2.0                            # past this a stamp gap is staleness, not transport
CONSENSUS_FRESH_S = 10.0                  # recv age allowed into the consensus
CONSENSUS_MAX_DEV = 2.5                   # pts off the median -> trimmed
# Reference ranking, most trusted first: the first of these that is live
# (received within CONSENSUS_FRESH_S, venue stamp -- if it sends one -- within
# TAPE_FRESH_S) is the reference every dev is measured from, even when the
# consensus trims it. Only when none is live does the freshest-venue rule apply.
REF_RANK = ("B2-SPXUSD", "EC-SPX500", "CAP-US500", "POLY-PERP", "KALSHI", "BITGET")
PROB = tuple(POLY_SLUGS)

STOP = threading.Event()
LOCK = threading.Lock()
S = {}                      # source -> live state
T0 = time.time()
ANCHOR = {k: None for k in ANCHOR_CLASS}    # class -> ES points per quote unit
ANCHOR_HOW = {}             # class -> "naive" (startup) | "aligned" (vs TV print time)
ANCHOR_SEEN = {}            # class -> last TV print learned from
REF = {"spx_close": None, "sigma": None, "tok": {}, "es_ytd_base": None}

# Arrival time of the newest network read on this thread. Stamped the moment
# recv()/the HTTP body returns, so publish() records when the bytes landed, not
# when the parse finished and LOCK was free -- under contention those differ by
# milliseconds and would be charged to the venue.
ARRIVAL = threading.local()


def jloads(raw):
    """orjson when it can (3-5x faster), stdlib when it can't (NaN, >64-bit ints)."""
    if orjson is not None:
        try:
            return orjson.loads(raw)
        except Exception:
            pass
    return json.loads(raw)


class HttpResp:
    __slots__ = ("status_code", "content", "headers")

    def __init__(self, r):
        self.status_code = r.status
        self.content = r.data
        self.headers = r.headers

    @property
    def text(self):
        return self.content.decode("utf-8", "replace")

    @property
    def ok(self):
        return self.status_code < 400

    def json(self):
        return jloads(self.content)


class Http:
    """The slice of requests.Session this file uses, on bare urllib3.

    Measured on this box: requests adds ~0.85 ms of client CPU per keep-alive
    call, urllib3 ~0.45 ms -- same pool and sockets, minus requests' hooks,
    adapters and cookie/redirect machinery. PoolManager is thread-safe; maxsize
    covers the parallel pollers (6 dexscreener fetches at once) per host.
    """

    BASE = {"User-Agent": UA, "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate"}

    def __init__(self):
        self.pm = urllib3.PoolManager(maxsize=16, retries=False)

    def _do(self, method, url, timeout, headers, **kw):
        h = self.BASE if not headers else {**self.BASE, **headers}
        r = self.pm.request(method, url, headers=h, timeout=timeout,
                            redirect=True, **kw)
        ARRIVAL.t = time.time()
        return HttpResp(r)

    def get(self, url, timeout=10, params=None, headers=None):
        return self._do("GET", url, timeout, headers,
                        **({"fields": params} if params else {}))

    def post(self, url, json=None, timeout=10, headers=None):
        return self._do("POST", url, timeout, headers, json=json)

    def close(self):
        self.pm.clear()


REQ = Http()


class Throttled(RuntimeError):
    """A venue answered 429; the poller's Pacer has already backed off."""


class Pacer:
    """Fixed-rate schedule for one REST endpoint, with 429 backoff.

    Slots are start-to-start (next = last slot + period), so a slow response
    doesn't stretch the cycle the way "fetch, then sleep(interval)" did -- that
    added the full RTT to every period. A late slot fires at once and re-anchors
    instead of bursting to catch up. On 429 the period doubles (capped) and the
    server's Retry-After is honoured; each success relaxes it 20% back to base.
    """

    def __init__(self, period, cap=30.0):
        self.base = self.period = float(period)
        self.cap = cap
        self.next = time.time()

    def check(self, r):
        """Back off and raise Throttled on a 429; otherwise count a success."""
        if r.status_code == 429:
            self.period = min(self.cap, self.period * 2)
            try:
                ra = float(r.headers.get("retry-after") or 0)
            except ValueError:
                ra = 0.0
            self.next = max(self.next, time.time() + ra)
            raise Throttled(f"429 rate limited, polling every {self.period:g}s")
        self.period = max(self.base, self.period * 0.8)

    def wait(self):
        """Sleep until the next slot; returns False once STOP is set."""
        self.next += self.period
        t = time.time()
        if self.next < t:
            self.next = t
        return not STOP.wait(self.next - t)


class StampedWS(websocket.WebSocket):
    """websocket-client socket that stamps ARRIVAL as each frame comes off recv()."""

    def recv(self):
        raw = super().recv()
        ARRIVAL.t = time.time()
        return raw


def ws_connect(url, **kw):
    return websocket.create_connection(url, class_=StampedWS, **kw)


# ------------------------------------------------------------------ utilities
def now():
    return time.time()


def num(v):
    """'7,634.25' / '13.3964' / 7634.25 -> float"""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).replace(",", "").replace("+", "").strip())
    except ValueError:
        return None


def epoch_of(v):
    if v is None:
        return None
    v = float(v)
    return v / 1000.0 if v > 1e11 else v


def epoch_unit(v, unit="ms"):
    """Epoch in whatever unit the venue uses (Phemex quotes ns)."""
    if v is None:
        return None
    v = float(v)
    if v < 1e10:                       # already seconds
        return v
    return v / {"ns": 1e9, "us": 1e6, "ms": 1e3, "s": 1.0}.get(unit, 1e3)


DEX_MIN_VOL24 = 25_000.0     # $ traded in 24 h before a pool complex's h24 counts
DEX_MIN_TXNS24 = 200         # ...and this many swaps


def _wmedian(rows):
    """Weighted median of (value, weight) pairs."""
    rows = sorted(rows)
    half, acc = sum(w for _, w in rows) / 2.0, 0.0
    for v, w in rows:
        acc += w
        if acc >= half:
            return v
    return rows[-1][0]


def _dex_pools(pairs, addr):
    """(priceUsd, h24 %, weight, vol24, txns24) for every pool where `addr` is base.

    Weight is 24 h traded volume, not liquidity: the deepest pool is often the
    *stalest* one. SPYB's $187k USDC pool on Raydium printed 25 swaps a day and
    sat $2 under Binance's SPYB book while the busy SOL pools tracked it, and
    the liquidity weighting made that idle book the row's price and its +0.04%
    the row's 24 h change while every live SPY venue was red. Liquidity stays
    in as a 1% tiebreak so a token with no volume anywhere still gets a price.
    """
    out = []
    for p in (pairs or []):
        base = ((p.get("baseToken") or {}).get("address") or "").lower()
        if base != addr.lower():
            continue
        px = num(p.get("priceUsd"))
        if px is None or px <= 0:
            continue
        vol = num((p.get("volume") or {}).get("h24")) or 0.0
        liq = num((p.get("liquidity") or {}).get("usd")) or 0.0
        tx = sum(int(v or 0) for v in ((p.get("txns") or {}).get("h24") or {}).values())
        pct = num((p.get("priceChange") or {}).get("h24"))
        out.append((px, pct, max(vol + 0.01 * liq, 1.0), vol, tx))
    return out


def dex_price(pairs, addr):
    """Volume-weighted median price over every pool holding one token.

    A single token trades on many pairs at once (SPYx had 22 live pools, RH's
    SPY 31), so taking one pool would chase whichever book is richest rather
    than the consensus; the weighted median drops thin outliers 5 pts off.
    -> (price, n pools, $ volume 24 h)
    """
    pools = _dex_pools(pairs, addr)
    if not pools:
        return None, 0, 0.0
    return (_wmedian([(px, w) for px, _, w, _, _ in pools]), len(pools),
            sum(v for *_, v, _ in pools))


def dex_prev_px(pairs, addr, px_now=None):
    """Implied price 24 h back, or None when the pools are too thin to say.

    Dexscreener reports priceChange.h24 per pool rather than a previous close.
    The change is the weighted median of those percentages (same weights as
    the price) applied to the row's own price, so the sign always matches the
    pools and a back price from one pool is never paired with a live price
    from another. A thin complex (SPYB on Solana: ~$7k/day) gives h24 that
    is pool catch-up noise -- +0.86% on one SOL pool, -0.94% on the other,
    vs -0.23% on Binance's SPYB book -- so below DEX_MIN_VOL24 / DEX_MIN_TXNS24
    nothing is published and the dashboard falls back to the pack's day move.
    """
    pools = [p for p in _dex_pools(pairs, addr)
             if p[1] is not None and p[1] > -100]
    if not pools:
        return None
    if (sum(p[3] for p in pools) < DEX_MIN_VOL24
            or sum(p[4] for p in pools) < DEX_MIN_TXNS24):
        return None
    pct = _wmedian([(p[1], p[2]) for p in pools])
    px = px_now if px_now else dex_price(pairs, addr)[0]
    return px / (1.0 + pct / 100.0) if px else None


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def src(name):
    with LOCK:
        return S.setdefault(name, {
            "price": None, "exch_ts": None, "recv_ts": None, "lat_ms": None,
            "note": "", "ok": 0, "err": 0, "last_err": None,
            "ticks": [], "samples": [], "es_samples": [], "changes": 0, "extra": {},
            "xfer": [],
            "chg_xts": None,     # venue stamp of the message that last moved the price
        })


def publish(name, price, exch_ts=None, lat_ms=None, note="", **extra):
    """Record one observation. Latency = this fetch; age = exch_ts -> arrival."""
    st = src(name)
    # The network read that produced this value, if it was on this thread and
    # recent; a stale stamp (a thread that last read seconds ago) would date the
    # value too early, so anything older than 1 s falls back to the clock.
    t_in = getattr(ARRIVAL, "t", None)
    with LOCK:
        t = now()
        if t_in is not None and 0.0 <= t - t_in < 1.0:
            t = t_in
        prev = st["price"]
        st["ok"] += 1
        st["recv_ts"] = t
        st["lat_ms"] = lat_ms
        st["note"] = note
        # A socket feed pushes its book every second but its daily stats only
        # arrive with the REST snapshot, so keep the last prev_* values instead
        # of dropping them on the next tick.
        st["extra"] = {**{k: v for k, v in st["extra"].items()
                          if k.startswith("prev_") and v is not None
                          and extra.get(k) is None}, **extra}
        if price is not None:
            st["price"] = price
            st["exch_ts"] = exch_ts
            if exch_ts:
                # (receipt - venue stamp) is the only latency a push feed can
                # measure. Every venue shares one clock floor, so the low tail
                # is the feed's own speed and the rest is how late that venue
                # publishes -- not something our side can improve.
                st["xfer"].append(t - exch_ts)
                if len(st["xfer"]) > 400:
                    del st["xfer"][:200]
            st["samples"].append((t, price))
            if len(st["samples"]) > 40000:
                del st["samples"][:10000]
            if prev is None or abs(price - prev) > 1e-9:
                st["changes"] += 1
                st["chg_xts"] = exch_ts
                st["ticks"].append((t, price))
                tick_log(name, t, exch_ts, price)
                if len(st["ticks"]) > 20000:
                    del st["ticks"][:5000]
    return prev


TICKS = {"dir": None, "day": None, "fh": None}


def tick_log(name, t, exch_ts, price):
    """One line per price change: [venue, receipt epoch, venue stamp, price].

    The 1.5 s snapshots in HIST cannot say which venue moved first; this can.
    Files roll per UTC day (data/ticks/YYYY-MM-DD.jsonl) so a multi-day capture
    stays readable. Called under LOCK, so writes never interleave.
    """
    if not TICKS["dir"]:
        return
    day = datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d")
    if day != TICKS["day"]:
        if TICKS["fh"]:
            TICKS["fh"].close()
        TICKS["fh"] = open(os.path.join(TICKS["dir"], day + ".jsonl"), "a",
                           buffering=1)    # line-buffered: readable mid-run
        TICKS["day"] = day
    TICKS["fh"].write(json.dumps([name, round(t, 3),
                                  None if exch_ts is None else round(exch_ts, 3),
                                  price]) + "\n")


def fail(name, err):
    st = src(name)
    with LOCK:
        st["err"] += 1
        st["last_err"] = repr(err)[:180]
        st["recv_ts"] = now()


def xfer_s(name):
    """Venue stamp -> receipt, seconds, as the fastest recent sample.

    Push feeds had no latency figure at all, so the UI could only say "push".
    The distribution's floor is the transport (a shared ~0.3 s clock offset is
    in there too); the spread above it is the venue publishing late, which is
    reported as age instead.
    """
    xs = sorted(src(name)["xfer"][-300:])
    if not xs:
        return None
    est = max(0.0, xs[int(len(xs) * 0.1)])
    # A stamp trailing arrival by seconds means the venue republishes an old
    # timestamp (TV's delayed tape, Binance's 24 h closeTime, Phemex's last
    # trade), not that the feed costs us that much -- `age` carries that fact.
    return round(est, 3) if est <= XFER_MAX else None


# --------------------------------------------------------------- bootstrap ref
def daily_sigma_live(symbol="%5ESPX", n=25):
    """Daily sigma from ~3 months of actual index closes (not a stale 1m file)."""
    try:
        r = REQ.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
                    "?interval=1d&range=3mo", timeout=12)
        q = r.json()["chart"]["result"][0]["indicators"]["quote"][0]
        closes = [c for c in q.get("close") or [] if c]
        if len(closes) < 8:
            return None
        rets = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes))]
        return statistics.stdev(rets[-n:])
    except Exception:
        return None


def bootstrap_reference():
    """Cash reference level the November binaries resolve against + vol + tokens."""
    try:
        r = REQ.get("https://query1.finance.yahoo.com/v8/finance/chart/%5ESPX"
                    "?interval=1d&range=5d", timeout=12)
        meta = r.json()["chart"]["result"][0]["meta"]
        REF["spx_close"] = num(meta.get("regularMarketPrice"))
        REF["spx_prev"] = num(meta.get("chartPreviousClose"))
    except Exception as e:
        log(f"reference: SPX level unavailable ({repr(e)[:70]})")

    # Year-start ES level, so a YTD view stays in futures points. Using the cash
    # index instead would smuggle the cash/ES basis into every YTD number.
    # The base is the prior year's final close, the usual YTD convention. Asked
    # for directly (the last daily bar before Jan 1): with range=ytd Yahoo's
    # chartPreviousClose just repeats the first close of the new year.
    try:
        y = datetime.now(timezone.utc).year
        p2 = int(datetime(y, 1, 1, tzinfo=timezone.utc).timestamp())
        r = REQ.get("https://query1.finance.yahoo.com/v8/finance/chart/ES%3DF"
                    f"?interval=1d&period1={p2 - 14 * 86400}&period2={p2}", timeout=12)
        closes = [c for c in r.json()["chart"]["result"][0]["indicators"]["quote"][0]
                  .get("close") or [] if c]
        base = closes[-1] if closes else None
        REF["es_ytd_base"] = base
        if base:
            log(f"reference: ES prior year-end {base:,.2f} (YTD base)")
    except Exception as e:
        log(f"reference: ES year-start unavailable ({repr(e)[:60]})")

    sig = daily_sigma_live()
    if not sig:
        try:
            import spx_tracker as T
            sig = T.realized_daily_vol(os.path.join(DATA, "spx.json"))
        except Exception:
            sig = None
    REF["sigma_1d"] = sig or 0.011          # fallback ~1.1%/day, only for fair-p maths
    REF["sigma"] = REF["sigma_1d"] * math.sqrt(2.0)   # Fri close -> Mon close

    for name, slug in POLY_SLUGS.items():
        try:
            r = REQ.get(f"https://gamma-api.polymarket.com/events?slug={slug}", timeout=12)
            m = r.json()[0]["markets"][0]
            toks = m.get("clobTokenIds")
            if isinstance(toks, str):
                toks = json.loads(toks)
            REF["tok"][name] = {"up": str(toks[0]), "down": str(toks[1]),
                                "title": m.get("question"), "event_id": m.get("id")}
        except Exception as e:
            log(f"reference: {name} event lookup failed ({repr(e)[:60]})")

    log(f"reference: SPX ref close {REF['spx_close']}  sigma 1d {REF['sigma_1d']:.4f} "
        f"(2d {REF['sigma']:.4f})  poly tokens {sorted(REF['tok'])}")


def fair_p(es_level):
    """Probability the cash index closes up, implied by the live futures tape."""
    if not (es_level and REF["spx_close"] and REF["sigma"]):
        return None
    z = math.log(es_level / REF["spx_close"]) / REF["sigma"]
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def phi(z):
    return math.exp(-0.5 * z * z) / math.sqrt(2.0 * math.pi)


# --------------------------------------------------------------------- KALSHI
class KalshiFeed(threading.Thread):
    def __init__(self, interval):
        super().__init__(daemon=True, name="kalshi")
        self.pace = Pacer(REST_EVERY.get(KALSHI_URL, interval))

    def run(self):
        while True:
            t = now()
            try:
                r = REQ.get(KALSHI_URL, timeout=10)
                lat = (now() - t) * 1000.0
                self.pace.check(r)
                m = r.json()["market"]
                mark = num(m.get("price"))
                smp = m.get("settlement_mark_price") or {}
                publish("KALSHI", mark, exch_ts=epoch_of(smp.get("ts_ms")), lat_ms=lat,
                        note=f"{KALSHI_TICKER} mark",
                        bid=num(m.get("bid")), ask=num(m.get("ask")),
                        ref=num((m.get("reference_price") or {}).get("price")),
                        vol24=num(m.get("volume_24h")),
                        oi=num(m.get("open_interest")),
                        mult=num(m.get("contract_size")))
            except Throttled as e:
                fail("KALSHI", e)
            except Exception as e:
                fail("KALSHI", e)
                try:
                    REQ.close()
                except Exception:
                    pass
            if not self.pace.wait():
                return


CLOSE = {"spx": None, "es": None, "t": None, "fetched": 0.0}
CLOSE_EVERY = 600.0          # re-check for a newer settle this often
# CNBC's quote service: CORS-open (Access-Control-Allow-Origin: *), so the static
# build polls the very same URL from the browser. @SP.1 is the front ES contract.
CLOSE_URL = ("https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol"
             "?symbols=@SP.1%7C.SPX&requestMethod=itv&noform=1&partnerId=2&fund=1"
             "&exthrs=1&output=json&events=1")


def close_anchor_from(j):
    """(SPX close, ES settle, settle date) from a CNBC quote reply, or None.

    The CME daily settle for ES is the 15:59:30-16:00:00 ET VWAP, i.e. ES at the
    cash bell, so settle minus the SPX close of the same day is the basis
    measured at the close. The SPX close is the one from the settle's own day:
    .SPX `last` once its date matches the settle date, otherwise (a new cash
    session is running, or the new settle is not out yet) `previous_day_closing`.
    """
    q = {x.get("symbol"): x for x in j["FormattedQuoteResult"]["FormattedQuote"]}
    es, spx = q.get("@SP.1") or {}, q.get(".SPX") or {}
    f = lambda v: num(str(v).replace(",", "")) if v not in (None, "") else None
    settle, sdate = f(es.get("settlePrice")), es.get("settleDate")
    if settle is None or not sdate:
        return None
    close = f(spx.get("last")) if spx.get("last_time") == sdate \
        else f(spx.get("previous_day_closing"))
    return None if close is None else (close, settle, sdate)


def refresh_close_anchor(force=False):
    """SPX close and the ES settle at that same bell (see close_anchor_from).

    implied open = SPX close + (ES now - ES settle), i.e. ES now less the basis
    *measured* at the close, so no rate or dividend assumption is needed. The
    only drift is carry decay since the close (well under a point a day).
    """
    if not force and now() - CLOSE["fetched"] < CLOSE_EVERY:
        return CLOSE
    CLOSE["fetched"] = now()
    try:
        got = close_anchor_from(REQ.get(CLOSE_URL, timeout=12).json())
        if got:
            spx, es, sdate = got
            if (CLOSE["t"], CLOSE["es"], CLOSE["spx"]) != (sdate, es, spx):
                log(f"close anchor: SPX {spx:,.2f}  ES settle {es:,.2f}  "
                    f"basis {es - spx:+.2f}  ({sdate})")
            CLOSE.update(spx=spx, es=es, t=sdate)
    except Exception as e:
        log(f"close anchor unavailable ({repr(e)[:70]})")
    return CLOSE


def iopen_carry_basis(fut, io, inputs, meta):
    """Fallback basis when there is no close anchor: impliedopen's fair-value
    carry, ES contract minus implied cash open, in points. impliedopen assumes a
    0% dividend yield, so this runs a few points wider than the real basis.

    On weekdays impliedopen's futures_price is the ES contract, so the basis is
    just the difference of its own pair. In weekend mode its "futures" price is a
    Hyperliquid cash proxy and time_to_expiry_days is 0, so the pair differs by
    nothing; the carry to the ES expiry is rebuilt from its own rate, dividend
    yield and expiry so the basis still matches the Dec contract our rows quote.
    """
    if io is None:
        return None
    tte = num(inputs.get("time_to_expiry_days"))
    if fut is not None and tte:
        return round(fut - io, 2)
    r, q = num(inputs.get("risk_free_rate")), num(inputs.get("dividend_yield")) or 0.0
    try:
        exp = datetime.fromisoformat(str(meta.get("expiry")).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None
    days = (exp - time.time()) / 86400.0
    if r is None or days <= 0:
        return None
    return round(io * (math.exp((r - q) * days / 365.0) - 1.0), 2)


class ImpliedOpenFeed(threading.Thread):
    """impliedopen.com JSON: the implied cash open and the futures price behind it.

    `inputs.futures_price` is a genuine ES level, so it belongs in the level
    table and gets scored like everything else. `implied_open` is a forecast for
    the next cash open rather than a live print, so it rides along as context.
    """

    def __init__(self, interval=None):
        super().__init__(daemon=True, name="iopen")
        self.pace = Pacer(interval or REST_EVERY.get(IOPEN_URL, 3.0))

    def run(self):
        while True:
            t = now()
            try:
                r = REQ.get(IOPEN_URL, timeout=10, headers={"Accept": "application/json"})
                lat = (now() - t) * 1000.0
                self.pace.check(r)
                j = r.json()
                inputs = j.get("inputs") or {}
                meta = j.get("meta") or {}
                fut = num(inputs.get("futures_price"))
                io = num(j.get("implied_open"))
                ch = num(j.get("implied_change"))
                vix = num(meta.get("vix"))
                note = f"impl open {io:,.2f}" if io is not None else "implied open"
                if ch is not None:
                    note += f" ({ch:+.2f})"
                if vix:
                    note += f" VIX {vix:g}"
                publish("IMPLIEDOPEN", fut, exch_ts=None, lat_ms=lat, note=note,
                        implied_open=io, implied_change=ch,
                        carry_basis=iopen_carry_basis(fut, io, inputs, meta),
                        spot=num(inputs.get("spot_price")),
                        sigma_1d=num(j.get("sigma_1d")),
                        futures_ticker=meta.get("futures_ticker"),
                        reported=j.get("timestamp"))
            except Exception as e:
                fail("IMPLIEDOPEN", e)
            refresh_close_anchor()
            if not self.pace.wait():
                return


class PolyPerpFeed(threading.Thread):
    """Polymarket Perps SP500-USD: socket BBO + trades, REST tickers fallback.

    Subscribe is {"id":1,"req":"sub","chs":["bbo::<iid>","trades::<iid>"]}.
    Envelopes carry `ts` (server send) and `ets` (newest reflected event) in ms,
    so their difference is the exchange's own delay -- reported in the note.
    REST /v1/info/tickers only fills in mark/index when the socket goes quiet.
    """

    def __init__(self):
        super().__init__(daemon=True, name="pperp")
        self.iid = None

    def _resolve(self):
        try:
            for i in REQ.get(f"{PPERP_BASE}/v1/info/instruments", timeout=12).json():
                sym = str(i.get("symbol", "")).upper()
                dsp = str(i.get("display_symbol") or "").upper()
                if sym == PPERP_SYMBOL.upper() or dsp.startswith("USA500"):
                    self.iid = i["instrument_id"]
                    log(f"POLY-PERP instrument {self.iid} ({sym}, "
                        f"{i.get('display_symbol')})")
                    return True
        except Exception as e:
            fail("POLY-PERP", e)
        return False

    def _snapshot(self):
        if self.iid is None:
            return
        t0 = now()
        try:
            r = REQ.get(f"{PPERP_BASE}/v1/info/tickers",
                        params={"instrument_id": self.iid}, timeout=12)
            lat = (now() - t0) * 1000.0
            t = (r.json() or [{}])[0]
            mark, mid = num(t.get("mark_price")), num(t.get("mid_price"))
            px = mid or mark or num(t.get("last_price"))
            if px is not None:
                publish("POLY-PERP", px, exch_ts=epoch_of(t.get("timestamp")),
                        lat_ms=lat, note=f"rest mark {mark} idx {num(t.get('index_price'))}",
                        index_price=num(t.get("index_price")), mark_price=mark,
                        open_interest=num(t.get("open_interest")),
                        funding_rate=num(t.get("funding_rate")))
        except Exception as e:
            fail("POLY-PERP", e)

    def run(self):
        if not self._resolve():
            STOP.wait(10)
        while not STOP.is_set():
            if self.iid is None and not self._resolve():
                STOP.wait(10)
                continue
            try:
                ws = ws_connect(PPERP_WS, timeout=12,
                                                 header=[f"User-Agent: {UA}"])
                ws.send(json.dumps({"id": 1, "req": "sub",
                                    "chs": [f"bbo::{self.iid}", f"trades::{self.iid}"]}))
                ws.settimeout(2)
                self._snapshot()
                last_rest = now()
                while not STOP.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        raw = None
                    if raw is not None:
                        self._handle(raw)
                    # Timed off the clock, not off socket traffic. This market is
                    # thin enough that the socket can sit quiet or send nothing but
                    # heartbeats for a minute; gating the refresh behind a message
                    # left the quote 50 s old while the feed still looked live.
                    if now() - last_rest > 20:
                        self._snapshot()
                        last_rest = now()
            except Exception as e:
                if not STOP.is_set():
                    fail("POLY-PERP", e)
                    STOP.wait(3)

    def _handle(self, raw):
        try:
            j = jloads(raw)
        except Exception:
            return
        ch = str(j.get("ch") or "")
        ts, ets = j.get("ts"), j.get("ets")
        xchg = f"{(ts - ets) / 1000.0:.3f}s" if (ts and ets) else "unknown"
        if ch.startswith("bbo::"):
            d = j.get("data") or {}
            bp, ap = num(d.get("bp")), num(d.get("ap"))
            if bp and ap:
                publish("POLY-PERP", (bp + ap) / 2.0,
                        exch_ts=epoch_of(ets) or epoch_of(ts), lat_ms=None,
                        note=f"bbo {bp:g}/{ap:g} xchg {xchg}",
                        bid=bp, ask=ap, spread=ap - bp, sequence=j.get("sq"),
                        xchg_delay_ms=(ts - ets) if (ts and ets) else None)
        elif ch.startswith("trades::"):
            for tr in (j.get("data") or []):
                p = num(tr.get("price"))
                if p is not None:
                    publish("POLY-PERP", p, exch_ts=epoch_of(tr.get("timestamp")),
                            lat_ms=None, note=f"trade {p:g} xchg {xchg}",
                            last_trade=p, sequence=j.get("sq"))


# -------------------------------------------------------------------- TRADEXYZ
class TradeXyzFeed(threading.Thread):
    """trade[XYZ] xyz:SP500 on Hyperliquid: bbo + trades WS, REST ctx fallback.

    Subscribe is {"method":"subscribe","subscription":{"type":"bbo",
    "coin":"xyz:SP500"}} (same for "trades"). Both push an ms `time`, so this
    venue contributes a real exchange timestamp rather than poll latency alone.
    REST metaAndAssetCtxs(dex=xyz) refills the level during quiet spells and
    carries mark/oracle/OI/funding for the note. No key, no browser.
    """

    def __init__(self):
        super().__init__(daemon=True, name="tradexyz")

    def _snapshot(self):
        t0 = now()
        try:
            r = REQ.post(HL_INFO, json={"type": "metaAndAssetCtxs",
                                        "dex": TRADEXYZ_DEX}, timeout=12)
            lat = (now() - t0) * 1000.0
            meta, ctxs = r.json()
            names = [u.get("name") for u in (meta.get("universe") or [])]
            if TRADEXYZ_COIN not in names:
                fail("TRADEXYZ", f"{TRADEXYZ_COIN} not on dex {TRADEXYZ_DEX!r}")
                return
            ctx = ctxs[names.index(TRADEXYZ_COIN)] or {}
            px = (num(ctx.get("midPx")) or num(ctx.get("markPx"))
                  or num(ctx.get("oraclePx")))
            if px is None:
                return
            orc = num(ctx.get("oraclePx"))
            note = f"rest mid {px:,.2f}" + (f" oracle {orc:,.2f}" if orc else "")
            publish("TRADEXYZ", px, exch_ts=None, lat_ms=lat, note=note,
                    mark=num(ctx.get("markPx")), oracle=orc,
                    prev_day=num(ctx.get("prevDayPx")),
                    funding=num(ctx.get("funding")),
                    open_interest=num(ctx.get("openInterest")),
                    day_volume=num(ctx.get("dayNtlVlm")))
        except Exception as e:
            fail("TRADEXYZ", e)

    def run(self):
        while not STOP.is_set():
            try:
                ws = ws_connect(HL_WS, timeout=12,
                                                 header=[f"User-Agent: {UA}"])
                ws.settimeout(30)
                for kind in ("bbo", "trades"):
                    ws.send(json.dumps({"method": "subscribe",
                                        "subscription": {"type": kind,
                                                         "coin": TRADEXYZ_COIN}}))
                self._snapshot()
                last_rest = now()
                while not STOP.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        self._snapshot()
                        last_rest = now()
                        continue
                    self._handle(raw)
                    if now() - last_rest > 20:
                        self._snapshot()
                        last_rest = now()
            except Exception as e:
                if not STOP.is_set():
                    fail("TRADEXYZ", e)
                    STOP.wait(3)

    def _handle(self, raw):
        try:
            j = jloads(raw)
        except Exception:
            return
        ch = j.get("channel")
        if ch == "error":
            fail("TRADEXYZ", j.get("data"))
            return
        d = j.get("data") or {}
        if ch == "bbo":
            lv = d.get("bbo") or []
            if len(lv) < 2:
                return
            bp, ap = num((lv[0] or {}).get("px")), num((lv[1] or {}).get("px"))
            if bp and ap:
                publish("TRADEXYZ", (bp + ap) / 2.0, exch_ts=epoch_of(d.get("time")),
                        lat_ms=None, note=f"bbo {bp:g}/{ap:g}",
                        bid=bp, ask=ap, spread=ap - bp)
        elif ch == "trades":
            for tr in (d if isinstance(d, list) else [d]):
                p = num(tr.get("px"))
                if p is not None:
                    publish("TRADEXYZ", p, exch_ts=epoch_of(tr.get("time")),
                            lat_ms=None, note=f"trade {p:g}", last_trade=p,
                            side=tr.get("side"), size=num(tr.get("sz")))


def dig(obj, path):
    """Nested JSON lookup: dig(j, ('data', 0, 'lastPr'))."""
    for k in path or ():
        try:
            obj = obj[k]
        except (KeyError, IndexError, TypeError):
            return None
    return obj


def find_obj(node, key, value):
    """First dict whose `key` field equals `value` (list-of-all-tickers replies)."""
    want = str(value).upper()
    if isinstance(node, dict):
        if str(node.get(key, "")).upper() == want:
            return node
        for v in node.values():
            hit = find_obj(v, key, value)
            if hit is not None:
                return hit
    elif isinstance(node, list):
        for v in node:
            hit = find_obj(v, key, value)
            if hit is not None:
                return hit
    return None


def arcus_spy(j):
    for m in (j or {}).get("markets") or []:
        if str(m.get("marketDisplayName", "")).upper() == "SPY-USD":
            return m
    return {}


class SpySocketFeed(threading.Thread):
    """Public tick socket for one SPY-complex venue; `kind` picks the shapes.

    Every venue here pushes an exchange timestamp in ms (Phemex spot in ns),
    which is what makes them comparable to KALSHI/TRADEXYZ instead of just
    reporting poll latency.
    """

    def __init__(self, spec):
        super().__init__(daemon=True, name=spec["name"].lower())
        self.spec = spec

    def run(self):
        sp = self.spec
        hdr = [f"User-Agent: {UA}"]
        if sp.get("origin"):
            hdr.append(f"Origin: https://{sp['origin']}")
        msgs = sp["sub"] if isinstance(sp["sub"], list) else [sp["sub"]]
        while not STOP.is_set():
            try:
                ws = ws_connect(sp["url"], timeout=15, header=hdr)
                for m in msgs:
                    m = dict(m)
                    if sp["kind"] == "gate":       # gate wants a client time
                        m["time"] = int(now())
                    ws.send(json.dumps(m))
                # Short recv timeout so keepalives go out on a clock, not only
                # when a message happens to arrive; a socket silent for
                # WS_SILENT_S (half-open after a network change) is rebuilt.
                ws.settimeout(5)
                last_ping = last_msg = now()
                ka = WS_KEEPALIVE.get(sp["kind"])
                while not STOP.is_set():
                    if ka and now() - last_ping > ka[0]:
                        ws.send(ka[1])
                        last_ping = now()
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        if now() - last_msg > WS_SILENT_S:
                            raise TimeoutError(f"silent {WS_SILENT_S}s, reconnecting")
                        continue
                    last_msg = now()
                    if isinstance(raw, (bytes, bytearray)):   # HTX gzips its frames
                        try:
                            raw = gzip.decompress(raw)
                        except Exception:
                            pass
                        if isinstance(raw, (bytes, bytearray)):
                            raw = raw.decode("utf-8", "replace")
                    if not raw or raw == "pong":      # close frame / Bitget pong
                        continue
                    try:
                        msg = jloads(raw)
                    except ValueError:
                        continue
                    if isinstance(msg, dict) and "ping" in msg:   # HTX keepalive
                        ws.send(json.dumps({"pong": msg["ping"]}))
                        continue
                    self._handle(msg)
                ws.close()
            except Exception as e:
                if not STOP.is_set():
                    fail(sp["name"], e)
                    STOP.wait(3)

    def _pub(self, px, ts, note, **extra):
        if px is not None:
            publish(self.spec["name"], px, exch_ts=ts, lat_ms=None,
                    note=f"{self.spec['tag']} {note}"[:46], **extra)

    def _handle(self, j):
        k = self.spec["kind"]
        if k == "bitget":
            for d in j.get("data") or []:
                self._pub(num(d.get("lastPr")), epoch_of(d.get("ts")),
                          f"ws bid {num(d.get('bidPr'))}",
                          bid=num(d.get("bidPr")), ask=num(d.get("askPr")))
        elif k == "mexc":
            d = j.get("data")
            if isinstance(d, dict):     # the 'rs.sub.ticker' ack carries data:"success"
                self._pub(num(d.get("lastPrice")), epoch_of(d.get("timestamp")),
                          "ws tick", index=num(d.get("indexPrice")))
        elif k == "htx":
            if str(j.get("ch") or "").endswith(".detail"):
                t = j.get("tick") or {}
                self._pub(num(t.get("close")),
                          epoch_of(j.get("ts") or t.get("ts")), "ws detail")
        elif k == "deribit":
            d = (j.get("params") or {}).get("data") or {}
            self._pub(num(d.get("last_price")), epoch_of(d.get("timestamp")),
                      f"ws mark {num(d.get('mark_price'))}",
                      index=num(d.get("index_price")))
        elif k == "okx":
            for d in j.get("data") or []:
                self._pub(num(d.get("last")), epoch_of(d.get("ts")),
                          f"ws bid {num(d.get('bidPx'))}",
                          bid=num(d.get("bidPx")), ask=num(d.get("askPx")))
        elif k == "gate":
            res = j.get("result")
            for d in (res if isinstance(res, list) else [res] if res else []):
                if isinstance(d, dict):
                    self._pub(num(d.get("last")),
                              epoch_of(j.get("time_ms") or d.get("time_ms")),
                              f"ws mark {num(d.get('mark_price'))}",
                              index=num(d.get("index_price")))
        elif k == "phemex":
            # One spot symbol per frame; everything else in the frame is another
            # listing. Prices arrive as integers scaled by 1e8.
            d = j.get("spot_market24h") or {}
            if str(d.get("symbol") or "").upper() != PHEMEX_SPOT:
                return
            bid, ask = num(d.get("bidEp")), num(d.get("askEp"))
            last, idx = num(d.get("lastEp")), num(d.get("indexEp"))
            scale = lambda v: v / 1e8 if v else None
            self._pub(scale(last), epoch_unit(j.get("timestamp"), "ns"),
                      f"ws bid {scale(bid)}",
                      bid=scale(bid), ask=scale(ask), index=scale(idx))


WS_SILENT_S = 60
# kind -> (seconds between pings, frame). Each venue closes a session that
# never pings: MEXC after ~60 s, Bitget after ~120 s, Phemex DataGW likewise.
WS_KEEPALIVE = {
    "bitget": (25, "ping"),
    "mexc": (15, json.dumps({"method": "ping"})),
    "deribit": (25, json.dumps({"jsonrpc": "2.0", "id": 9, "method": "public/test",
                                "params": {}})),
    "phemex": (20, json.dumps({"id": 0, "method": "server.ping", "params": []})),
}


class PoolFeed(threading.Thread):
    """Uniswap-v3 pool log subscription -- push, not poll.

    The Swap event carries sqrtPriceX96, so the price is decoded from the event
    itself; the only extra call is the block timestamp, which is what makes the
    age column meaningful for a DEX row.
    """

    def __init__(self, sp):
        super().__init__(daemon=True, name=f"spy-pool-{sp['name']}")
        self.sp = sp
        self.orient = {}
        self.blk_ts = {}

    @staticmethod
    def _rpc(url, method, params, timeout=10):
        r = REQ.post(url, json={"jsonrpc": "2.0", "id": 1,
                                "method": method, "params": params}, timeout=timeout)
        j = r.json()
        if "error" in j:
            raise RuntimeError((j.get("error") or {}).get("message", "rpc error"))
        return j.get("result")

    def _side(self, sp):
        """Which token is token0 -- the pool decides, not the dexscreener pair."""
        key = sp["pool"]
        if key not in self.orient:
            t0 = self._rpc(sp["http"], "eth_call",
                           [{"to": sp["pool"], "data": "0x0dfe1681"}, "latest"])
            if not isinstance(t0, str) or len(t0) < 42:
                raise RuntimeError("token0() unavailable")
            self.orient[key] = ("0x" + t0[-40:]).lower() == sp["base"].lower()
        return self.orient[key]

    def _price(self, sp, sqrt_x96):
        """sqrtPriceX96 -> quote units per base token.

        A mis-decoded word (or a pool mid-migration) yields an absurd price, and
        one absurd row is enough to poison the shared anchor ratio for every
        SPY-complex venue, so anything outside a plausible equity band is
        rejected rather than published.
        """
        if not (0 < sqrt_x96 < 2 ** 160):
            return None
        base_is_t0 = self._side(sp)
        dec0 = sp["dec_base"] if base_is_t0 else sp["dec_quote"]
        dec1 = sp["dec_quote"] if base_is_t0 else sp["dec_base"]
        ratio = (sqrt_x96 / 2.0 ** 96) ** 2 * 10.0 ** (dec0 - dec1)
        if ratio <= 0:
            return None
        px = ratio if base_is_t0 else 1.0 / ratio
        return px if 10.0 <= px <= 1e6 else None

    def _publish(self, sp, sqrt_x96, ts, how):
        px = self._price(sp, sqrt_x96)
        if px is None:
            fail(sp["name"], ValueError(f"implausible sqrtPriceX96 {sqrt_x96}"))
            return
        publish(sp["name"], px, exch_ts=ts, lat_ms=None,
                note=f"{sp['tag']} {how}" + ("" if ts else " (no venue ts)"))

    def _seed(self, sp):
        r = self._rpc(sp["http"], "eth_call",
                      [{"to": sp["pool"], "data": "0x3850c7bd"}, "latest"])
        if isinstance(r, str) and len(r) >= 66:
            self._publish(sp, int(r[2:66], 16), None, "slot0")

    def _stream(self, sp):
        ws = ws_connect(sp["ws"], timeout=20)
        ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe",
                            "params": ["logs", {"address": sp["pool"],
                                                 "topics": [SWAP_V3]}]}))
        ack = jloads(ws.recv())
        if "error" in ack:
            ws.close()
            raise RuntimeError((ack.get("error") or {}).get("message", "subscribe refused"))
        try:
            self._seed(sp)                       # not blank between swaps
        except Exception as e:
            fail(sp["name"], e)
        ws.settimeout(90)
        while not STOP.is_set():
            msg = jloads(ws.recv())
            res = (msg.get("params") or {}).get("result") or {}
            data = (res.get("data") or "")[2:]
            if len(data) < 192:
                continue
            # Swap data words: amount0, amount1, sqrtPriceX96, liquidity, tick
            sqrt_x96 = int(data[128:192], 16)
            # Several swaps often land in one block, and each used to pay its
            # own eth_getBlockByNumber round trip before the price went out.
            bn = res.get("blockNumber")
            ts = self.blk_ts.get(bn)
            if ts is None:
                try:
                    blk = self._rpc(sp["http"], "eth_getBlockByNumber",
                                    [bn, False], timeout=6)
                    ts = float(int((blk or {}).get("timestamp", "0x0"), 16)) or None
                except Exception:
                    pass
                if ts:
                    self.blk_ts[bn] = ts
                    if len(self.blk_ts) > 256:
                        self.blk_ts.pop(next(iter(self.blk_ts)))
            self._publish(sp, sqrt_x96, ts, "push")
        ws.close()

    def run(self):
        sp = self.sp
        while not STOP.is_set():
            try:
                self._stream(sp)
            except websocket.WebSocketTimeoutException:
                continue          # an idle pool is silent, not broken
            except Exception as e:
                if not STOP.is_set():
                    fail(sp["name"], e)
                STOP.wait(5)


class DexFeed(threading.Thread):
    """Dexscreener token endpoint -- the only public price for the DEX-only
    SPY contracts (Robinhood Chain, ETH/BSC Ondo, Solana pools). One request per
    contract: batching them silently truncates at 30 pairs and drops tokens.
    The requests go out together, so a cycle costs the slowest fetch rather
    than the sum of six (~1.5 s of extra staleness on the last row)."""

    BASE = "https://api.dexscreener.com/latest/dex/tokens/"

    def __init__(self, interval):
        super().__init__(daemon=True, name="spy-dex")
        self.pace = Pacer(interval)
        self.pool = ThreadPoolExecutor(max_workers=len(DEX_SPY),
                                       thread_name_prefix="spy-dex")

    def _one(self, sp):
        t0 = now()
        try:
            r = REQ.get(self.BASE + sp["addr"], timeout=10)
            lat = (now() - t0) * 1000.0
            self.pace.check(r)          # one shared quota: any 429 slows the batch
            pairs = (r.json() or {}).get("pairs")
            px, npools, vol = dex_price(pairs, sp["addr"])
            publish(sp["name"], px, exch_ts=None, lat_ms=lat,
                    note=(f"{sp['tag']} dex {npools} pools ${vol:,.0f}/24h"
                          if px is not None else
                          f"{sp['tag']} dex (no live pools)"),
                    prev_day=dex_prev_px(pairs, sp["addr"], px))
        except Exception as e:
            fail(sp["name"], e)

    def run(self):
        while True:
            list(self.pool.map(self._one, DEX_SPY))
            if not self.pace.wait():
                return


class SpyRestFeed(threading.Thread):
    """SPY-complex venues with no public tick socket (Binance SPYB, Jupiter, ARCUS).

    Specs sharing a URL share one request. Each distinct URL runs its own
    fixed-rate loop (Pacer) at its REST_EVERY cadence, so a slow ARCUS reply no
    longer holds back the Binance poll the way one shared batch did. Keyless
    Jupiter answers 429 at one call per 1.5 s, so it starts slower and the
    Pacer doubles its period on every 429 (up to 30 s), relaxing back once calls
    succeed -- a throttled poll is fresher than one that fails a third of the time.
    """

    def __init__(self, interval):
        super().__init__(daemon=True, name="spy-rest")
        self.groups = {}
        for sp in REST_SPY:
            self.groups.setdefault(sp["url"], []).append(sp)
        self.pace = {u: Pacer(REST_EVERY.get(u, interval)) for u in self.groups}
        self.pool = ThreadPoolExecutor(max_workers=len(self.groups),
                                       thread_name_prefix="spy-rest")

    def _fetch(self, url, specs):
        t0 = now()
        try:
            r = REQ.get(url, timeout=10)
            lat = (now() - t0) * 1000.0
            self.pace[url].check(r)
            j = r.json()
        except Exception as e:
            for sp in specs:
                fail(sp["name"], e)
            return
        for sp in specs:
            try:
                if sp.get("pick") == "arcus":
                    base = arcus_spy(j)
                elif sp.get("pick_key"):
                    base = j.get(sp["pick_key"]) or {}
                elif sp.get("find"):
                    base = find_obj(j, sp["find"][0], sp["find"][1]) or {}
                else:
                    base = j
                px = num(dig(base, sp["price"]))
                ts = (epoch_unit(dig(base, sp["ts"]), sp.get("unit", "ms"))
                      if sp.get("ts") else None)
                publish(sp["name"], px, exch_ts=ts, lat_ms=lat,
                        note=f"{sp['tag']} rest" + ("" if ts else " (no venue ts)"),
                        prev_day=(num(dig(base, sp["prev"])) if sp.get("prev")
                                  else None))
            except Exception as e:
                fail(sp["name"], e)

    def _loop(self, url):
        while True:
            self._fetch(url, self.groups[url])
            if not self.pace[url].wait():
                return

    def run(self):
        list(self.pool.map(self._loop, self.groups))


# ------------------------------------------------------- BROKER CFDs (direct)
# The S&P 500 CFDs TradingView relays from brokers, taken from the broker's own
# public feed instead. None needs an account; all three were found behind the
# brokers' marketing-site price widgets, so they are undocumented and may move.
#
#   CAP-US500  Capital.com US500. Pusher socket the website ticker uses: channel
#              = the instrument id, event `bbo` = {ts, bid, ask, bidV, askV}, ms
#              epoch stamp. Probed ~1-3 pushes/s, never closer than ~300 ms.
#   EC-SPX500  Eightcap SPX500. Website pricing socket; the URL carries uid/ruid
#              tokens from /api/pricing-ws, re-fetched on every reconnect in case
#              they rotate. timestamp_ms is MetaTrader server time (UTC+2/+3),
#              so the whole-hour offset to our clock is removed before use.
#   PX-US500   PrimeXBT US500. Its public socket is conflated to ~1/s, but the
#              keyless v3 bars endpoint carries the forming 1-min bar whose close
#              is the last price and moves several times a second, so a fast
#              poll beats the socket. No per-tick stamp: the bar time is the
#              minute start, so this row is poll latency only, like REST rows.
#   B2-SPXUSD  B2PRIME SPXUSD. Guest market-data hub of its B2TRADER web
#              terminal: ASP.NET Core SignalR (JSON, 0x1e-delimited), stream
#              target `Tob` -> bid/ask. Probed ~2/s quiet, min gap ~95 ms. No
#              venue stamp.
#   TN-US500   Trade Nation US 500. Marketing-site socket.io (Engine.IO v3);
#              `onFeedIn` = "id,sell,buy,chg,high,low,mid,". The host is named
#              "delayed" -- the row's dev against the pack will say whether it
#              really is. chg is the day change, so mid - chg is a prev close.
# Endpoints and symbols live with the other venue constants (CAP_WS, EC_CFG, ...).


class CapitalFeed(threading.Thread):
    """Capital.com US500 over the website's Pusher socket (see BROKER CFDs)."""

    NAME = "CAP-US500"

    def __init__(self):
        super().__init__(daemon=True, name="capital")

    def run(self):
        while not STOP.is_set():
            try:
                ws = ws_connect(CAP_WS, timeout=12, origin="https://capital.com",
                                header=[f"User-Agent: {UA}"])
                ws.settimeout(30)
                ws.send(json.dumps({"event": "pusher:subscribe",
                                    "data": {"channel": CAP_CHANNEL}}))
                quiet = 0
                while not STOP.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        quiet += 1
                        if quiet * 30 >= WS_SILENT_S * 2:
                            raise RuntimeError("capital: no data, reconnecting")
                        ws.send('{"event":"pusher:ping","data":{}}')
                        continue
                    if not raw:
                        raise RuntimeError("capital: socket closed")
                    quiet = 0
                    self._handle(ws, raw)
            except Exception as e:
                if not STOP.is_set():
                    fail(self.NAME, e)
                    STOP.wait(3)

    def _handle(self, ws, raw):
        j = jloads(raw)
        ev = j.get("event")
        if ev == "pusher:ping":
            ws.send('{"event":"pusher:pong","data":{}}')
            return
        if ev == "pusher:error":
            fail(self.NAME, j.get("data"))
            return
        if ev != "bbo":
            return
        d = j.get("data")
        d = jloads(d) if isinstance(d, str) else (d or {})
        bp, ap = num(d.get("bid")), num(d.get("ask"))
        if bp and ap:
            publish(self.NAME, (bp + ap) / 2.0, exch_ts=epoch_of(d.get("ts")),
                    note=f"bbo {bp:g}/{ap:g}", bid=bp, ask=ap, spread=ap - bp,
                    bid_size=num(d.get("bidV")), ask_size=num(d.get("askV")))


class EightcapFeed(threading.Thread):
    """Eightcap SPX500 over the website's pricing socket (see BROKER CFDs)."""

    NAME = "EC-SPX500"

    def __init__(self):
        super().__init__(daemon=True, name="eightcap")
        self.off = None          # MT server clock - UTC, whole hours

    def run(self):
        while not STOP.is_set():
            try:
                url = REQ.get(EC_CFG, timeout=10,
                              headers={"Referer": "https://www.eightcap.com/"}
                              ).json()["url"]
                ws = ws_connect(url, timeout=12, origin="https://www.eightcap.com",
                                header=[f"User-Agent: {UA}"])
                ws.settimeout(WS_SILENT_S)
                ws.send(json.dumps({"symbols": [EC_SYMBOL]}))
                while not STOP.is_set():
                    raw = ws.recv()          # timeout -> reconnect via except
                    if not raw:
                        raise RuntimeError("eightcap: socket closed")
                    self._handle(raw)
            except Exception as e:
                if not STOP.is_set():
                    fail(self.NAME, e)
                    STOP.wait(3)

    def _handle(self, raw):
        d = jloads(raw)
        if d.get("symbol") != EC_SYMBOL:
            return
        bp, ap = num(d.get("bid")), num(d.get("ask"))
        ts = epoch_of(d.get("timestamp_ms"))
        if ts is not None:
            # Server time is a broker timezone, not UTC. Snap the gap to whole
            # hours once (it only changes at a DST switch, so re-learn if the
            # corrected stamp ever drifts more than 30 min off our clock).
            t = getattr(ARRIVAL, "t", None) or now()
            if self.off is None or abs(ts - self.off - t) > 1800:
                self.off = round((ts - t) / 3600.0) * 3600.0
            ts -= self.off
        if bp and ap:
            publish(self.NAME, (bp + ap) / 2.0, exch_ts=ts,
                    note=f"bbo {bp:g}/{ap:g}" + (f" srv{self.off / 3600:+.0f}h"
                                                 if self.off else ""),
                    bid=bp, ask=ap, spread=ap - bp)


class PrimeXbtFeed(threading.Thread):
    """PrimeXBT US500 by polling the keyless forming 1-min bar (see BROKER CFDs)."""

    NAME = "PX-US500"

    def __init__(self):
        super().__init__(daemon=True, name="primexbt")
        self.pace = Pacer(PX_EVERY)

    def run(self):
        while True:
            t0 = now()
            try:
                r = REQ.get(PX_BARS, timeout=5)
                lat = (now() - t0) * 1000.0
                self.pace.check(r)
                bar = (r.json().get("bars") or [None])[-1] or {}
                px = num(bar.get("close"))
                if px is not None:
                    publish(self.NAME, px, exch_ts=None, lat_ms=lat,
                            note=f"bar last {px:g} vol {bar.get('volume')} (no venue ts)",
                            bar_open=num(bar.get("open")),
                            bar_volume=num(bar.get("volume")))
            except Exception as e:
                fail(self.NAME, e)
            if not self.pace.wait():
                return


class B2PrimeFeed(threading.Thread):
    """B2PRIME SPXUSD over the B2TRADER guest SignalR hub (see BROKER CFDs)."""

    NAME = "B2-SPXUSD"
    RS = "\x1e"

    def __init__(self):
        super().__init__(daemon=True, name="b2prime")

    def run(self):
        while not STOP.is_set():
            try:
                ws = ws_connect(B2_WS, timeout=12, header=[f"User-Agent: {UA}"])
                ws.send(json.dumps({"protocol": "json", "version": 1}) + self.RS)
                ws.recv()                                    # '{}' handshake ack
                ws.settimeout(15)
                ws.send(json.dumps({"type": 4, "invocationId": "1", "target": "Tob",
                                    "arguments": [[B2_MARKET]]}) + self.RS)
                quiet = 0
                while not STOP.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        quiet += 1
                        if quiet * 15 >= WS_SILENT_S * 2:
                            raise RuntimeError("b2prime: no data, reconnecting")
                        ws.send('{"type":6}' + self.RS)       # SignalR ping
                        continue
                    if not raw:
                        raise RuntimeError("b2prime: socket closed")
                    quiet = 0
                    for part in raw.split(self.RS):
                        if part:
                            self._handle(jloads(part))
            except Exception as e:
                if not STOP.is_set():
                    fail(self.NAME, e)
                    STOP.wait(3)

    def _handle(self, j):
        typ = j.get("type")
        if typ == 7:                                         # server close
            raise RuntimeError(f"b2prime: closed {j.get('error')}")
        if typ == 3 and j.get("error"):                      # stream completed
            raise RuntimeError(f"b2prime: {j['error']}")
        if typ != 2:
            return
        for mk in (j.get("item") or {}).get("markets") or []:
            if mk.get("marketId") != B2_MARKET:
                continue
            bp, ap = num(mk.get("bid")), num(mk.get("ask"))
            if bp and ap:
                publish(self.NAME, (bp + ap) / 2.0, exch_ts=None,
                        note=f"bbo {bp:g}/{ap:g} (no venue ts)",
                        bid=bp, ask=ap, spread=ap - bp)


class TradeNationFeed(threading.Thread):
    """Trade Nation US 500 over the marketing-site socket.io feed (see BROKER CFDs)."""

    NAME = "TN-US500"

    def __init__(self):
        super().__init__(daemon=True, name="tradenation")

    def run(self):
        while not STOP.is_set():
            try:
                ws = ws_connect(TN_WS, timeout=12, origin="https://tradenation.com",
                                header=[f"User-Agent: {UA}"])
                ws.settimeout(20)                # Engine.IO pingInterval is 25 s
                last_ping = now()
                while not STOP.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        raw = ""
                        if now() - last_ping > WS_SILENT_S * 2:
                            raise RuntimeError("tradenation: no data, reconnecting")
                    if raw is None:
                        raise RuntimeError("tradenation: socket closed")
                    if now() - last_ping >= 20:
                        ws.send("2")             # Engine.IO v3: client pings
                        last_ping = now()
                    if raw.startswith("0"):      # open
                        continue
                    if raw.startswith("40"):     # namespace connected
                        ws.send(f'42["subscribe",{TN_QUOTE}]')
                    elif raw.startswith("42"):
                        self._handle(raw[2:])
            except Exception as e:
                if not STOP.is_set():
                    fail(self.NAME, e)
                    STOP.wait(3)

    def _handle(self, body):
        ev, data = jloads(body)
        if ev != "onFeedIn" or not isinstance(data, str):
            return
        f = data.split(",")
        if len(f) < 7 or f[0] != str(TN_QUOTE):
            return
        sell, buy, chg, mid = num(f[1]), num(f[2]), num(f[3]), num(f[6])
        if not (sell and buy):
            return
        mid = mid or (sell + buy) / 2.0
        publish(self.NAME, mid, exch_ts=None,
                note=f"bbo {sell:g}/{buy:g} (no venue ts)",
                bid=sell, ask=buy, spread=buy - sell, day_high=num(f[4]),
                day_low=num(f[5]),
                prev_close=(mid - chg) if chg is not None else None)


# ----------------------------------------------------------------- TRADINGVIEW
def slab_frames(raw):
    """Split TradingView socket.io framing into message payloads."""
    out, i = [], 0
    while i < len(raw):
        if raw.startswith("~m~", i):
            j = raw.find("~m~", i + 3)
            if j < 0:
                break
            try:
                ln = int(raw[i + 3:j])
            except ValueError:
                i = j + 3
                continue
            s = j + 3
            out.append(raw[s:s + ln])
            i = s + ln
        elif raw.startswith("~h~", i):
            j = raw.find("~m~", i)
            if j < 0:
                break
            out.append(raw[i:j])
            i = j
        else:
            i += 1
    return out


class TradingViewFeed(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True, name="tv")
        self.by_sym = {sym: name for name, sym in TV_SYMBOLS.items()}
        self.q = {name: {} for name in TV_SYMBOLS}

    @staticmethod
    def _send(ws, obj):
        m = json.dumps(obj, separators=(",", ":"))
        ws.send(f"~m~{len(m)}~m~{m}")

    def run(self):
        url = ("wss://data.tradingview.com/socket.io/websocket?from=symbols%2F"
               "CME_MINI-ES1%21%2F")
        hdr = [f"User-Agent: {UA}", "Origin: https://www.tradingview.com"]
        while not STOP.is_set():
            try:
                ws = ws_connect(url, timeout=15, header=hdr)
                self._send(ws, {"m": "set_auth_token", "p": ["unauthorized_user_token"]})
                self._send(ws, {"m": "quote_create_session", "p": ["qs_es"]})
                self._send(ws, {"m": "quote_set_fields",
                                "p": ["qs_es", "lp", "lp_time", "bid", "ask", "volume",
                                      "ch", "chp", "update_mode", "current_session",
                                      "prev_close_price", "rtc_time"]})
                self._send(ws, {"m": "quote_add_symbols",
                                "p": ["qs_es", *TV_SYMBOLS.values()]})
                ws.settimeout(45)
                while not STOP.is_set():
                    raw = ws.recv()
                    for payload in slab_frames(raw):
                        if payload.startswith("~h~"):
                            # the echo must be framed like any other message;
                            # a bare "~h~N" is rejected and the socket dropped
                            ws.send(f"~m~{len(payload)}~m~{payload}")
                            continue
                        try:
                            msg = jloads(payload)
                        except Exception:
                            continue
                        m = msg.get("m")
                        if m not in ("qsd", "qsf"):
                            continue
                        for item in (msg.get("p") or [])[1:]:
                            if not isinstance(item, dict):
                                continue
                            name = self.by_sym.get(item.get("n"))
                            if name is None:
                                continue
                            if item.get("s") == "error":
                                fail(name, item.get("errmsg") or item)
                                continue
                            self._absorb(name, item.get("v") or {})
                ws.close()
            except Exception as e:
                if not STOP.is_set():
                    for name in TV_SYMBOLS:
                        fail(name, e)
                    STOP.wait(2)

    def _absorb(self, name, v):
        if not v:
            return
        q = self.q[name]
        q.update(v)
        mode = q.get("update_mode") or ""
        m = re.search(r"delayed_streaming_(\d+)", mode)
        delay = int(m.group(1)) if m else 0
        # SPY's book reads 0/0 outside its sessions; 0 is "no quote", not a price
        b, a = q.get("bid") or None, q.get("ask") or None
        lp = q.get("lp")
        if lp is None:
            lp = (b + a) / 2 if (b and a) else None
        if lp is None:
            return
        publish(name, float(lp), exch_ts=epoch_of(q.get("lp_time")), lat_ms=None,
                note=(f"{TV_SYMBOLS[name]} " + (f"delayed {delay}s" if delay
                                                else "realtime")), bid=b,
                ask=a, volume=q.get("volume"),
                prev_day=num(q.get("prev_close_price")),
                declared_delay_s=delay)


# ---------------------------------------------------------------- POLYMARKET
class PolyFeed(threading.Thread):
    """One CLOB market socket, both SPX and SPY binary assets."""

    def __init__(self):
        super().__init__(daemon=True, name="poly")
        self.assets = {}          # asset id -> (source name, 'up' | 'down')
        self.up = {}              # source name -> up token id

    def _resolve(self):
        for name, slug in POLY_SLUGS.items():
            try:
                r = REQ.get(f"https://gamma-api.polymarket.com/events?slug={slug}",
                            timeout=12)
                m = r.json()[0]["markets"][0]
                toks = m.get("clobTokenIds")
                if isinstance(toks, str):
                    toks = json.loads(toks)
                self.up[name] = str(toks[0])
                self.assets[str(toks[0])] = (name, "up")
                self.assets[str(toks[1])] = (name, "down")
                REF["tok"][name] = {"up": str(toks[0]), "title": m.get("question")}
            except Exception as e:
                fail(name, e)

    def run(self):
        hdr = [f"User-Agent: {UA}"]
        while not STOP.is_set():
            if not self.assets:
                self._resolve()
                if not self.assets:
                    STOP.wait(5)
                    continue
            try:
                ws = ws_connect(POLY_WS, timeout=15, header=hdr)
                ws.send(json.dumps({"assets_ids": list(self.assets), "type": "market"}))
                ws.settimeout(10)
                log(f"POLY socket live ({len(self.up)} markets)")
                while not STOP.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        # The book can be silent for minutes while the market is
                        # dormant, but the socket is still alive: ping it. The
                        # old 30 s timeout tore the subscription down every ~33 s
                        # and blanked both POLY rows until the re-subscribe.
                        ws.send("PING")
                        continue
                    self._handle(raw)
                ws.close()
            except Exception as e:
                if not STOP.is_set():
                    fail("POLY", e)
                    self.assets = {}
                    STOP.wait(2)

    def _handle(self, raw):
        try:
            msg = jloads(raw)
        except Exception:
            return
        for item in (msg if isinstance(msg, list) else [msg]):
            if not isinstance(item, dict):
                continue
            et = item.get("event_type")
            ts = epoch_of(item.get("timestamp"))
            if et == "book":
                aid = str(item.get("asset_id"))
                bids = item.get("bids") or []
                asks = item.get("asks") or []
                bid = max((num(b.get("price")) for b in bids), default=None)
                ask = min((num(a.get("price")) for a in asks), default=None)
                self._emit(aid, bid, ask, ts, "book")
            elif et == "price_change":
                for ch in item.get("price_changes") or []:
                    self._emit(str(ch.get("asset_id")), num(ch.get("best_bid")),
                               num(ch.get("best_ask")), ts, "tick")
            elif et == "last_trade_price":
                aid = str(item.get("asset_id"))
                self._emit(aid, None, None, ts, f"trade {item.get('price')}")

    def _emit(self, aid, bid, ask, ts, kind):
        hit = self.assets.get(aid)
        if not hit:
            return
        name, role = hit
        st = src(name)
        with LOCK:
            if bid is not None:
                st["extra"][f"{role}_bid"] = bid
            if ask is not None:
                st["extra"][f"{role}_ask"] = ask
            ub, ua = st["extra"].get("up_bid"), st["extra"].get("up_ask")
            db, da = st["extra"].get("down_bid"), st["extra"].get("down_ask")
        # p(Up): prefer the Up book; fall back to 1 - Down mid (same market, mirrored)
        if ub is not None and ua is not None:
            p, b, a = (ub + ua) / 2.0, ub, ua
        elif db is not None and da is not None:
            p, b, a = 1.0 - (db + da) / 2.0, 1.0 - da, 1.0 - db
        else:
            return
        publish(name, p, exch_ts=ts, lat_ms=None,
                note=f"{role} {kind}",
                bid=b, ask=a, spread=a - b, up_token=self.up.get(name))


# --------------------------------------------------------------------- output
def px_at(name, t):
    """The venue's quote as it stood at epoch `t` (None if history is shorter)."""
    st = src(name)
    with LOCK:
        s = st["samples"]
        if not s or s[0][0] > t:
            return None
        i = bisect_right(s, (t, float("inf"))) - 1
        return s[i][1] if i >= 0 else None


def learn_anchors():
    """Per-class ES/quote multipliers, learned against the CME tape.

    Two things this has to get right:
      * Multiplicative, not additive. SPY is ~SPX/10, so an additive offset
        turned a $1 SPY move into a 1-pt ES move instead of ~10 -- every
        SPY-complex row (and their disagreements) was compressed 10x.
      * Time-aligned. TV is 600 s delayed, so pairing its price with the
        venue's price *now* folds ten minutes of market move into the anchor,
        and since the anchor re-learned every poll, every anchored row (and so
        the consensus) was dragged back to the delayed tape. The venue is read
        at TV's own print time instead.
    A class is anchored on the median of its members, so one rich instrument
    does not shift its siblings; each row's own premium then shows as dev.
    """
    tv = src("TV")
    es, ets = tv["price"], tv["exch_ts"]
    if not es:
        return
    for k, names in ANCHOR_CLASS.items():
        pxs = [p for p in (px_at(n, ets) for n in names) if p] if ets else []
        how = "aligned"
        if not pxs:
            if ANCHOR_HOW.get(k) == "aligned":
                continue          # keep a good anchor rather than regress
            how = "naive"         # startup, until history covers TV's delay
            pxs = [p for p in (src(n)["price"] for n in names) if p]
        if not pxs:
            continue
        stamp = (ets, es, how, len(pxs))
        if ANCHOR_SEEN.get(k) == stamp:
            continue              # learn once per TV print, not once per poll
        ANCHOR_SEEN[k] = stamp
        m = es / statistics.median(pxs)
        if ANCHOR[k] is None or ANCHOR_HOW.get(k) != how:
            ANCHOR[k] = m         # first aligned value replaces the naive guess
        else:
            ANCHOR[k] = (1 - ANCHOR_ALPHA) * ANCHOR[k] + ANCHOR_ALPHA * m
        ANCHOR_HOW[k] = how


def level_view():
    """-> (rows, ref_name, ref_px); every level venue expressed in ES points."""
    learn_anchors()

    rows = {}
    for name in LEVEL:
        st = src(name)
        es = st["price"]
        if name in ANCHORED:
            _k = ANCHORED[name]
            es = (st["price"] * ANCHOR[_k]) \
                if (st["price"] is not None and ANCHOR[_k] is not None) else None
        age = (now() - st["exch_ts"]) if st["exch_ts"] else None
        rows[name] = {"es": es, "age": age, "lat": st["lat_ms"], "note": st["note"],
                      "xfer": xfer_s(name),
                      "ok": st["ok"], "err": st["err"], "dev": None}
        if es is not None:          # ES-normalized series, used for lag alignment
            st["es_samples"].append((now(), es))
            if len(st["es_samples"]) > 40000:
                del st["es_samples"][:10000]

    # The reference is the freshest live level, preferring a venue that quotes
    # ES itself: a perp is only ratio-anchored to ES, so its book lag would leak
    # into every dev number. But a tape that is minutes stale is worse than a
    # live proxy (TV is 600 s delayed by design), so a tape only anchors while
    # it is fresh enough.
    # A reference that is itself off (BG-SP500 runs ~12 pts over the pack) would
    # shift every dev in the table, so among equally fresh venues prefer one the
    # consensus has not trimmed.
    ref_name, ref_px = ranked_ref(rows)
    if ref_name is None:
        cons = consensus(rows)
        fresh = [n for n in LEVEL if rows[n]["es"] is not None
                 and rows[n]["age"] is not None and rows[n]["age"] <= TAPE_FRESH_S]
        pool = [n for n in fresh if n not in cons["trimmed"]] or fresh or list(LEVEL)
        best = 1e18
        for name in pool:
            r = rows[name]
            if r["es"] is None:
                continue
            a = r["age"] if r["age"] is not None else 1e18
            if a < best:
                ref_name, ref_px, best = name, r["es"], a
    for name in LEVEL:
        r = rows[name]
        r["dev"] = ((r["es"] - ref_px)
                    if (r["es"] is not None and ref_px is not None) else None)
    return rows, ref_name, ref_px


def ranked_ref(rows):
    """First live venue in REF_RANK -> (name, ES level), else (None, None)."""
    t = now()
    for name in REF_RANK:
        r = rows.get(name)
        if r is None or r["es"] is None:
            continue
        st = src(name)
        if st["recv_ts"] is None or t - st["recv_ts"] > CONSENSUS_FRESH_S:
            continue
        if r["age"] is not None and r["age"] > TAPE_FRESH_S:
            continue
        return name, r["es"]
    return None, None


def prob_view(ref_px):
    out = {}
    fp = fair_p(ref_px)
    for name in PROB:
        st = src(name)
        p = st["price"]
        age = (now() - st["exch_ts"]) if st["exch_ts"] else None
        err = (p - fp) if (p is not None and fp is not None) else None
        err_pts = None
        if err is not None and ref_px and REF["spx_close"]:
            z = math.log(ref_px / REF["spx_close"]) / REF["sigma"]
            d = phi(z)
            if d > 1e-9:
                err_pts = err * REF["sigma"] * ref_px / d
        out[name] = (p, fp, err, err_pts, age, st["extra"].get("spread"),
                     st["ok"], st["err"], st["note"])
    return out


def upd_per_min(name, window=60.0):
    st = src(name)
    cut = now() - window
    return sum(1 for t, _ in st["ticks"] if t >= cut) * (60.0 / window)


def _series(ticks):
    ts = [x[0] for x in ticks]
    ps = [x[1] for x in ticks]

    def at(t):
        i = bisect_right(ts, t) - 1
        return ps[i] if i >= 0 else None
    return at


def best_lag(ref_name, name, max_lag=900.0, step=10.0, min_pts=5):
    """Slide `name` against the reference and keep the offset with the least miss.

    Handles feeds that are minutes behind (TradingView 600 s) as well as
    real-time ones, where it lands near 0 and the residual becomes that venue's
    price error at best alignment.
    """
    def series(nm):
        st = src(nm)
        return (st["es_samples"] if st["es_samples"] else st["samples"])[-4000:]

    r, o = series(ref_name), series(name)
    if len(r) < 3 or len(o) < 3:
        return None, 0, None
    f_o = _series(o)
    span = now() - min(r[0][0], o[0][0])
    max_lag = min(max_lag, max(20.0, span * 0.6))
    pts, last = [], -1e9
    for t, p in r:
        if t - last >= 5.0 and (now() - t) > max_lag:
            pts.append((t, p))
            last = t
    if len(pts) < min_pts:
        return None, 0, None
    lag, cost = None, 1e18
    step_i = 0
    while step_i * step <= max_lag:
        lagv = step_i * step
        errs = [abs(f_o(t + lagv) - p) for t, p in pts
                if f_o(t + lagv) is not None]
        if len(errs) >= min_pts:
            c = statistics.mean(errs)
            if c < cost:
                lag, cost = lagv, c
        step_i += 1
    if lag is None:
        return None, 0, None
    return lag, len(pts), round(cost, 2)


def lag_prob(ref_name, name, step_es=1.5, step_p=0.02, window=180.0):
    """Seconds from an ES tick until the binary's p(Up) re-prices the same way."""
    r = src(ref_name)["ticks"][-600:]
    o = src(name)["ticks"][-600:]
    if len(r) < 3 or len(o) < 3:
        return None, 0
    lags = []
    for i in range(1, len(r)):
        t_r, p_r = r[i]
        d = p_r - r[i - 1][1]
        if abs(d) < step_es:
            continue
        sign = 1.0 if d > 0 else -1.0
        for j in range(1, len(o)):
            t_o, p_o = o[j]
            if t_o < t_r - 1.0:
                continue
            if t_o - t_r > window:
                break
            if (p_o - o[j - 1][1]) * sign >= step_p:
                lags.append(t_o - t_r)
                break
    if not lags:
        return None, 0
    return statistics.median(lags), len(lags)


def consensus(levels):
    """Robust cross-venue ES level: median of live, timestamp-fresh rows.

    The mean would be dragged by exactly the rows we want to audit (BG-SP500
    runs 14 pts over, GATE 8 under), so use a median and then trim anything
    more than CONSENSUS_MAX_DEV from it. A row has to have been received in
    the last CONSENSUS_FRESH_S seconds and, where it carries an exchange
    stamp, that stamp has to be fresh too -- otherwise TradingView's 600 s
    delay would vote on 'now'.
    """
    live = {}
    for name, row in levels.items():
        st = src(name)
        if row["es"] is None or st["price"] is None or st["recv_ts"] is None:
            continue
        if now() - st["recv_ts"] > CONSENSUS_FRESH_S:
            continue
        if st["exch_ts"] is not None and now() - st["exch_ts"] > TAPE_FRESH_S:
            continue
        live[name] = row["es"]
    if not live:
        return {"px": None, "n": 0, "lo": None, "hi": None, "members": [],
                "trimmed": {}}
    med = statistics.median(live.values())
    trimmed = {n: v - med for n, v in live.items()
               if abs(v - med) > CONSENSUS_MAX_DEV}
    keep = [v for n, v in live.items() if n not in trimmed]
    return {"px": statistics.median(keep), "n": len(keep),
            "lo": min(keep), "hi": max(keep),
            "members": sorted(n for n in live if n not in trimmed),
            "trimmed": trimmed}


def age_txt(a):
    """Age with the unit that reads best: ms, s, then h.

    Hours rather than minutes past 3600 s on purpose: beyond that the number
    only has to say the feed is dead, and 5,400s scans worse than 1.5h.
    """
    if a is None:
        return "-"
    if a < 1:
        return f"{a * 1000:,.0f}ms"
    if a < 10:
        return f"{a:,.1f}s"
    if a < 3600:
        return f"{a:,.0f}s"
    return f"{a / 3600:,.1f}h"


def print_table(levels, ref_name, ref_px, probs):
    cons = consensus(levels)
    print("\n" + "=" * 106)
    print(f" ES FUTURES TRACK  {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC"
          f"   ({now() - T0:,.0f}s uptime)")
    print("=" * 106)
    print("  ES equiv = quote in ES points | dev = quote - reference | age = age of the")
    print("  exchange stamp, ramping ms/s/h ('-' = venue sends none) | fetch ms =")
    print("  upd/min = price CHANGES in the last 60 s, so 0.0 means the quote held, not")
    print(f"  that the feed died | ok/err = messages accepted / errors | S = quote older"
          f" than {TAPE_FRESH_S:g}s, O = trimmed from consensus")
    print(f"  {'venue':<11} {'ES equiv':>10} {'dev pts':>9} {'age':>8} {'fetch ms':>9}"
          f" {'upd/min':>8} {'ok':>4} {'err':>4} {'':>2}  note")
    for name in LEVEL:
        r = levels[name]
        es, dev, age, lat = r["es"], r["dev"], r["age"], r["lat"]
        note = r["note"]
        if name == "KALSHI" and es is not None and src("KALSHI")["price"] is not None \
                and ANCHOR.get("kal"):
            note = f"mark {src('KALSHI')['price']:.4f} x{ANCHOR['kal']:,.0f}"
        mark = "*" if name == ref_name else " "
        fl = "S" if (age is not None and age > TAPE_FRESH_S) else \
             ("O" if name in cons["trimmed"] else "")
        print(f" {mark}{name:<10} {('-' if es is None else f'{es:,.2f}'):>10} "
              f"{('-' if dev is None else f'{dev:+.2f}'):>9} "
              f"{age_txt(age):>8} "
              f"{('-' if lat is None else f'{lat:,.0f}'):>9} "
              f"{upd_per_min(name):>8.1f} {r['ok']:>4} {r['err']:>4} {fl:>2}  "
              f"{note[:34]}")
    if ref_name is None:
        print("  * reference = none (no level venue reporting yet)")
    else:
        ar = levels[ref_name]["age"]
        why = (f"rank {REF_RANK.index(ref_name) + 1} of {len(REF_RANK)} in REF_RANK, live"
               if ref_name in REF_RANK and ranked_ref(levels)[0] == ref_name else
               f"freshest venue within {CONSENSUS_MAX_DEV:g} pts of consensus"
               if (ar is not None and ar <= TAPE_FRESH_S
                   and ref_name in cons["members"])
               else "newest quote, nothing fresh agrees on a consensus" if ar is not None
               else "freshest exchange stamp (venue sends none to compare)")
        print(f"  * reference = {ref_name} {ref_px:,.2f}"
              + (f"  ({why}, {age_txt(ar)} old)" if ar is not None else f"  ({why})"))

    # Every venue lifted into ES points is a vote on the same number, so the
    # cross-venue median says what 'now' is without trusting one feed. The CME
    # tape is printed against it either way: TV is the authoritative source but
    # 600 s behind, which is why it only anchors inside TAPE_FRESH_S.
    if cons["px"] is not None:
        print(f"  = consensus = median of {cons['n']} live rows  ES {cons['px']:,.2f}"
              f"   range {cons['lo']:,.2f}..{cons['hi']:,.2f}")
        if ref_px is not None:
            print(f"    reference  {ref_name:<11} {ref_px:,.2f} "
                  f"{ref_px - cons['px']:+.2f} vs consensus")
        for tape in ES_TAPE:
            r = levels.get(tape)
            if r is None or r["es"] is None:
                continue
            a = r["age"]
            tag = ("fresh, anchors" if a is not None and a <= TAPE_FRESH_S else
                   f"stale {age_txt(a)}, not used" if a is not None else "no venue stamp")
            print(f"    CME tape   {tape:<11} {r['es']:,.2f} "
                  f"{r['es'] - cons['px']:+.2f} vs consensus   ({tag})")
        if cons["trimmed"]:
            bits = [f"{n} {d:+.1f}" for n, d in
                    sorted(cons["trimmed"].items(), key=lambda x: -abs(x[1]))]
            line = ""
            for i, b in enumerate(bits):
                if len(line) + len(b) > 74:
                    line += f", +{len(bits) - i} more"
                    break
                line += (", " if line else "") + b
            print(f"    trimmed {len(bits)} off-median: {line}")

    print(f"\n  {'venue':<11} {'p(Up)':>7} {'fair':>7} {'err prob':>9} {'err pts':>8}"
          f" {'spread':>7} {'age':>7} {'upd/min':>8}  note")
    for name in PROB:
        p, fp, err, err_pts, age, spread, ok, errn, note = probs[name]
        print(f"   {name:<10} {('-' if p is None else f'{p:.3f}'):>7} "
              f"{('-' if fp is None else f'{fp:.3f}'):>7} "
              f"{('-' if err is None else f'{err:+.3f}'):>9} "
              f"{('-' if err_pts is None else f'{err_pts:+.1f}'):>8} "
              f"{('-' if spread is None else f'{spread:.2f}'):>7} "
              f"{age_txt(age):>7} "
              f"{upd_per_min(name):>8.1f} {ok:>4} {errn:>4}  {note[:30]}")

    if ref_name and any(src(n)["samples"] for n in LEVEL + PROB):
        print(f"\n  vs {ref_name} (reference)\n"
              f"    {'venue':<16}{'xfer s':>8}{'resid pts':>11}{'n':>5}")
        for name in LEVEL + PROB:
            if name == ref_name:
                continue
            xf = xfer_s(name)
            if name in PROB:
                err_pts = probs[name][3]
                print(f"    {name:<16}{('-' if xf is None else f'{xf:.2f}'):>8}"
                      f"{('-' if err_pts is None else f'{err_pts:+.1f}'):>11}{'-':>5}")
            else:
                _lag, n, resid = best_lag(ref_name, name)
                print(f"    {name:<16}{('-' if xf is None else f'{xf:.2f}'):>8}"
                      f"{('-' if resid is None else f'{resid:.2f}'):>11}{n:>5}")
        print("    (xfer = venue stamp -> receipt, the feed's own cost to us, blank when")
        print("     the stamp itself is stale; resid = price error at best overlap shift)")


def snapshot(levels, ref_name, ref_px, probs):
    cons = consensus(levels)
    rec = {"t": now(), "utc": datetime.now(timezone.utc).isoformat(),
           "es": ref_px, "ref": ref_name, "anchor_kal": ANCHOR["kal"],
           "anchors": {k: (None if v is None else round(v, 6))
                       for k, v in ANCHOR.items()},
           "anchor_how": dict(ANCHOR_HOW),
           "consensus": {"px": cons["px"], "n": cons["n"],
                         "trimmed": {k: round(v, 2)
                                     for k, v in cons["trimmed"].items()}},
           "sources": {}}
    for name in LEVEL + PROB:
        st = src(name)
        rec["sources"][name] = {
            "price": st["price"], "exch_ts": st["exch_ts"], "recv_ts": st["recv_ts"],
            "age_s": round(now() - st["exch_ts"], 2) if st["exch_ts"] else None,
            "lat_ms": round(st["lat_ms"], 1) if st["lat_ms"] else None,
            "ok": st["ok"], "err": st["err"], "err_msg": st["last_err"],
            "note": st["note"],
            **{k: v for k, v in st["extra"].items() if k != "up_token"},
        }
    rec["levels"] = {n: (None if levels[n]["es"] is None else round(levels[n]["es"], 2))
                     for n in LEVEL}
    rec["dev"] = {n: (None if levels[n]["dev"] is None else round(levels[n]["dev"], 2))
                  for n in LEVEL}
    rec["probs"] = {n: {"p": probs[n][0], "fair": probs[n][1],
                        "err_pts": (None if probs[n][3] is None else round(probs[n][3], 1))}
                    for n in PROB}
    return rec


# ----------------------------------------------------------------------- main
def start_feeds(interval=1.5, spy=True, iopen=True, pperp=True,
                txyz=True, tv=True, poly=True, brokers=True):
    """Start every feed thread and return the list.

    Shared by main() and dashboard.py so the console table and the UI always
    watch the same venues; the flags map one-to-one onto the --no-* switches.
    """
    threads = [KalshiFeed(interval)]
    if spy:
        resolve_pools()
        log("pool rpc: " + ", ".join(
            f"{sp['name']} {'keyed' if sp['rpc'] == 'alchemy' else 'public'}"
            for sp in POOLS))
        threads += [SpySocketFeed(sp) for sp in WS_SPY]
        threads.append(SpyRestFeed(interval))
        threads.append(DexFeed(max(2.0, interval * 2)))
        threads += [PoolFeed(sp) for sp in POOLS]
    if iopen:
        threads.append(ImpliedOpenFeed())
    if pperp:
        threads.append(PolyPerpFeed())
    if txyz:
        threads.append(TradeXyzFeed())
    if tv:
        threads.append(TradingViewFeed())
    if poly:
        threads.append(PolyFeed())
    if brokers:
        threads += [CapitalFeed(), EightcapFeed(), PrimeXbtFeed(),
                    B2PrimeFeed(), TradeNationFeed()]
    for t in threads:
        t.start()
    log("feeds started: " + ", ".join(t.name for t in threads))
    return threads


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=1.5, help="poll s for REST venues without their own REST_EVERY cadence")
    ap.add_argument("--seconds", type=float, default=0, help="0 = until Ctrl-C")
    ap.add_argument("--table-every", type=float, default=5.0)
    ap.add_argument("--no-iopen", action="store_true", help="skip impliedopen API")
    ap.add_argument("--no-pperp", action="store_true", help="skip Polymarket perps")
    ap.add_argument("--no-txyz", action="store_true", help="skip trade[XYZ] SP500 perp")
    ap.add_argument("--no-tv", action="store_true")
    ap.add_argument("--no-poly", action="store_true")
    ap.add_argument("--no-spy", action="store_true",
                    help="skip the SPY-complex sockets + REST quotes")
    ap.add_argument("--no-brokers", action="store_true",
                    help="skip the direct broker CFD feeds (Capital.com, Eightcap, PrimeXBT, B2PRIME, Trade Nation)")
    ap.add_argument("--ticks", action="store_true",
                    help="log every price change to data/ticks/<UTC day>.jsonl")
    args = ap.parse_args()
    if args.ticks:
        TICKS["dir"] = os.path.join(DATA, "ticks")
        os.makedirs(TICKS["dir"], exist_ok=True)

    os.makedirs(DATA, exist_ok=True)
    bootstrap_reference()

    start_feeds(args.interval, spy=not args.no_spy,
                iopen=not args.no_iopen, pperp=not args.no_pperp,
                txyz=not args.no_txyz,
                tv=not args.no_tv, poly=not args.no_poly,
                brokers=not args.no_brokers)
    deadline = T0 + args.seconds if args.seconds else None
    last_table = 0.0
    try:
        while not STOP.is_set():
            if deadline and now() >= deadline:
                break
            try:
                levels, ref_name, ref_px = level_view()
                probs = prob_view(ref_px)
                if now() - last_table >= args.table_every:
                    print_table(levels, ref_name, ref_px, probs)
                    last_table = now()
                with open(HIST, "a") as f:
                    f.write(json.dumps(snapshot(levels, ref_name, ref_px, probs)) + "\n")
            except Exception as e:      # a long capture must outlive one bad tick
                log(f"snapshot failed: {e!r}")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        STOP.set()
        time.sleep(0.3)
        with LOCK:
            if TICKS["fh"]:
                TICKS["fh"].close()
                TICKS["fh"] = None
        levels, ref_name, ref_px = level_view()
        probs = prob_view(ref_px)
        print_table(levels, ref_name, ref_px, probs)
        print(f"\n wrote {HIST}\n")


if __name__ == "__main__":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    main()
