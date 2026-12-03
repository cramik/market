#!/usr/bin/env python3
"""
spx_tracker.py -- Grab, normalize, compare implied S&P 500 level across:

  1. Yahoo Finance  ^SPX   (cash index, official close)
  2. Yahoo Finance  SPY    (ETF proxy -> cash-implied via prev-close ratio)
  3. Yahoo Finance  ES=F   (E-mini futures -> cash-implied via carry-neutral scaling)
  4. Kalshi         KXUS500PERP perp (MerQube US Large Cap index scale, anchored)
  5. Polymarket     "SPX Up or Down" binary (probability -> expected close model)
  6. ImpliedOpen    implied open service (RSC payload)

Every poll is logged to data/history.jsonl for error/rate/speed tracking over time.

Run:  python spx_tracker.py [--polls 1] [--interval 10]
"""
import argparse, json, math, os, re, ssl, statistics, sys, time
import urllib.request, urllib.error, urllib.parse
from datetime import datetime, timezone

DATA_DIR = "data"
LIVE_MAX_AGE = 600.0  # quote age considered 'live' (s); older = stale closing print

POLY_SLUG = "spx-up-or-down-on-november-2-2026"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126 Safari/537.36"}
CTX = ssl.create_default_context()

STATE = {}  # source -> metrics state


def now():
    return time.time()


def epoch_of(s):
    if s is None:
        return None
    return s / 1000.0 if s > 1e11 else float(s)


# ---------------------------------------------------------------- fetch layer
def http_get(url, headers=None, timeout=15):
    t0 = now()
    req = urllib.request.Request(url, headers={**UA, **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
            body = r.read()
        return body, (now() - t0) * 1000.0, None
    except Exception as e:
        return None, (now() - t0) * 1000.0, repr(e)


def yahoo_chart(symbol):
    body, ms, err = http_get(
        f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}"
        "?interval=1m&range=1d")
    if err:
        return None, ms, err
    m = json.loads(body)["chart"]["result"][0]["meta"]
    return {
        "symbol": symbol,
        "last": m.get("regularMarketPrice"),
        "prev_close": m.get("chartPreviousClose"),
        "ts": epoch_of(m.get("regularMarketTime")),
    }, ms, None


def fetch_yahoo_spx():
    return yahoo_chart("^SPX")


def fetch_yahoo_spy():
    return yahoo_chart("SPY")


def fetch_yahoo_es():
    return yahoo_chart("ES=F")


def fetch_kalshi():
    body, ms, err = http_get(
        "https://external-api.kalshi.com/trade-api/v2/margin/markets/KXUS500PERP")
    if err:
        return None, ms, err
    m = json.loads(body)["market"]
    return {
        "mark": float(m["price"]),
        "bid": float(m["bid"]),
        "ask": float(m["ask"]),
        "ref": float(m["reference_price"]["price"]),
        "ref_ts": epoch_of(m["reference_price"]["ts_ms"]),
        "ts": epoch_of(m["settlement_mark_price"]["ts_ms"]),
        "contract_size": float(m["contract_size"]),
        "lever": m["leverage_estimate"],
        "funding_oi_info": m["open_interest"],
    }, ms, None


def fetch_polymarket():
    body, ms, err = http_get(
        f"https://gamma-api.polymarket.com/events?slug={POLY_SLUG}")
    if err:
        return None, ms, err
    ev = json.loads(body)[0]
    mk = ev["markets"][0]
    prices = mk.get("outcomePrices") or []
    if isinstance(prices, str):  # gamma returns this column string-encoded
        prices = json.loads(prices)
    p_up = float(prices[0]) if prices else None
    return {
        "p_up": p_up,
        "best_bid": float(mk.get("bestBid")),
        "best_ask": float(mk.get("bestAsk")),
        "last": float(mk.get("lastTradePrice") or 0) or p_up,
        "end": mk.get("endDate"),
    }, ms, None


def fetch_impliedopen():
    # page is RSC-streamed: ask for the flight payload directly
    body, ms, err = http_get(
        "https://impliedopen.com/instrument/s-and-p-500", headers={"RSC": "1"})
    if err:
        return None, ms, err
    text = body.decode("utf-8", "replace")
    def num(key):
        m = re.search(rf'"{key}":([0-9.]+)', text)
        return float(m.group(1)) if m else None
    return {
        "implied_open": num("implied_open"),
        "futures_price": num("futures_price"),
        "spot_price": num("spot_price"),
    }, ms, None


# ---------------------------------------------------------------- chart vol
def realized_daily_vol(path_rel, bars_needed=300):
    """Annualize-free: std of 1m log-returns x sqrt(bars/day)."""
    try:
        j = json.load(open(path_rel))
        r = j["chart"]["result"][0]
        closes = r.get("indicators", {}).get("quote", [{}])[0].get("close", [])
        closes = [c for c in closes if c]
        rets = [math.log(closes[i] / closes[i - 1])
                for i in range(1, min(len(closes), bars_needed))]
        if len(rets) < 30:
            return None
        return statistics.stdev(rets) * math.sqrt(390.0)
    except Exception:
        return None


# ---------------------------------------------------------------- state/metrics
def st_src(name):
    if name not in STATE:
        STATE[name] = {"ok": 0, "err": 0, "last_err": None, "lat_ms": None, "ts": None}
    return STATE[name]


def metrics_from(source):
    s = st_src(source)
    total = s["ok"] + s["err"]
    return {
        "requests": total,
        "success_rate": round(s["ok"] / total, 3) if total else None,
        "error_rate": round(s["err"] / total, 3) if total else None,
        "last_latency_ms": round(s["lat_ms"], 1) if s["lat_ms"] else None,
        "last_error": s["last_err"],
        "quote_age_s": round(now() - s["ts"], 1) if s["ts"] else None,
    }


def update_state(source, ok, ms=None, err=None, ts=None):
    s = st_src(source)
    s["lat_ms"] = ms
    if ok:
        s["ok"] += 1
        s["ts"] = ts if ts else now()
    else:
        s["err"] += 1
        s["last_err"] = str(err)


# ---------------------------------------------------------------- polls
def poll_all(ratio_spx_spy, sigma, spx_close, live_max_age=600.0):
    """Returns normalized observations. spx_close = official Oct-19 cash close (basis
    for overnight carry-scaling and Polymarket resolution reference)."""
    obs, kalshi_raw, poly_raw, io_raw = [], None, None, None

    for name, fn in (("YH-SPX", fetch_yahoo_spx), ("YH-SPY", fetch_yahoo_spy),
                     ("YH-ES", fetch_yahoo_es)):
        data, ms, err = fn()
        update_state(name, data is not None and data.get("last") is not None, ms, err)
        if not data or not data.get("last"):
            continue
        self_age = (now() - data["ts"]) if data["ts"] else 9e9
        is_live = self_age < live_max_age
        stale_note = " (closed print)" if not is_live else ""
        if name == "YH-SPX":
            obs.append(("YH-SPX", data["last"], data["ts"],
                        f"official cash index{stale_note}"))
        elif name == "YH-SPY":
            implied = data["last"] * ratio_spx_spy
            obs.append(("YH-SPY", implied, data["ts"],
                        f"SPY {data['last']:.2f} x prev-close ratio {ratio_spx_spy:.4f}{stale_note}"))
        else:  # ES
            if data.get("prev_close"):
                implied = spx_close * (data["last"] / data["prev_close"])
                obs.append(("K-ES-implied", implied, data["ts"],
                            f"ES {data['last']:.1f} vs prev close {data['prev_close']:.1f} "
                            f"x close basis {spx_close:.2f}"))

    K = fetch_kalshi()
    update_state("KALSHI", K is not None and bool(K[0]), K[1], K[2])
    if K and K[0]:
        kalshi_raw = K[0]
        kalshi_raw["_fetch_ms"] = K[1]

    P = fetch_polymarket()
    update_state("POLY", P is not None and bool(P[0]), P[1], P[2])
    if P and P[0]:
        poly_raw = P[0]
        poly_raw["_fetch_ms"] = P[1]

    IO = fetch_impliedopen()
    update_state("IMPLIEDOPEN", IO is not None and bool(IO[0]), IO[1], IO[2])
    if IO and IO[0]:
        io_raw = IO[0]
        io_raw["_fetch_ms"] = IO[1]
        if io_raw["implied_open"]:
            obs.append(("IMPLIED-OPEN", io_raw["implied_open"], now(),
                        f"futures {io_raw['futures_price']}, spot closed {io_raw['spot_price']}"))

    return obs, kalshi_raw, poly_raw, io_raw


def consensus(implieds):
    """implieds: list of (name, value). Robust weighted midpoint."""
    if not implieds:
        return None, None, []
    vals = sorted(v for _, v in implieds)
    med = statistics.median(vals)
    mad = statistics.median([abs(v - med) for v in vals]) or max(3.0, med * 1e-4)
    kept = [(n, v) for n, v in implieds if abs(v - med) <= 3.0 * mad]
    rejected = [(n, v) for n, v in implieds if abs(v - med) > 3.0 * mad]
    if kept:
        cons = statistics.mean([v for _, v in kept])
    else:
        cons = med
    spread = statistics.stdev([v for _, v in kept]) if len(kept) > 1 else 0.0
    return cons, spread, rejected


def fmt(v):
    return f"{v:,.2f}" if v else "-"


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--polls", type=int, default=1)
    ap.add_argument("--interval", type=float, default=10)
    args = ap.parse_args()

    os.makedirs(DATA_DIR, exist_ok=True)

    # Baseline: SPX prev close + SPX:SPY prev-close ratio
    spx, _, err = yahoo_chart("^SPX")
    if err or not spx or not spx["prev_close"]:
        sys.exit(f"fatal: cannot get SPX baseline ({err or 'no data'})")
    prev_close = spx["prev_close"]
    spx_close = spx["last"]
    spy, _, _ = yahoo_chart("SPY")
    ratio = (spx["prev_close"] / spy["prev_close"]) if (spy and spy.get("prev_close")) else None
    if not ratio:
        ratio = 10.0  # fallback ratio; flagged below

    if not os.path.exists("data/spx.json"):
        body, _, _ = http_get(
            "https://query1.finance.yahoo.com/v8/finance/chart/%5ESPX?interval=1m&range=1d")
        if body:
            open("data/spx.json", "wb").write(body)
    sigma = realized_daily_vol(os.path.join(DATA_DIR, "spx.json")) or 0.01

    print(f"daily sigma estimate: {sigma:.4f}   prior SPX close: {prev_close:,.2f}   "
          f"latest cash close: {spx_close:,.2f}   SPX:SPY prev ratio: {ratio:.4f}")
    print("-" * 100)

    kalshi_k = None  # anchor: mark -> cash-scale conversion set on 1st live obs
    for i in range(args.polls):
        if i:
            time.sleep(args.interval)
        t0 = now()
        obs, kal, poly, io = poll_all(ratio, sigma, spx_close, LIVE_MAX_AGE)

        print(f"\n== poll {i + 1} @ {datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}")

        # Kalshi -> implied cash: anchor on first poll using ES/IO consensus (~live)
        if kal:
            live_approx = None
            for n, v, *_ in obs:
                if n in ("K-ES-implied", "IMPLIED-OPEN"):
                    live_approx = v if live_approx is None else (live_approx + v) / 2
            if kalshi_k is None and live_approx:
                kalshi_k = kal["mark"] / live_approx
            if kalshi_k:
                implied = kal["mark"] / kalshi_k
                obs.append(("KALSHI-perp", implied, kal["ts"],
                            f"mark {kal['mark']:.4f} / anchor {kalshi_k:.5f} (MerQube scale, lev x{kal['lever']})"))

        # Polymarket -> probability + model-implied close vs Oct-19 resolution base
        if poly and poly["p_up"]:
            p = poly["p_up"]
            exp_move = sigma * statistics.NormalDist().inv_cdf(p)
            implied_close = spx_close * (1 + exp_move)
            obs.append(("POLY-E[close]", implied_close, now(),
                        f"p(Up)={p:.2f} [{poly['best_bid']:.2f}/{poly['best_ask']:.2f}] "
                        f"x sigma {sigma:.3f} -> E[move] {exp_move * 100:+.2f}%"))

        # consensus among "+"non-stale quotes: stale prints (SPX/SPY closing levels)
        # anchor the display but must NOT define 'now'
        core = [(n, v) for n, v, ts, _ in obs
                if ts is not None and (now() - ts) < LIVE_MAX_AGE and n != "POLY-E[close]"]
        cons, spread, rej = consensus(core)
        stale_anchor = statistics.median([v for n, v, ts, _ in obs
                                          if ts is not None and (now() - ts) >= LIVE_MAX_AGE]) if any(
            (now() - ts) >= LIVE_MAX_AGE for n, v, ts, _ in obs) else None

        print(f"  {'source':<13} {'implied SPX':>12} {'vs consensus':>13}  note")
        for n, v, ts, note in obs:
            dev = (v - cons) if (cons is not None) else 0.0
            flag = "  [outlier]" if cons is not None and abs(dev) > max(10.0, 3 * spread) else ""
            age = f"age {now() - ts:,.0f}s" if ts else ""
            print(f"  {n:<13} {fmt(v):>12} {dev:>+13.1f}  {note} {age}{flag}")

        if cons:
            print(f"  -> consensus (live sources, = current most reliable estimate): {cons:,.2f}"
                  + (f"  (+/- {spread:.1f} pts, outliers: {rej})" if rej else f"  (+/- {spread:.1f} pts)"))
        if stale_anchor:
            print(f"  -> stale-quote anchor (close prints): {stale_anchor:,.2f}"
                  f"  | consensus gap: {cons - stale_anchor:+.1f} pts"
                  f"  ({(cons / stale_anchor - 1) * 100:+.3f}%)")

        # per-source metrics
        print(f"  {'source':<13} {'reqs':>5} {'ok%':>6} {'err%':>6} {'latency ms':>11} {'quote age s':>12}")
        for name in ("YH-SPX", "YH-SPY", "YH-ES", "KALSHI", "POLY", "IMPLIEDOPEN"):
            m = metrics_from(name)
            print(f"  {name:<13} {m['requests'] or 0:>5} "
                  f"{(m['success_rate'] or 0) * 100:>5.0f}% {(m['error_rate'] or 0) * 100:>5.0f}% "
                  f"{str(m['last_latency_ms']):>11} {str(m['quote_age_s']):>12}")
            if m["last_error"]:
                print(f"      last error: {m['last_error']}")

        # history log (jsonl) for error/rate/speed tracking over time
        rec = {
            "t": now(), "utc": datetime.now(timezone.utc).isoformat(),
            "poll_ms": round((now() - t0) * 1000, 1),
            "consensus": cons, "spread": spread,
            "sources": {n: metrics_from(n) for n in STATE},
            "obs": [(n, round(v, 4)) for n, v in core],
            "kalshi_raw": None if not kal else {k: v for k, v in kal.items() if not k.startswith("_")},
        }
        with open(os.path.join(DATA_DIR, "history.jsonl"), "a") as f:
            f.write(json.dumps(rec) + "\n")


if __name__ == "__main__":
    main()
