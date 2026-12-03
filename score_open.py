#!/usr/bin/env python3
"""
score_open.py -- Answers three questions empirically once cash SPX prints exist:

  1. Open accuracy : score every source's last pre-open implied level + direction
                     against the actual Oct-20 auction open print of ^SPX.
  2. Tracking      : after open, sample all sources every 10s and rank each
                     normalized channel by how close its implied level rides ^SPX.
  3. Reuses fetchers from spx_tracker.py; writes data/open_scores.json and
     data/track_scores.json.

Run:  python score_open.py                # waits for open, scores, tracks 20 min
      python score_open.py --track-minutes 30 --no-wait   # score immediately
"""
import argparse, json, os, statistics, time
from datetime import datetime, timezone, timedelta

import spx_tracker as T

PRE_OPEN_LABEL = "pre_open"


class ScoreState:
    """Holds the per-run baseline + Kalshi anchor (module-level for reuse)."""
    prev_close = None
    spx_close = None
    ratio = None
    sigma = None
    kalshi_k = None


def spx_actual_open():
    """First 1m bar after the cash open of today's session = auction open print."""
    body, ms, err = T.http_get(
        "https://query1.finance.yahoo.com/v8/finance/chart/%5ESPX?interval=1m&range=1d")
    if err:
        return None, ms, repr(err)
    r = json.loads(body)["chart"]["result"][0]
    for tm, op in zip(r["timestamp"] or [],
                      r["indicators"]["quote"][0].get("open") or []):
        if op is None:
            continue
        d = datetime.fromtimestamp(tm, tz=timezone.utc)
        if d.hour == 13 and d.minute >= 30 and d.date() == datetime.now(timezone.utc).date():
            return {"open": op, "t": tm, "fetch_ms": ms}
    return None, ms, "no fresh-session bar yet"


def wait_until_open():
    while True:
        utc = datetime.now(timezone.utc)
        target = utc.replace(hour=13, minute=30, second=0, microsecond=0)
        if utc >= target + timedelta(minutes=1):
            return
        wait_s = (target - utc).seconds if utc < target else 20
        print(f"[{utc:%H:%M:%S}] cash opens in {wait_s}s - waiting", flush=True)
        time.sleep(min(180, max(10, wait_s)))


def normalize(kal, poly, cons):
    """Add KALSHI-perp and POLY-E[close] observations (requires the Kalshi anchor)."""
    obs = []
    if kal:
        if ScoreState.kalshi_k is None and cons:
            ScoreState.kalshi_k = kal["mark"] / cons
        if ScoreState.kalshi_k:
            obs.append(("KALSHI-perp", kal["mark"] / ScoreState.kalshi_k, kal["ts"],
                        f"mark {kal['mark']:.4f} / anchor {ScoreState.kalshi_k:.6f}"))
    if poly and poly["p_up"]:
        p = poly["p_up"]
        mv = ScoreState.sigma * statistics.NormalDist().inv_cdf(p)
        obs.append(("POLY-E[close]", ScoreState.spx_close * (1 + mv), T.now(),
                    f"p(Up)={p:.2f} [{poly['best_bid']:.2f}/{poly['best_ask']:.2f}] "
                    f"E[move] {mv*100:+.2f}%"))
    return obs


def poll_normalized():
    obs, kal, poly, io = T.poll_all(ScoreState.ratio, ScoreState.sigma,
                                    ScoreState.spx_close, T.LIVE_MAX_AGE)
    cons, spread, _ = T.consensus([(n, v) for n, v, ts, _ in obs
                                   if ts is not None and (T.now() - ts) < T.LIVE_MAX_AGE
                                   and n != "POLY-E[close]"])
    obs += normalize(kal, poly, cons)
    return obs, cons, spread


def score_open():
    act, ms, err = spx_actual_open()
    if not act:
        print("actual open not available yet:", err)
        return None
    actual = act["open"]
    prev = ScoreState.prev_close
    dir_actual = 1 if actual > prev else (-1 if actual < prev else 0)

    # last pre-open consensus record
    try:
        recs = sorted((json.loads(l) for l in
                       open(os.path.join(T.DATA_DIR, "history.jsonl"))),
                      key=lambda r: r["t"])
        pre = next((r for r in reversed(recs) if r.get("label") == PRE_OPEN_LABEL), None)
    except Exception:
        pre = None

    rows = []
    if pre:
        for n, v in pre.get("obs", []):
            rows.append({"name": n, "implied": v, "err_pts": round(v - actual, 2)})
            rows[-1]["err_bps"] = round((v - actual) / actual * 1e4, 1)
    out = {"t": T.now(), "utc": datetime.now(timezone.utc).isoformat(),
           "prev_close": prev, "actual_open": actual,
           "direction_actual": dir_actual, "actual_open_fetch_ms": act["fetch_ms"],
           "scores": sorted(rows, key=lambda r: abs(r["err_pts"]))}
    with open(os.path.join(T.DATA_DIR, "open_scores.json"), "w") as f:
        json.dump(out, f, indent=1)

    print(f"\n=== ACTUAL OPEN: {actual:,.2f} (prev close {prev:,.2f}, "
          f"{'UP' if dir_actual > 0 else 'DOWN' if dir_actual < 0 else 'FLAT'}) ===")
    print(f"  {'source':<14} {'implied':>11} {'err pts':>9} {'err bps':>9}  direction")
    for r in out["scores"]:
        hit = ""
        if r["name"] in ("CONSENSUS", "K-ES-implied", "IMPLIED-OPEN", "KALSHI-perp"):
            d = 1 if r["implied"] > prev else -1
            hit = "HIT " if d == dir_actual else "MISS"
        print(f"  {r['name']:<14} {r['implied']:>11,.2f} {r['err_pts']:>+9.2f} "
              f"{r['err_bps']:>+9.1f}  {hit}")
    print(f"  actual-open fetch latency: {act['fetch_ms']:.0f} ms")
    return out


def track_during_day(minutes=20, step=10):
    """Sample all channels vs ^SPX -> update frequency, latency, error tracking."""
    end = T.now() + minutes * 60
    series = {}
    while T.now() < end:
        obs, cons, spread = poll_normalized()
        for n, v, ts, _ in obs:
            series.setdefault(n, []).append((T.now(), v))
        time.sleep(step)

    st = {n: T.metrics_from(n) for n in
          ("YH-SPX", "YH-SPY", "YH-ES", "KALSHI", "POLY", "IMPLIEDOPEN")}
    upd = {n: len(set(round(v, 4) for _, v in s))
           for n, s in series.items()}
    # distinct implied values sampled / span -> update rate per minute
    span_min = minutes or 1
    out = {"t": T.now(), "utc": datetime.now(timezone.utc).isoformat(),
           "samples": {n: len(s) for n, s in series.items()},
           "distinct_values": upd,
           "updates_per_min": {n: round(c / span_min, 2) for n, c in upd.items()},
           "latency_ms": {k: v["last_latency_ms"] for k, v in st.items()},
           "success_rate": {k: v["success_rate"] for k, v in st.items()},
           "error_rate": {k: v["error_rate"] for k, v in st.items()}}
    with open(os.path.join(T.DATA_DIR, "track_scores.json"), "w") as f:
        json.dump(out, f, indent=1)
    print("\n=== INTRADAY FEED STATS (update rate / speed / errors) ===")
    for n in ("YH-SPX", "YH-SPY", "YH-ES", "KALSHI-perp", "IMPLIED-OPEN", "POLY-E[close]"):
        api = {"KALSHI-perp": "KALSHI", "POLY-E[close]": "POLY",
               "IMPLIED-OPEN": "IMPLIEDOPEN"}.get(n, n)
        v = st[api]
        print(f"  {n:<14} upd/min {out['updates_per_min'].get(n, 0):>5.1f}  "
              f"lat {str(v['last_latency_ms']):>7} ms  "
              f"ok {100 * (v['success_rate'] or 0):>3.0f}%  err {100 * (v['error_rate'] or 0):>3.0f}%")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--track-minutes", type=int, default=20)
    ap.add_argument("--no-wait", action="store_true")
    args = ap.parse_args()

    os.makedirs(T.DATA_DIR, exist_ok=True)
    spx, _, err = T.yahoo_chart("^SPX")
    if err or not spx or not spx["prev_close"]:
        raise SystemExit(f"cannot get SPX baseline: {err}")
    ScoreState.prev_close = spx["prev_close"]
    ScoreState.spx_close = spx["last"]
    spy, _, _ = T.yahoo_chart("SPY")
    ScoreState.ratio = ((spx["prev_close"] / spy["prev_close"])
                        if (spy and spy.get("prev_close")) else 10.0)
    ScoreState.sigma = T.realized_daily_vol(
        os.path.join(T.DATA_DIR, "spx.json")) or 0.01
    print(f"baseline: close {ScoreState.spx_close:,.2f} prev {ScoreState.prev_close:,.2f} "
          f"ratio {ScoreState.ratio:.4f} sigma {ScoreState.sigma:.4f}", flush=True)

    if not args.no_wait:
        wait_until_open()

    # record the pre-open consensus reference
    obs, cons, spread = poll_normalized()
    with open(os.path.join(T.DATA_DIR, "history.jsonl"), "a") as f:
        f.write(json.dumps({"t": T.now(),
                            "utc": datetime.now(timezone.utc).isoformat(),
                            "consensus": cons, "spread": spread,
                            "obs": [(n, round(v, 4)) for n, v, _, _ in obs],
                            "label": PRE_OPEN_LABEL}) + "\n")
    print(f"pre-open consensus: {cons:,.2f} (+/-{spread:.1f})" if cons else "no consensus")

    score_open()
    track_during_day(args.track_minutes)


if __name__ == "__main__":
    main()
