#!/usr/bin/env python3
"""
backtest.py -- Historical backtest: which source called the open best, and which
tracks ^SPX best during the cash session?

Data fetched & cached under data/backtest/:
  - Yahoo 1m bars: ^SPX, SPY, ES=F      (Oct 13 00:00 UTC -> now)
  - Kalshi KXUS500PERP 1m candlesticks  (launch Oct 6    -> now, chunked <=5000)
  - Polymarket daily 'SPX up or down' CLOB snapshot ~open time per day

Outputs a leaderboard printed to stdout + data/backtest.json.
"""
import json, math, os, statistics, time, urllib.request
from datetime import datetime, timezone, timedelta
from bisect import bisect_left

import spx_tracker as T

BT = "data/backtest"
UTC = timezone.utc

# ---------------------------------------------------------------- helpers
def carts_cache(name, data):
    os.makedirs(BT, exist_ok=True)
    fn = os.path.join(BT, name)
    if not os.path.exists(fn):
        with open(fn, "w") as f:
            json.dump(data, f)
    return json.load(open(fn))


def fetch_yahoo(sym, p1, p2):
    body, ms, err = T.http_get(
        f"https://query1.finance.yahoo.com/v8/finance/chart/"
        f"{urllib.request.quote(sym)}?interval=1m&period1={p1}&period2={p2}")
    if err:
        raise SystemExit(f"yahoo {sym}: {err}")
    r = json.loads(body)["chart"]["result"][0]
    q = r["indicators"]["quote"][0]
    return {"ts": r["timestamp"], "open": q["open"], "close": q["close"],
            "meta_prev_close": r["meta"].get("chartPreviousClose"),
            "meta_last": r["meta"].get("regularMarketPrice")}


def fetch_poly_clob(tokid, t0, t1, fidelity=1):
    body, ms, err = T.http_get(
        f"https://clob.polymarket.com/prices-history?market={tokid}"
        f"&startTs={t0}&endTs={t1}&fidelity={fidelity}")
    if err:
        return None
    return json.loads(body).get("history") or []


def fetch_kalshi_ticker(sym="KXUS500PERP"):
    body, _, err = T.http_get(
        f"https://external-api.kalshi.com/trade-api/v2/margin/markets/{sym}")
    if err:
        raise SystemExit(f"kalshi: {err}")
    m = json.loads(body)["market"]
    created = datetime(2026, 10, 6, tzinfo=UTC).timestamp()
    out, chunk_start, now_ms = [], int(created), int(time.time())
    while chunk_start < now_ms:
        chunk_end = min(chunk_start + 3 * 86400, now_ms)  # ~4.3 days < 5000 1m bars
        url = (f"https://external-api.kalshi.com/trade-api/v2/margin/markets/{sym}"
               f"/candlesticks?start_ts={chunk_start}&end_ts={chunk_end}"
               f"&period_interval=1")
        body, _, err = T.http_get(url)
        if err:
            print(f"  kalshi chunk {chunk_start}-{chunk_end} ERR {err[:80]}")
        else:
            cs = json.loads(body).get("candlesticks", [])
            out += cs
            print(f"  candles [{chunk_start}..{chunk_end}): {len(cs)} bars")
        chunk_start = chunk_end
    return out


def bars_by_day(arr, key="ts"):
    """dict: date(UTC) -> sorted [(ts, open, close), ...]"""
    days = {}
    for i, tm in enumerate(arr["ts"]):
        op, cl = arr["open"][i], arr["close"][i]
        if cl is None or op is None:
            continue
        d = datetime.fromtimestamp(tm, UTC).date()
        days.setdefault(str(d), []).append((tm, op, cl))
    for d in days:
        days[d].sort()
    return days


def last_bar_before_break(day_bars, h_break=21):
    """Last bar with UTC hour < h_break (17:00 ET session break)."""
    prev = None
    for tm, op, cl in day_bars:
        if datetime.fromtimestamp(tm, UTC).hour >= h_break:
            break
        prev = (tm, op, cl)
    return prev


def first_bar_at_open(day_bars):
    for tm, op, cl in day_bars:
        d = datetime.fromtimestamp(tm, UTC)
        if d.hour == 13 and d.minute >= 30:
            return (tm, op, cl)
    return None


def close_print(day_bars):
    """Official-ish close: last bar in session (<= 20:00 UTC)."""
    prev = None
    for tm, op, cl in day_bars:
        if datetime.fromtimestamp(tm, UTC).hour >= 21:
            break
        prev = (tm, op, cl)
    return prev


# ---------------------------------------------------------------- main
def main():
    p1 = int(datetime(2026, 10, 13, tzinfo=UTC).timestamp())
    p2 = int(time.time())

    print("fetching Yahoo 1m bars ...")
    spx = carts_cache("spx_1m.json", fetch_yahoo("^SPX", p1, p2))
    spy = carts_cache("spy_1m.json", fetch_yahoo("SPY", p1, p2))
    es = carts_cache("es_1m.json", fetch_yahoo("ES=F", p1, p2))

    print("fetching Kalshi perp 1m candlesticks (chunked) ...")
    kal = carts_cache("kalshi_1m.json", {"candlesticks": fetch_kalshi_ticker()})
    SENT = 1e15  # Kalshi decimal-max sentinel for empty book side
    bad = kept = 0
    ts, op, cl = [], [], []
    for b in kal["candlesticks"]:
        bid = b["bid"]["close"]; ask = b["ask"]["close"]
        if bid is None or ask is None:
            bad += 1
            continue
        bid, ask = float(bid), float(ask)
        if bid <= 0 or bid > SENT or ask > SENT or ask <= 0:
            bad += 1
            continue
        mid = (bid + ask) / 2
        if not (10.0 < mid < 20.0):  # healthy band for US500 scale (~13.5)
            bad += 1
            continue
        try:
            obid = float(b["bid"]["open"]); oask = float(b["ask"]["open"])
            omid = (obid + oask) / 2 if 0 < obid < SENT and 0 < oask < SENT else mid
            if not (10.0 < omid < 20.0):
                omid = mid
        except (TypeError, ValueError):
            omid = mid
        ts.append(b["end_period_ts"]); op.append(omid); cl.append(mid)
        kept += 1
    kal = {"ts": ts, "open": op, "close": cl}
    print(f"  candles kept {kept}, dropped {bad} (no-book / pre-launch gaps)")

    days_spx, days_spy, days_es = bars_by_day(spx), bars_by_day(spy), bars_by_day(es)
    days_kal = bars_by_day(kal)

    # ---- Open accuracy per day ------------------------------------------
    trade_days = sorted(d for d in days_spx
                        if datetime.fromtimestamp(days_spx[d][0][0], UTC).date()
                        >= datetime(2026, 10, 14).date())
    out = {"days": {}}
    print(f"\n=== OPEN ACCURACY (implied level vs actual ^SPX auction open) ===")
    print(f"  {'day':<11}{'actual':>10} {'ES-implied':>18} {'SPY-implied':>18}"
          f" {'KALSHI-implied':>18}")
    hits = {"ES-implied": 0, "SPY-implied": 0, "KALSHI-implied": 0, "CONSENSUS": 0}
    errs = {"ES-implied": [], "SPY-implied": [], "KALSHI-implied": [], "CONSENSUS": []}
    for d in trade_days:
        d0 = datetime.strptime(d, "%Y-%m-%d")
        prev_key = None
        for back in range(1, 5):  # skip weekends going back up to 4 days
            cand = (d0 - timedelta(days=back)).strftime("%Y-%m-%d")
            if cand in days_spx:
                prev_key = cand
                break
        if prev_key is None:
            print(f"  {d}  no previous trading day in data, skipping")
            continue
        prev_close = close_print(days_spx[prev_key])[2]
        act = first_bar_at_open(days_spx[d])
        if not act:
            continue
        actual = act[1]

        preds = {}
        ref_es = last_bar_before_break(days_es[prev_key])
        ref_spy = close_print(days_spy[prev_key])
        ref_kal = last_bar_before_break(days_kal.get(prev_key, []))
        es_open = first_bar_at_open(days_es[d])
        spy_open = first_bar_at_open(days_spy[d])
        kal_open = first_bar_at_open(days_kal.get(d, []))
        if ref_es and es_open:
            preds["ES-implied"] = prev_close * es_open[1] / ref_es[2]
        if ref_spy and spy_open:
            preds["SPY-implied"] = prev_close * spy_open[1] / ref_spy[2]
        if ref_kal and kal_open:
            preds["KALSHI-implied"] = prev_close * kal_open[1] / ref_kal[2]
        if preds:
            live = {k: v for k, v in preds.items()}
            cons = statistics.median(live.values())
            preds["CONSENSUS"] = cons
        row = {k: {"implied": round(v, 2), "err_pts": round(v - actual, 2),
                   "err_bps": round((v - actual) / actual * 1e4, 1),
                   "dir_hit": (1 if v > prev_close else -1) == (1 if actual > prev_close else -1)}
               for k, v in preds.items()}
        out["days"][d] = {"actual_open": actual, "prev_close": prev_close,
                          "preds": row, "dirs_actual": 1 if actual > prev_close else -1}
        line = f"  {d:<11}{actual:>10,.2f}"
        for k in ("ES-implied", "SPY-implied", "KALSHI-implied"):
            r = row.get(k)
            line += (f"  {r['implied']:>10,.2f}({r['err_pts']:+.1f}){'' if r['dir_hit'] else '!'}"
                     if r else " " * 18)
            if r:
                errs[k].append(abs(r["err_pts"]))
                hits[k] += r["dir_hit"]
        print(line)
        if "CONSENSUS" in row:
            errs["CONSENSUS"].append(abs(row["CONSENSUS"]["err_pts"]))
            hits["CONSENSUS"] += row["CONSENSUS"]["dir_hit"]

    print(f"\n  open-error stats (pts):")
    for k in ("ES-implied", "SPY-implied", "KALSHI-implied", "CONSENSUS"):
        if errs[k]:
            print(f"  {k:<15} MAE {statistics.mean(errs[k]):>5.2f}  "
                  f"max {max(errs[k]):>5.2f}  dir hits {hits[k]}/{len(errs[k])}")

    # ---- Intraday tracking vs ^SPX ------------------------------------
    print(f"\n=== INTRADAY TRACKING (~9:30-16:00 cash session, 1m bars) ===")
    print(f"  {'day':<11}{'ES-imp':>17}  {'SPY-imp':>17}  {'KALSHI':>17}   (corr | MAE pts)")
    track = {}
    for d in trade_days:
        sess_es, sess_spy, sess_kal = {}, {}, {}

        ref_es = last_bar_before_break(days_es[date_shift(d)])
        ref_spy = close_print(days_spy[date_shift(d)])
        ref_kal = last_bar_before_break(days_kal.get(date_shift(d), []))
        if not (ref_es and ref_spy):
            continue
        for tm, op, cl in days_es[d]:
            if datetime.fromtimestamp(tm, UTC).hour == 13 and \
               datetime.fromtimestamp(tm, UTC).minute >= 30 or \
               datetime.fromtimestamp(tm, UTC).hour > 13:
                if datetime.fromtimestamp(tm, UTC).hour < 21:
                    sess_es[tm] = cl / ref_es[2]
        for tm, op, cl in days_spy[d]:
            dtm = datetime.fromtimestamp(tm, UTC)
            if (dtm.hour == 13 and dtm.minute >= 30) or dtm.hour > 13:
                if dtm.hour < 21:
                    sess_spy[tm] = cl / ref_spy[2]
        if days_kal.get(d) and ref_kal:
            for tm, op, cl in days_kal[d]:
                dtm = datetime.fromtimestamp(tm, UTC)
                if ((dtm.hour == 13 and dtm.minute >= 30) or dtm.hour > 13) and dtm.hour < 21:
                    sess_kal[tm] = cl / ref_kal[2]

        spx_t = {tm: cl for tm, op, cl in days_spx[d]
                 if (datetime.fromtimestamp(tm, UTC).hour == 13 and
                     datetime.fromtimestamp(tm, UTC).minute >= 30) or
                    datetime.fromtimestamp(tm, UTC).hour > 13}
        spx_t = {tm: cl for tm, cl in spx_t.items()
                 if datetime.fromtimestamp(tm, UTC).hour < 21}
        prev_c = (out["days"].get(d) or {}).get("prev_close")
        ro = {}
        for name, s in (("ES-imp", sess_es), ("SPY-imp", sess_spy), ("KALSHI", sess_kal)):
            common = sorted(set(spx_t) & set(s))
            if len(common) < 100:
                continue
            a = [spx_t[t] for t in common]
            b = [s[t] for t in common]
            r_sp = [math.log(a[i] / a[i - 1]) for i in range(1, len(a))]
            r_x = [math.log(b[i] / b[i - 1]) for i in range(1, len(b))]
            corr = statistics.correlation(r_sp, r_x)
            a0, b0 = a[0], b[0]
            mae_bps = statistics.mean(  # relative-move error vs session open
                abs((a[i] / a0 - 1.0) - (b[i] / b0 - 1.0)) * 1e4 for i in range(len(a)))
            mae_pts = (mae_bps / 1e4) * prev_c if prev_c else None
            ro[name] = {"corr": round(corr, 3), "mae_bps": round(mae_bps, 1),
                        "mae_pts": round(mae_pts, 2) if mae_pts else None}
            track.setdefault(name, []).append((corr, mae_bps))
        c_es, c_spy, c_k = (ro.get("ES-imp"), ro.get("SPY-imp"), ro.get("KALSHI"))

        def cell(x):
            if not x:
                return f"{'n/a':>16}"
            return f"{x['corr']:>7.3f}{x['mae_pts'] or 0:>7.1f}p"

        print(f"  {d:<11} {cell(c_es)}  {cell(c_spy)}  {cell(c_k)}")
    track_out = {}
    for name, v in track.items():
        track_out[name] = {"mean_corr": round(statistics.mean(x[0] for x in v), 3),
                           "mean_mae_bps": round(statistics.mean(x[1] for x in v), 2)}
    print(f"\n  mean over days: {json.dumps(track_out)}")

    # ---- Polymarket direction backtest ---------------------------------
    print(f"\n=== POLYMARKET: p(Up) at ~9:31 ET open time vs actual day direction ===")
    poly_hits, poly_n = 0, 0
    poly_cal = []
    for d in trade_days:
        dO = datetime.strptime(d, "%Y-%m-%d")
        slug = "spx-up-or-down-on-" + dO.strftime("%B-%d-%Y").lower()
        body, ms, err = T.http_get(f"https://gamma-api.polymarket.com/events?slug={slug}")
        if err or not body or body.startswith(b"[]"):
            print(f"  {d}  event not found: {slug}")
            continue
        m = json.loads(body)[0]["markets"][0]
        prices = m.get("outcomePrices")
        if isinstance(prices, str):
            prices = json.loads(prices)
        p_up_final = float(prices[0])
        tok = str(json.loads(m["clobTokenIds"])[0])
        t0 = days_spx[d][0][0] - 300
        h = fetch_poly_clob(tok, t0, days_spx[d][-1][0])
        if not h:
            print(f"  {d}  no clob history")
            continue
        at_open = next((pt["p"] for pt in sorted(h, key=lambda x: x["t"])
                        if pt["t"] >= t0 + 60), None)  # first print after 13:31 UTC
        ds = out["days"].get(d) or {}
        dir_actual = ds.get("dirs_actual")
        dir_pred = 1 if (at_open or 0.5) > 0.5 else -1
        hitr = dir_pred == dir_actual
        poly_hits += hitr
        poly_n += 1
        poly_cal.append(at_open)
        print(f"  {d}  p(open)={at_open:.2f}  final={p_up_final:.0f}  "
              f"pred {'UP' if dir_pred > 0 else 'DOWN'}  actual "
              f"{'UP' if dir_actual > 0 else 'DOWN'}  {'HIT' if hitr else 'MISS'}")
    if poly_n:
        print(f"  Polymarket open-time direction: {poly_hits}/{poly_n} hits "
              f"({100 * poly_hits / poly_n:.0f}%)")

    out["intraday"] = track_out
    out["poly_direction"] = {"hits": poly_hits, "n": poly_n}
    with open(os.path.join(BT, "backtest.json"), "w") as f:
        json.dump(out, f, indent=1)


def date_shift(d):
    """Previous trading day's key (handles the Fri->Mon hop by 3-day scan)."""
    dt = datetime.strptime(d, "%Y-%m-%d")
    for k in (1, 2, 3, 4):
        cand = (dt - timedelta(days=k)).strftime("%Y-%m-%d")
        if cand.startswith(("2026-10-")):
            wd = datetime.strptime(cand, "%Y-%m-%d").weekday()
            if wd < 5:
                return cand
    return None


if __name__ == "__main__":
    main()
