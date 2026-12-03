#!/usr/bin/env python3
"""
backtest_deep.py -- Widened backtest via yfinance:
  - ^SPX / SPY / ES=F : ~60d of 5m bars (yfinance, validated + auto-fetched)
  - Polymarket        : daily "SPX Up or Down on <date>" markets, p(Up) snapshot
                        around open time via CLOB prices-history (series exists
                        at least back to July 2026)
  - Kalshi perp       : capped at its own launch (Oct 6) -- not widened.

Outputs printed leaderboard + data/backtest/backtest_deep.json
Run:  python backtest_deep.py [--days 60] [--skip-poly]
"""
import argparse, json, math, os, statistics, time
from datetime import datetime, timedelta, timezone

import yfinance as yf
import spx_tracker as T
from backtest import bars_by_day, close_print, first_bar_at_open, last_bar_before_break

UTC = timezone.utc
BT = "data/backtest"


def fetch_yf(sym, period, interval):
    df = yf.download(sym, period=period, interval=interval,
                     progress=False, auto_adjust=True, threads=False)
    if df is None or df.empty:
        raise SystemExit(f"no data for {sym} {period}/{interval}")
    idx = [int(t.timestamp()) for t in df.index]  # version-proof epoch seconds
    if df.columns.nlevels > 1:  # (field, ticker) MultiIndex -> keep field level
        df = df.droplevel(1, axis=1)
    return {"ts": [int(t) for t in idx],
            "open": [float(x) for x in df["Open"].to_numpy().ravel()],
            "close": [float(x) for x in df["Close"].to_numpy().ravel()]}


def poly_probe(slug):
    body, ms, err = T.http_get(
        f"https://gamma-api.polymarket.com/events?slug={slug}")
    if err or not body or body.startswith(b"[]"):
        return None
    ev = json.loads(body)[0]
    m = ev["markets"][0]
    prices = m.get("outcomePrices")
    if isinstance(prices, str):
        prices = json.loads(prices)
    tok = None
    if m.get("clobTokenIds"):
        try:
            tok = str(json.loads(m["clobTokenIds"])[0])
        except Exception:
            tok = None
    return {"p_final": float(prices[0]), "token": tok}


def poly_open_prob(tok, t0):
    body, ms, err = T.http_get(
        f"https://clob.polymarket.com/prices-history?market={tok}"
        f"&startTs={t0 - 600}&endTs={t0 + 6 * 3600}&fidelity=1")
    if err:
        return None
    h = sorted(json.loads(body).get("history") or [], key=lambda x: x["t"])
    return next((pt["p"] for pt in h if pt["t"] >= t0 + 60), None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--skip-poly", action="store_true")
    args = ap.parse_args()

    os.makedirs(BT, exist_ok=True)
    print(f"fetching ~{args.days}d of 5m bars via yfinance ...")
    spx = fetch_yf("^SPX", f"{args.days}d", "5m")
    spy = fetch_yf("SPY", f"{args.days}d", "5m")
    es = fetch_yf("ES=F", f"{args.days}d", "5m")
    days_spx, days_spy, days_es = bars_by_day(spx), bars_by_day(spy), bars_by_day(es)
    trade_days = sorted(d for d in days_spx if first_bar_at_open(days_spx[d]))
    print(f"  sessions found: {len(trade_days)}  ({trade_days[0]} .. {trade_days[-1]})")

    def prev_key(d):
        d0 = datetime.strptime(d, "%Y-%m-%d")
        for back in range(1, 6):
            cand = (d0 - timedelta(days=back)).strftime("%Y-%m-%d")
            if cand in days_spx:
                return cand
        return None

    # ---------------- open accuracy, 5m bars ------------------------------
    print(f"\n=== OPEN ACCURACY (5m resolution, {len(trade_days)} sessions) ===")
    errs = {"ES-implied": [], "SPY-implied": [], "CONSENSUS": []}
    hits = {"ES-implied": 0, "SPY-implied": 0, "CONSENSUS": 0}
    n_hit = {"ES-implied": 0, "SPY-implied": 0, "CONSENSUS": 0}
    rows_days = {}
    for d in trade_days:
        pk = prev_key(d)
        if not pk:
            continue
        prev_close = close_print(days_spx[pk])[2]
        act = first_bar_at_open(days_spx[d])
        ref_es = last_bar_before_break(days_es.get(pk, []))
        ref_spy = close_print(days_spy.get(pk, []))
        es_open = first_bar_at_open(days_es.get(d, []))
        spy_open = first_bar_at_open(days_spy.get(d, []))
        preds = {}
        if ref_es and es_open:
            preds["ES-implied"] = prev_close * es_open[1] / ref_es[2]
        if ref_spy and spy_open:
            preds["SPY-implied"] = prev_close * spy_open[1] / ref_spy[2]
        if not preds:
            continue
        actual = act[1]
        dir_actual = 1 if actual > prev_close else -1
        cons = statistics.median(preds.values())
        row = {}
        for k, v in {**preds, "CONSENSUS": cons}.items():
            e = v - actual
            hit_dir = (1 if v > prev_close else -1) == dir_actual
            row[k] = {"implied": round(v, 2), "err_pts": round(e, 2),
                      "dir_hit": hit_dir}
            if k in errs:
                errs[k].append(abs(e))
        rows_days[d] = {"actual_open": actual, "prev_close": prev_close,
                        "dir_actual": dir_actual, "preds": row}
    print(f"\n=== OPEN ACCURACY (5m resolution) ===")
    n_cover = {k: sum(1 for d in rows_days if k in rows_days[d]["preds"])
               for k in ("ES-implied", "SPY-implied", "CONSENSUS")}
    es_h = sum(1 for d in rows_days if rows_days[d]["preds"].get("ES-implied", {}).get("dir_hit"))
    sp_h = sum(1 for d in rows_days if rows_days[d]["preds"].get("SPY-implied", {}).get("dir_hit"))
    co_h = sum(1 for d in rows_days if rows_days[d]["preds"].get("CONSENSUS", {}).get("dir_hit"))
    cand = ("ES-implied", "SPY-implied", "CONSENSUS")
    print(f"  {'n days':<16}", "  ".join(f"{n_cover[k]:>14}" for k in cand))
    print(f"  {'open MAE pts':<16}", "  ".join(
        (f"{statistics.mean(errs[k]):>14.2f}" if errs[k] else f"{'n/a':>14}") for k in cand))
    print(f"  {'dir hit rate':<16}", "  ".join(
        f"{100 * {'ES-implied': es_h, 'SPY-implied': sp_h, 'CONSENSUS': co_h}[k] / n_cover[k]:>13.0f}%"
        for k in cand))
    print(f"  {'worst err pts':<16}", "  ".join(
        (f"{max(errs[k]):>14.2f}" if errs[k] else f"{'n/a':>14}") for k in cand))

    worst = sorted(rows_days.items(),
                   key=lambda kv: abs(kv[1]["preds"].get("CONSENSUS", {}).get("err_pts", 0)),
                   reverse=True)[:5]
    print("  worst consensus days:")
    for d, r in worst:
        c = r["preds"]["CONSENSUS"]
        e = r["preds"].get("ES-implied", {}).get("err_pts")
        s = r["preds"].get("SPY-implied", {}).get("err_pts")
        fmt = lambda x, sign="": f"{sign}{x:+7.2f}" if x is not None else f"{sign}{'n/a':>7}"
        print(f"    {d}  open {r['actual_open']:>9,.2f}  cons {c['err_pts']:+7.2f}"
              f"  ES {fmt(e)}  SPY {fmt(s)}")

    # ---------------- intraday tracking, 5m bars --------------------------
    print(f"\n=== INTRADAY TRACKING (5m returns vs ^SPX, cash hours) ===")
    track = {"ES-imp": [], "SPY-imp": []}
    for d in trade_days:
        pk = prev_key(d)
        if not pk:
            continue
        ref_es = last_bar_before_break(days_es.get(pk, []))
        ref_spy = close_print(days_spy.get(pk, []))
        spx_sess = {tm: cl for tm, op, cl in days_spx[d]
                    if datetime.fromtimestamp(tm, UTC).hour >= 13
                    and datetime.fromtimestamp(tm, UTC).hour < 21
                    and not (datetime.fromtimestamp(tm, UTC).hour == 13
                             and datetime.fromtimestamp(tm, UTC).minute < 30)}
        rows = {}
        for name, ref, dt_ in (("ES-imp", ref_es, days_es.get(d)),
                               ("SPY-imp", ref_spy, days_spy.get(d))):
            if not (ref and dt_):
                continue
            sess = {tm: cl / ref[2] for tm, op, cl in dt_
                    if datetime.fromtimestamp(tm, UTC).hour >= 13
                    and datetime.fromtimestamp(tm, UTC).hour < 21
                    and not (datetime.fromtimestamp(tm, UTC).hour == 13
                             and datetime.fromtimestamp(tm, UTC).minute < 30)}
            common = sorted(set(spx_sess) & set(sess))
            if len(common) < 60:  # 5m session has at most 78 bars
                continue
            a = [spx_sess[t] for t in common]
            b = [sess[t] for t in common]
            ra = [math.log(a[i] / a[i - 1]) for i in range(1, len(a))]
            rb = [math.log(b[i] / b[i - 1]) for i in range(1, len(b))]
            corr = statistics.correlation(ra, rb)
            a0, b0 = a[0], b[0]
            mae_bps = statistics.mean(
                abs((a[i] / a0 - 1) - (b[i] / b0 - 1)) * 1e4 for i in range(len(a)))
            rows[name] = (corr, mae_bps)
            track[name].append((corr, mae_bps))
        if rows:
            es_r = rows.get("ES-imp")
            sp_r = rows.get("SPY-imp")
            def cell(x):
                return f"{'n/a':>16}" if not x else f"{x[0]:>7.3f}{x[1] * 0.0076907:>7.2f}p"
            print(f"  {d}  {cell(es_r)}  {cell(sp_r)}")
    for name, v in track.items():
        if not v:
            print(f"  {name}: no sessions sampled")
            continue
        print(f"  {name}: mean corr {statistics.mean(x[0] for x in v):.3f}  "
              f"mean MAE {statistics.mean(x[1] for x in v):.2f} bps  n={len(v)}")

    # ---------------- Polymarket direction, daily series ------------------
    if not args.skip_poly:
        print(f"\n=== POLYMARKET per-day direction (p(Up) at open vs day direction) ===")
        ph, pn, p_miss = 0, 0, []
        up_p, down_p = [], []
        for d in trade_days:
            d0 = datetime.strptime(d, "%Y-%m-%d")
            slug = "spx-up-or-down-on-" + d0.strftime("%B-%d-%Y").lower()
            ev = poly_probe(slug)
            if not ev:
                continue
            r = rows_days.get(d)
            dir_actual = r["dir_actual"] if r else None
            if dir_actual is None:
                continue
            if not (ev["token"] and ev["p_final"] in (0.0, 1.0)):
                continue
            t0 = days_spx[d][0][0]
            p_open = poly_open_prob(ev["token"], t0)
            if p_open is None:
                continue
            dir_pred = 1 if p_open > 0.5 else -1
            hit = dir_pred == dir_actual
            ph += hit
            pn += 1
            (up_p if dir_actual > 0 else down_p).append(p_open)
            p_miss.append((d, p_open, hit, dir_actual))
            print(f"  {d}  p(open)={p_open:.2f}  {'HIT' if hit else 'MISS'}"
                  f"  (actual {'UP' if dir_actual > 0 else 'DOWN'})")
        if pn:
            print(f"  => {ph}/{pn} hits ({100 * ph / pn:.0f}%)")
            if up_p:
                print(f"     mean p when actual UP:   {statistics.mean(up_p):.2f} (n={len(up_p)})")
            if down_p:
                print(f"     mean p when actual DOWN: {statistics.mean(down_p):.2f} (n={len(down_p)})")

    out = {"n_sessions": len(rows_days), "open": {d: rows_days[d] for d in rows_days}}
    with open(os.path.join(BT, "backtest_deep.json"), "w") as f:
        json.dump(out, f, indent=1)


if __name__ == "__main__":
    main()
