"""Live dashboard for futures_tracker: websocket push + canvas UI.

    python dashboard.py                       -> http://127.0.0.1:8765/
    python dashboard.py --hz 20 --port 9000
    python dashboard.py --seconds 60

Click a tile for the single-quote view (Esc or click again to go back); the
sparkline is built client-side from the pushed ES series, so no extra history
endpoint is needed.

The tracker's feed threads do the work; this process only reads the shared
state and pushes it at --hz. One row per venue per instrument, same LEVEL order
as the console table, so the UI and the table never disagree.

Wire format (one JSON object per push):
    {"t": epoch, "ref": venue, "es": ref ES, "cons": median ES, "n": rows,
     "iobasis": ES - implied cash open, "spxprev": SPX prev close,
     "iosrc": "close" (basis measured at the bell) | "carry" (fair-value model),
     "fields": [names...],            # sent once, so rows can be arrays
     "rows": [[name, es, dev, age, rage, lat, upd, ok, err, flag, quote,
               chg60, chg300, chg_sess, chg_day, note,
               trk, vol, spk, med, xfer, tchg, xchg], ...]}
tchg is when we received the message that last changed this venue's price and
xchg is that message's venue stamp, so a chart can place each tick at its own
time rather than at the push that carried it.
lat is the HTTP fetch time and only REST rows have one; xfer is the measured
venue-stamp -> receipt gap, so a push row reports a real number instead of
'push'. age is the venue's exchange stamp age; rage is seconds since we last received
anything from that venue. rage is the fallback for sources that publish no stamp
at all (SOL mints, DEX aggregates, pools, ARCUS, IMPLIEDOPEN), so freshness and
the speed sort still have a number to use.
trk/vol/spk/med are window statistics over MET_WIN seconds, all in ES points:
RMS distance from the consensus (accuracy), points travelled per minute
(volatility), the biggest single jump and the typical jump (so spk >> med is a
spike rather than a run of small corrections). trk needs consensus history, so
it fills in from the moment a client attaches.
chg* are in ES points (the venue's own quote change scaled by es/quote, which
is the class ratio: ~10 for SPY-ETF rows, ~1.003 for SPX-index perps, ~569 for Kalshi).
chg_day needs a previous close from the venue, so it is null where the feed
does not publish one.
"""
import argparse
import asyncio
import json
import math
import statistics
import sys
import time
from bisect import bisect_right
from collections import deque

import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response
from websockets.asyncio.server import serve

import futures_tracker as ft

PUSH_HZ = 10.0
FIELDS = ["name", "es", "dev", "age", "rage", "lat", "upd", "ok", "err", "flag",
          "quote", "chg60", "chg300", "chg_sess", "chg_day", "note",
          "trk", "vol", "spk", "med", "xfer", "tchg", "xchg"]


# ------------------------------------------------------------------- snapshot
def _before(st, dt):
    """Quote `dt` seconds ago, or None when the window is not covered yet."""
    s = st["samples"]
    if not s:
        return None
    i = bisect_right(s, (ft.now() - dt, float("inf"))) - 1
    return s[i][1] if i >= 0 else None


def _scale(es, quote):
    return (es / quote) if (es is not None and quote) else None


def _chg(st, es, dt):
    q, p0 = st["price"], _before(st, dt)
    k = _scale(es, q)
    return None if (p0 is None or k is None) else round((q - p0) * k, 2)


PREV = {}      # venue -> last previous close seen; socket rows rebuild extras,
               # so the value has to outlive the message that carried it


def _prev_close(name, st):
    for k in ("prev_day", "prev_close", "prev_close_price", "prevDayPx"):
        v = st["extra"].get(k)
        if v:
            PREV[name] = v
            return v
    return PREV.get(name)


def _day(name, st, es):
    q, p = st["price"], _prev_close(name, st)
    k = _scale(es, q)
    return None if (p is None or k is None) else round((q - p) * k, 2)


# ------------------------------------------------------------ window statistics
MET_WIN = 180.0     # seconds of tick history behind trk/vol/spk
MET_EVERY = 2.0     # recompute a venue's statistics at most this often
CONS = []           # (t, consensus ES), kept while a client is attached
MET = {}            # name -> (t_computed, (trk, vol, spk, med))


def _cons_at(t):
    if not CONS:
        return None
    i = bisect_right(CONS, (t, float("inf"))) - 1
    return CONS[i][1] if i >= 0 else CONS[0][1]


def _metrics(name, st, es, t):
    """Accuracy and volatility over MET_WIN, in ES points.

    trk = RMS distance from the consensus (low: this venue agrees with the pack)
    vol = points travelled per minute (high: it is genuinely moving)
    spk = biggest single jump, med = typical jump, so spk >> med is a spike and
          spk ~ med is a run of small corrections.
    """
    k = _scale(es, st.get("price"))
    if k is None:
        return None
    s = st["samples"]
    if len(s) < 3:
        return None
    cut, i = t - MET_WIN, len(s) - 1
    while i > 0 and s[i - 1][0] >= cut:
        i -= 1
    seg = s[i:]
    if len(seg) < 3:
        return None
    # Resample to one point per second (the last print in that second). A venue
    # pushing 20 msgs/s otherwise gets its bid/ask bounce counted twenty times
    # and looks volatile next to a REST quote that publishes once a second.
    grid, last_s = [], None
    for ts, p in seg:
        si = int(ts)
        if si != last_s:
            grid.append((si, p))
            last_s = si
        else:
            grid[-1] = (si, p)
    if len(grid) < 3:
        return None
    if len(grid) > 600:             # keep the walk bounded on long windows
        stride = len(grid) / 600.0
        grid = [grid[int(j * stride)] for j in range(600)] + [grid[-1]]
    seg = grid
    steps, sum_sq, n_trk = [], 0.0, 0
    prev = seg[0][1] * k
    for ts, p in seg:
        v = p * k
        if abs(v - prev) > 1e-9:    # a republished quote is not a move
            steps.append(abs(v - prev))
            prev = v
        c = _cons_at(ts)
        if c is not None:
            d = v - c
            sum_sq += d * d
            n_trk += 1
    span = seg[-1][0] - seg[0][0]
    if span <= 0:
        return None
    return (round(math.sqrt(sum_sq / n_trk), 2) if n_trk else None,
            round(sum(steps) * 60.0 / span, 1),
            round(max(steps), 2) if steps else 0.0,
            round(statistics.median(steps), 2) if steps else 0.0)


def _metrics_cached(name, st, es, t):
    hit = MET.get(name)
    if hit is not None and t - hit[0] < MET_EVERY:
        return hit[1]
    v = _metrics(name, st, es, t)
    if v is None:
        return hit[1] if hit else None
    MET[name] = (t, v)
    return v


def _iopen_basis():
    """(basis, SPX prev close, source) for the implied-open view.

    Preferred: the basis measured at the last cash close (ES settle minus the
    SPX close, ft.refresh_close_anchor), so implied open = SPX close + ES
    change since the settle. Fallback: impliedopen.com's fair-value carry.
    """
    c = ft.CLOSE
    if c["es"] is not None and c["spx"] is not None:
        return round(c["es"] - c["spx"], 2), c["spx"], "close"
    x = ft.src("IMPLIEDOPEN")["extra"]
    io, ch, b = x.get("implied_open"), x.get("implied_change"), x.get("carry_basis")
    prev = round(io - ch, 2) if (io and ch is not None) else None
    return b, prev, ("carry" if b is not None else None)


def payload():
    levels, ref_name, ref_px = ft.level_view()
    cons = ft.consensus(levels)
    t_now = ft.now()
    if cons["px"] is not None:
        CONS.append((t_now, cons["px"]))
        while len(CONS) > 8 and t_now - CONS[0][0] > MET_WIN + 60.0:
            del CONS[0]
    rows = []
    for name in ft.LEVEL:
        r, st = levels[name], ft.src(name)
        age = r["age"]
        # Seconds since this venue last delivered anything. Sources that publish
        # no exchange stamp have no `age`, so this is the only freshness clock
        # they have; the UI marks it with a leading '~'.
        rage = (t_now - st["recv_ts"]) if st["recv_ts"] else None
        flag = "S" if (age is not None and age > ft.TAPE_FRESH_S) else \
               ("O" if name in cons["trimmed"] else "")
        first = st["samples"][0][1] if st["samples"] else None
        k = _scale(r["es"], st["price"])
        m = _metrics_cached(name, st, r["es"], t_now)
        trk, vol, spk, med = m if m else (None, None, None, None)
        rows.append([
            name, r["es"], r["dev"], age, rage, r["lat"], ft.upd_per_min(name),
            r["ok"], r["err"], flag, st["price"],
            _chg(st, r["es"], 60.0), _chg(st, r["es"], 300.0),
            None if (first is None or k is None)
            else round((st["price"] - first) * k, 2),
            _day(name, st, r["es"]), r["note"][:64], trk, vol, spk, med,
            r["xfer"],
            # exact receive time / venue stamp of the last price change, so the
            # overlay can place ticks finer than the push period
            round(st["ticks"][-1][0], 4) if st["ticks"] else None,
            st.get("chg_xts"),
        ])
    iob, spxprev, iosrc = _iopen_basis()
    return {"t": t_now, "ref": ref_name, "es": ref_px, "cons": cons["px"],
            "n": cons["n"], "ytdbase": ft.REF.get("es_ytd_base"),
            "iobasis": iob, "spxprev": spxprev, "iosrc": iosrc,
            "fields": FIELDS, "rows": rows}


# --------------------------------------------------------------------- server
CLIENTS = set()
BROWSER = {}       # conn -> last perf report the page sent (see perfTick)


async def _ws(conn):
    CLIENTS.add(conn)
    try:
        async for raw in conn:          # the only inbound traffic is perf reports
            try:
                p = json.loads(raw).get("perf")
                if isinstance(p, dict):
                    BROWSER[conn] = p
            except (ValueError, AttributeError):
                pass
    except websockets.ConnectionClosed:
        pass
    finally:
        CLIENTS.discard(conn)
        BROWSER.pop(conn, None)


def _http(conn, request):
    path = request.path.split("?")[0]
    if path == "/ws":
        return None                      # let the websocket handshake proceed
    pages = {"/": PAGE, "/index.html": PAGE, "/overlay": OVERLAY}
    if path not in pages:
        return Response(404, "Not Found", Headers(), b"not found")
    return Response(200, "OK",
                    Headers([("Content-Type", "text/html; charset=utf-8"),
                             ("Cache-Control", "no-store")]), pages[path].encode())


STAT = {"build": deque(maxlen=400), "enc": deque(maxlen=400),
        "send": deque(maxlen=400)}


def _pctl(d, q):
    if not d:
        return 0.0
    s = sorted(d)
    return s[min(len(s) - 1, int(len(s) * q))]


async def _pump(hz, stats=False):
    """Push the snapshot at `hz`, timing the three layers that can limit it.

    build = level_view/consensus/row assembly (Python), enc = json.dumps,
    send = handing bytes to the connections (websockets write path; the TCP
    drain and the browser are outside this measurement on purpose).
    """
    period = 1.0 / hz
    t_stat, n_stat, b_stat = ft.now(), 0, 0
    wbuf = 0      # peak bytes queued in any client's socket write buffer
    cpu0 = time.process_time()
    t_next = ft.now()
    while True:
        t0 = ft.now()
        try:
            if CLIENTS:
                p = payload()
                t1 = ft.now()
                msg = json.dumps(p, separators=(",", ":"))
                t2 = ft.now()
                websockets.broadcast(CLIENTS, msg)
                t3 = ft.now()
                STAT["build"].append((t1 - t0) * 1000)
                STAT["enc"].append((t2 - t1) * 1000)
                STAT["send"].append((t3 - t2) * 1000)
                n_stat += 1
                b_stat += len(msg)
                # `send` only times handing bytes over; a browser that reads
                # slowly shows up here instead, as bytes piling up unsent.
                for c in CLIENTS:
                    tr = getattr(c, "transport", None)
                    if tr is not None:
                        wbuf = max(wbuf, tr.get_write_buffer_size())
        except Exception as e:               # a bad tick must not kill the push
            ft.log(f"ui: {e!r}")
        if stats and ft.now() - t_stat >= 5.0:
            el = ft.now() - t_stat
            cpu = (time.process_time() - cpu0) / el * 100.0
            try:
                ft.log(f"push {n_stat / el:.1f}/s x{len(CLIENTS)} client "
                       f"{b_stat / el / 1024:.0f} KB/s | build "
                       f"{_pctl(STAT['build'], .5):.2f}ms p95 "
                       f"{_pctl(STAT['build'], .95):.2f} | json "
                       f"{_pctl(STAT['enc'], .5):.2f}ms p95 "
                       f"{_pctl(STAT['enc'], .95):.2f} | send "
                       f"{_pctl(STAT['send'], .5):.3f}ms | period "
                       + (f"{el / n_stat * 1000:.1f}ms of {period * 1000:.1f}ms"
                          if n_stat else "idle")
                       + f" | wbuf peak {wbuf / 1024:.0f} KB"
                       + f" | cpu {cpu:.0f}% of one core (feeds+ui)")
                for i, p in enumerate(list(BROWSER.values())):
                    ft.log(f"  browser{i}: recv {p.get('push', 0):.1f}/s | age arrive "
                           f"{p.get('arr', 0):.1f}ms max {p.get('arrMax', 0):.1f} | "
                           f"paint {p.get('pnt', 0):.1f}ms max {p.get('pntMax', 0):.1f} | "
                           f"draw {p.get('draw', 0):.2f}ms | {p.get('fps', 0):.0f}fps"
                           + (" | TAB HIDDEN (frames paused)" if p.get("hidden") else ""))
            except Exception as e:            # stats must never kill the feed
                ft.log(f"ui stats: {e!r}")
            t_stat, n_stat, b_stat, wbuf = ft.now(), 0, 0, 0
            cpu0 = time.process_time()
        # deadline scheduling: a plain sleep(1/hz) drifts ~10% slow on Windows,
        # where the timer granularity is ~15.6 ms
        t_next += period
        if t_next < ft.now() - period:      # a whole period behind -> resync
            t_next = ft.now()
        await asyncio.sleep(max(0.0, t_next - ft.now()))


async def _serve(args):
    deadline = ft.T0 + args.seconds if args.seconds else None
    async with serve(_ws, args.host, args.port, process_request=_http,
                     max_size=2 ** 20, ping_interval=20):
        task = asyncio.create_task(_pump(args.hz, args.stats))
        try:
            while not ft.STOP.is_set():
                if deadline and ft.now() >= deadline:
                    break
                await asyncio.sleep(0.2)
        finally:
            task.cancel()
            ft.STOP.set()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--hz", type=float, default=PUSH_HZ, help="pushes per second")
    ap.add_argument("--interval", type=float, default=1.5, help="poll s for REST venues without their own REST_EVERY cadence")
    ap.add_argument("--seconds", type=float, default=0, help="0 = until Ctrl-C")
    ap.add_argument("--stats", action="store_true",
                    help="log push/build/json/send timings every 5 s")
    ap.add_argument("--no-iopen", action="store_true")
    ap.add_argument("--no-pperp", action="store_true")
    ap.add_argument("--no-txyz", action="store_true")
    ap.add_argument("--no-tv", action="store_true")
    ap.add_argument("--no-poly", action="store_true")
    ap.add_argument("--no-spy", action="store_true")
    ap.add_argument("--no-brokers", action="store_true")
    args = ap.parse_args()

    ft.bootstrap_reference()
    ft.refresh_close_anchor(force=True)   # implied-open view: basis at the last bell
    ft.start_feeds(args.interval, spy=not args.no_spy,
                   iopen=not args.no_iopen, pperp=not args.no_pperp,
                   txyz=not args.no_txyz,
                   tv=not args.no_tv, poly=not args.no_poly,
                   brokers=not args.no_brokers)
    print(f"\n  dashboard  http://{args.host}:{args.port}/"
          f"   overlay  http://{args.host}:{args.port}/overlay"
          f"   ws://{args.host}:{args.port}/ws  @ {args.hz:g} Hz\n", flush=True)
    try:
        asyncio.run(_serve(args))
    except KeyboardInterrupt:
        pass
    finally:
        ft.STOP.set()


PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ES track</title>
<style>
  *{box-sizing:border-box}
  html,body{margin:0;background:#0a0d12;color:#e6edf7;
    font:13px/1.35 ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif}
  #top{position:sticky;top:0;z-index:2;display:flex;align-items:flex-end;
    flex-wrap:wrap;gap:16px 28px;padding:11px 16px;background:linear-gradient(#0d1219,#0a0e14);
    border-bottom:1px solid #1b2230}
  .brand{font-weight:700;letter-spacing:.15em;font-size:12px;color:#5f7da3;
    padding-bottom:7px;white-space:nowrap}
  .big span{font:600 27px ui-monospace,Menlo,Consolas,monospace;color:#eaf2ff}
  .kv span{font:600 14px ui-monospace,Menlo,Consolas,monospace;color:#c6d4e6}
  .kv small,.big small{display:block;font-size:9.5px;color:#5f6c7d;
    letter-spacing:.09em;text-transform:uppercase;margin-top:2px}
  #dot{margin-left:auto;width:9px;height:9px;border-radius:50%;
    background:#f26d6d;box-shadow:0 0 9px #f26d6d90;margin-bottom:10px}
  #dot.on{background:#31c48d;box-shadow:0 0 9px #31c48d90}
  #gmb,#smb,#vmb,#inf{cursor:pointer;user-select:none}
  #gmb:hover span,#smb:hover span,#vmb:hover span,#inf:hover span{color:#fff}
  #panel{position:fixed;inset:0;background:#05070add;display:none;overflow:auto;z-index:9}
  #panel.on{display:block}
  #panel .card{max-width:860px;margin:44px auto;padding:24px 26px;border:1px solid #1e2632;
    border-radius:12px;background:#0d1117;color:#c6d4e6;font:12px/1.55 ui-sans-serif,system-ui}
  #panel h2{margin:0 0 6px;font:600 12px ui-sans-serif,system-ui;color:#eaf2ff;
    letter-spacing:.09em;text-transform:uppercase}
  #panel p{margin:0 0 16px;color:#8fa3ba}
  #panel dl{display:grid;grid-template-columns:140px 1fr;gap:7px 16px;margin:0 0 20px}
  #panel dt{font:600 11px ui-monospace,Menlo,Consolas,monospace;color:#9fb0c6}
  #panel dd{margin:0;color:#8fa3ba}
  #panel code{font:11px ui-monospace,Menlo,Consolas,monospace;color:#e0a23a}
  #infx{float:right;cursor:pointer;color:#5f6c7d;
    font:600 13px ui-monospace,Menlo,Consolas,monospace}
  #infx:hover{color:#fff}
  #wrap{padding:0 0 18px}
  canvas{display:block;width:100%}
</style></head>
<body>
<div id="top">
  <div class="brand">ES&nbsp;TRACK</div>
  <div class="big"><span id="cons">—</span><small id="consl">consensus ES</small></div>
  <div class="kv"><span id="ref">—</span><small>reference</small></div>
  <div class="kv"><span id="live">—</span><small>live rows</small></div>
  <div class="kv"><span id="rate">—</span><small>price chg / min</small></div>
  <div class="kv"><span id="clock">—</span><small>utc</small></div>
  <div class="kv"><span id="flags">—</span><small>stale / off</small></div>
  <div class="kv"><span id="perf">—</span><small>push · draw · fps</small></div>
  <div class="kv" id="gmb" title="group by quote bands, venue kind, or no grouping (g)">
    <span id="gm">quote bands</span><small>group mode · g</small></div>
  <div class="kv" id="smb" title="order rows by price, accuracy, volatility, speed, or name (s)">
    <span id="sm">price order</span><small>sort · s</small></div>
  <div class="kv" id="vmb" title="big number: quotes, day percent, year-to-date, or implied cash open (v)">
    <span id="vm">quotes</span><small>view · v</small></div>
  <div class="kv" id="inf" title="what every number on this page means (i)">
    <span>?</span><small>info · i</small></div>
  <a class="kv" href="/overlay" style="text-decoration:none" title="all venues on one % chart">
    <span>&#8599;</span><small>overlay</small></a>
  <div id="dot"></div>
</div>
<div id="wrap"><canvas id="c"></canvas></div>
<div id="panel"><div class="card">
  <span id="infx">close &#10005;</span>
  <h2>What this page is</h2>
  <p>Every venue is normalised into ES (E-mini S&amp;P) points, so each row answers
     \"what does this venue think ES is worth right now\". Every price below is ES points.
     Nothing polls from the browser: the local server pushes a snapshot, the canvas
     redraws.</p>
  <h2>Header</h2>
  <dl>
    <dt>consensus ES</dt><dd>Median of the rows that are fresh enough to vote. A row more than
      2.5 points off the median is trimmed out and counted under \"off\".</dd>
    <dt>reference</dt><dd>The venue that currently defines ES for everything else: the freshest
      fresh row, preferring one that quotes ES itself and one the consensus has not trimmed.</dd>
    <dt>live rows</dt><dd>Rows with an ES price / all rows wired up.</dd>
    <dt>price chg / min</dt><dd>Quote updates per minute summed across every row &mdash; how busy the
      whole book is, not any single venue.</dd>
    <dt>utc</dt><dd>Timestamp of the snapshot being drawn.</dd>
    <dt>stale / off</dt><dd>Left: rows whose exchange timestamp is over 30 s old. Right: rows
      flagged <code>O</code>, sitting past the consensus trim threshold.</dd>
    <dt>push &middot; draw &middot; fps</dt><dd>Snapshots per second arriving from the local server,
      canvas build time in ms, frames painted / display refreshes per second (it
      only repaints when a snapshot arrives), then snapshot age in ms at arrival /
      at paint (browser clock minus the server's stamp; same machine, so a climbing number
      is a queue building between server and screen).</dd>
    <dt>group mode</dt><dd><code>g</code> cycles quote bands (price clusters whose width comes
      from the pack's own dispersion), venue kind, and no grouping (one dense ladder).</dd>
    <dt>sort mode</dt><dd><code>s</code> reorders the rows inside each group: <code>price</code>
      (the ladder, default), <code>accuracy</code> (lowest <code>trk</code> first &mdash; best
      tracking at the top), <code>volatility</code> (highest <code>vol</code> first &mdash;
      busiest at the top), or <code>speed</code> (lowest <code>age</code> first &mdash; the
      freshest venue stamp at the top, so a 600 s delayed tape sinks), or
      <code>alphabetical</code> (name order, so nothing moves as prices drift). Rows
      with no window, or no venue timestamp, sort last.</dd>
    <dt>view mode</dt><dd><code>v</code> switches the big number between the ES price
      (<code>quotes</code>), <code>day %</code>, and <code>ytd %</code>. Day change comes from
      the venue's own previous close; a venue that publishes none shows the pack median
      day move with a <code>~</code>. YTD is that venue's price against the year-start ES
      level, so the same view still exposes a venue that is quoting wrong.
      <code>implied open</code> turns each venue's ES price into the SPX cash open it
      implies: SPX close + (venue ES &minus; ES settle). The CME settle is ES at the
      cash bell (15:59:30&ndash;16:00 ET), so this is ES less the basis measured at the
      close, with no rate or dividend assumption (carry decay since the close is under a
      point a day). Both come from CNBC's quote service. The percent change against the SPX
      close sits beside it (the header adds the points too), and the header shows the consensus converted the same way with the
      basis used. Until CNBC answers it falls back to impliedopen.com's fair-value carry,
      marked <code>carry est</code>; that model assumes no dividends, so it runs a few
      points wide.</dd>
  </dl>
  <h2>Tile</h2>
  <dl>
    <dt>name / age</dt><dd>Venue-instrument, and top right the age of the venue's own exchange
      stamp. It turns amber with an <code>S</code> prefix past 30 s. A leading
      <code>~</code> means the venue publishes no exchange stamp at all, so the number is
      instead the time since we last received anything from it.</dd>
    <dt>big number</dt><dd>ES-equivalent price, with divergence from the consensus in points:
      green inside the pack, amber wide, red outlier.</dd>
    <dt>sparkline</dt><dd>That venue's own ES series since this page loaded.</dd>
    <dt>trk</dt><dd>Accuracy: RMS distance from the consensus over the last 180 s, in points.
      Low means it agrees with the pack. Green under 0.6, amber under 2, red beyond.</dd>
    <dt>vol</dt><dd>Volatility: points travelled per minute over the same window, sampled once
      per second so a chatty socket is not counted more than a slow poller.</dd>
    <dt>spk</dt><dd>Biggest single jump in that window. It only turns red when it dwarfs the
      venue's own typical jump, so a normally jumpy venue does not read as spiking.</dd>
    <dt>bottom row</dt><dd>The venue's raw quote, its updates per minute, and either the HTTP
      round trip in ms or <code>push</code> when the quote arrived on a socket &mdash; there is no
      request to time, only the age above.</dd>
    <dt>warm-up</dt><dd><code>trk</code>/<code>vol</code>/<code>spk</code> need a little history,
      so they fill in shortly after a client connects rather than instantly.</dd>
  </dl>
  <p>Click a tile for the single-quote view, Esc to go back. <code>g</code> groups,
     <code>i</code> reopens this.</p>
</div></div>
<script>
const PAD = 12, TILE_H = 132, TILE_MIN_W = 248, FOCUS_H = 360, BUF = 1200, BUF_DT = 0.1;
const HDR_H = 30, SORT_EVERY = 3;
const c = document.getElementById('c');
const ctx = c.getContext('2d', {alpha: false});
const S = {rows: [], ref: null, es: null, cons: null, n: 0, t: 0, focus: null,
           hover: null, dirty: true, buf: new Map(), rects: [], hz: 10,
           order: [], sortT: 0, mode: 'none', sort: 'price', view: 'quotes',
           packDay: null, ytdbase: null, iobasis: null, spxprev: null, iosrc: null, msgs: 0, bytes: 0, paints: 0, bufT: null,
           frames: 0, drawMs: 0, perfT: 0,
           // snapshot age = browser clock - server stamp (same machine, same
           // clock): at arrival it covers build+json+send+socket+parse; at
           // paint it adds the wait for the next animation frame and the draw
           arrN: 0, arrSum: 0, arrMax: 0, pntN: 0, pntSum: 0, pntMax: 0,
           fresh: false, rep: 0};
let W = 0, H = 0, DPR = 1;

// Three grouping styles, cycled with `g` (or by clicking the header chip):
//   quote  - bands of ES-equivalent price, so everything quoting near the same
//            level sits together no matter which venue it came from. The width
//            comes from the dispersion of the pack (10th-90th percentile, ~5
//            sections across it, rounded to 1/2/5 x 10^n) and is widened only
//            if outliers would push it past MAX_BANDS. Nothing assumes a price
//            level: 7400 today, 8000 next year, a 300-pt dislocated tape all
//            get sensible edges from the same rule.
//   kind   - what the venue actually is (perps, spot tokens, pools, ...).
//   none   - no headings and no bands: one dense ladder, highest ES first, so
//            the whole book fits on one screen.
// Either way the order is recomputed on a timer (SORT_EVERY s), not per push, so
// tiles do not jump under the cursor. Inside a band rows run up the price
// ladder; inside a kind group the widest divergence comes first. `s` overrides
// that within-group order to accuracy (trk, best first), volatility (vol,
// busiest first), speed (age, freshest venue stamp first) or alphabetical (name,
// so tiles stop moving at all), applied on top of whichever grouping is active.
const GROUPS = [
  ['CME tape', ['TV']],
  ['TradingView live', ['TV-US500F', 'TV-US500', 'TV-SPY']],
  ['broker CFDs (direct)', ['CAP-US500', 'EC-SPX500', 'PX-US500', 'B2-SPXUSD',
                            'TN-US500']],
  ['implied / events', ['IMPLIEDOPEN', 'KALSHI']],
  ['S&P 500 perps', ['TRADEXYZ', 'POLY-PERP', 'BG-SP500', 'MX-500', 'MX-500C',
                     'MX-500D1', 'HTX-500', 'OKX-500', 'GATE']],
  ['SPY perps', ['BITGET', 'MEXC', 'HTX', 'DERIBIT', 'GT-SPY', 'OKX-SWAP',
                 'PHEMEX', 'ARCUS']],
  ['SPY spot tokens', ['OKX-XSPY', 'OKX-XSPC', 'BG-RSPY', 'BN-SPYB', 'SPYB-SOL',
                       'SPYx-SOL', 'SPYON-SOL']],
  ['DEX aggregates', ['RH-SPY', 'ETH-SPYON', 'BSC-SPYON', 'BSC-SPYB', 'SPYx-DEX',
                      'SPYB-DEX']],
  ['on-chain pools', ['RH-POOL', 'BSC-POOL']],
];
const GKEY = {};
GROUPS.forEach(g => g[1].forEach(n => { GKEY[n] = g[0]; }));
const MAX_BANDS = 8, BANDS_WANT = 5;
const MODE_LABEL = {quote: 'quote bands', kind: 'venue kind', none: 'no grouping'};
const MODES = ['quote', 'kind', 'none'];
const nextMode = () => MODES[(MODES.indexOf(S.mode) + 1) % MODES.length];
const SORTS = ['price', 'accuracy', 'volatility', 'speed', 'name'];
const SORT_LABEL = {price: 'price order', accuracy: 'accuracy · trk',
                    volatility: 'volatility · vol', speed: 'speed · age',
                    name: 'alphabetical'};
const nextSort = () => SORTS[(SORTS.indexOf(S.sort) + 1) % SORTS.length];
const VIEWS = ['quotes', 'day', 'ytd', 'open'];
const VIEW_LABEL = {quotes: 'quotes', day: 'day %', ytd: 'ytd %', open: 'implied open'};
const nextView = () => VIEWS[(VIEWS.indexOf(S.view) + 1) % VIEWS.length];
const pctTxt = v => v == null ? '—' : (v > 0 ? '+' : '') + v.toFixed(2) + '%';
const nul = (v, d) => v == null ? d : v;
// best tracking first, rows with no window yet last
const accCmp = (a, z) => nul(a.trk, 1e9) - nul(z.trk, 1e9) || a.name.localeCompare(z.name);
// busiest first, silent rows last
const volCmp = (a, z) => nul(z.vol, -1) - nul(a.vol, -1) || a.name.localeCompare(z.name);
// freshest first: venue stamp where there is one, otherwise time since we last
// heard from it, so timestamp-less sources are ranked instead of clumped last
const speedOf = r => r.age != null ? r.age : r.rage != null ? r.rage : 1e9;
const ageCmp = (a, z) => speedOf(a) - speedOf(z) || a.name.localeCompare(z.name);
// fixed name order: tiles stop moving entirely as prices drift
const nameCmp = (a, z) => a.name.localeCompare(z.name);

// 1, 2 or 5 x 10^n rounded up: gives readable edges at any price scale
function niceStep(x) {
  if (!(x > 0) || !isFinite(x)) return 1;
  const e = Math.pow(10, Math.floor(Math.log10(x))), f = x / e;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * e;
}

const fmt = (v, d = 2) => v == null ? '—'
  : v.toLocaleString('en-US', {minimumFractionDigits: d, maximumFractionDigits: d});
const sgn = (v, d = 2) => v == null ? '—' : (v > 0 ? '+' : '') + fmt(v, d);
const qfmt = q => q == null ? '—' : fmt(q, Math.abs(q) >= 1000 ? 2 : Math.abs(q) >= 10 ? 3 : 5);
const clr = v => v == null ? '#6b7889' : v > 0 ? '#31c48d' : v < 0 ? '#f26d6d' : '#8fa3ba';
// accuracy colour: green sits inside the pack, amber is wide, red is an outlier
const trkCol = v => v == null ? '#4a5563'
  : v < 0.6 ? '#31c48d' : v < 2 ? '#e0a23a' : '#f26d6d';
// spike colour: red only when the biggest jump dwarfs the typical one
const spkCol = (v, m) => v == null ? '#4a5563'
  : (v >= 1.5 && v >= 4 * (m || 0)) ? '#f26d6d' : v >= 0.5 ? '#e0a23a' : '#5f6c7d';
const setT = (id, v) => { const e = document.getElementById(id); if (e.textContent !== v) e.textContent = v; };
// venue-stamp age, ramping ms -> s -> h so a 400 ms tick and a dead weekend
// feed both read at a glance (hours, not minutes: past an hour the number only
// has to say "dead"). '~' means the venue sends no stamp, so this is instead
// the time since we last received anything from it.
const ageTxt = r => {
  const t = r.age != null ? r.age : r.rage;
  if (t == null) return '—';
  const pre = r.age != null ? '' : '~';
  if (t < 1) return pre + Math.round(t * 1000) + 'ms';
  if (t < 10) return pre + t.toFixed(1) + 's';
  if (t < 3600) return pre + Math.round(t) + 's';
  return pre + (t / 3600).toFixed(1) + 'h';
};
// latency: REST rows report the HTTP fetch, push rows the measured stamp ->
// receipt gap; 'push' survives only for feeds that send no venue stamp at all
const latTxt = r => r.lat != null ? Math.round(r.lat) + 'ms'
  : r.xfer != null ? Math.round(r.xfer * 1000) + 'ms' : 'push';
// view-mode values. day % from the venue's own previous close; venues that do
// not publish one fall back to the pack median and get a '~'. ytd % is each
// venue's own price against the year-start ES level, so venue error still shows.
function dayPct(r) {
  if (r.es == null || r.chg_day == null) return null;
  const prev = r.es - r.chg_day;
  return prev ? (r.chg_day / prev) * 100 : null;
}
function ytdPct(r) {
  return (r.es != null && S.ytdbase) ? (r.es / S.ytdbase - 1) * 100 : null;
}
// implied cash open = SPX close + (venue ES - ES settle), i.e. the venue's
// ES price less the basis measured at the bell (impliedopen.com's fair-value
// carry only when no close anchor is available), so every row reads as "where
// SPX would open on this venue's tape"
const openOf = es => (es != null && S.iobasis != null) ? es - S.iobasis : null;
const openChg = r => { const o = openOf(r.es);
  return (o != null && S.spxprev) ? o - S.spxprev : null; };
function viewPct(r) {
  const own = S.view === 'day' ? dayPct(r) : ytdPct(r);
  if (own != null) return {v: own, est: false};
  return {v: S.view === 'day' ? S.packDay : null, est: true};
}
function setView(m) {
  if (m === S.view) return;
  S.view = m;
  setT('vm', VIEW_LABEL[m]);
  S.dirty = true;
}

function rr(x, y, w, h, r) {
  ctx.beginPath();
  ctx.moveTo(x + r, y);
  ctx.arcTo(x + w, y, x + w, y + h, r);
  ctx.arcTo(x + w, y + h, x, y + h, r);
  ctx.arcTo(x, y + h, x, y, r);
  ctx.arcTo(x, y, x + w, y, r);
  ctx.closePath();
}

function spark(name, box, color) {
  const b = S.buf.get(name);
  if (!b || b.length < 2) return;
  let lo = Infinity, hi = -Infinity;
  for (let i = 0; i < b.length; i++) { if (b[i] < lo) lo = b[i]; if (b[i] > hi) hi = b[i]; }
  if (hi - lo < 1e-9) { hi += .5; lo -= .5; }
  const pad = (hi - lo) * .12; lo -= pad; hi += pad;
  ctx.beginPath();
  for (let i = 0; i < b.length; i++) {
    const x = box.x + box.w * i / (b.length - 1);
    const y = box.y + box.h - box.h * (b[i] - lo) / (hi - lo);
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  }
  ctx.strokeStyle = color; ctx.lineWidth = 1.4; ctx.lineJoin = 'round';
  ctx.stroke();
}

function drawTile(r, rc) {
  const stale = (r.age != null && r.age > 30)
    || (r.age == null && r.rage != null && r.rage > 60);
  const isRef = r.name === S.ref;
  const hov = S.hover === r.name;
  rr(rc.x, rc.y, rc.w, rc.h, 10);
  ctx.fillStyle = isRef ? '#16202e' : hov ? '#171d28' : '#11151d';
  ctx.fill();
  ctx.strokeStyle = isRef ? '#3f7bbd' : '#1e2632';
  ctx.lineWidth = 1;
  ctx.stroke();

  ctx.textBaseline = 'top'; ctx.textAlign = 'left';
  ctx.font = '600 10.5px ui-sans-serif,system-ui';
  ctx.fillStyle = stale ? '#77828f' : '#9fb0c6';
  ctx.fillText(r.name, rc.x + 11, rc.y + 9);

  ctx.textAlign = 'right';
  ctx.font = '10px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = stale ? '#e0a23a' : '#5f6c7d';
  ctx.fillText((stale ? 'S ' : '') + ageTxt(r), rc.x + rc.w - 11, rc.y + 9);

  ctx.textBaseline = 'alphabetic'; ctx.textAlign = 'left';
  ctx.font = '600 20px ui-monospace,Menlo,Consolas,monospace';
  if (S.view === 'open') {
    const o = openOf(r.es), oc = openChg(r);
    ctx.fillStyle = o == null ? '#4a5563' : stale ? '#c9d3e0' : '#eaf2ff';
    ctx.fillText(fmt(o), rc.x + 11, rc.y + 46);
    if (oc != null) {
      const w = ctx.measureText(fmt(o)).width;
      ctx.font = '600 11px ui-monospace,Menlo,Consolas,monospace';
      ctx.fillStyle = clr(oc);
      ctx.fillText(pctTxt(oc / S.spxprev * 100), rc.x + 11 + w + 7, rc.y + 46);
    }
  } else {
  const vp = S.view === 'quotes' ? null : viewPct(r);
  ctx.fillStyle = S.view === 'quotes'
    ? (r.es == null ? '#4a5563' : stale ? '#c9d3e0' : '#eaf2ff')
    : (vp && vp.v != null ? clr(vp.v) : '#4a5563');
  ctx.fillText(S.view === 'quotes' ? fmt(r.es)
    : (vp && vp.v != null ? (vp.est ? '~' : '') + pctTxt(vp.v) : '—'),
    rc.x + 11, rc.y + 46);
  }

  ctx.textAlign = 'right';
  ctx.font = '600 13px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = clr(r.dev);
  ctx.fillText(sgn(r.dev), rc.x + rc.w - 11, rc.y + 46);
  if (r.flag === 'O') {
    ctx.fillStyle = '#e0a23a';
    ctx.font = '9px ui-sans-serif,system-ui';
    ctx.fillText('off consensus', rc.x + rc.w - 11, rc.y + 34);
  }

  spark(r.name, {x: rc.x + 11, y: rc.y + 58, w: rc.w - 22, h: 30},
        stale ? '#57636f' : clr(r.dev) === '#6b7889' ? '#4da3ff' : clr(r.dev));

  // window statistics: trk = distance from consensus (accuracy), vol = points
  // travelled per minute, spk = biggest single jump over the same window
  mlabel('trk', r.trk == null ? '—' : fmt(r.trk), rc.x + 11, rc.y + 104,
         'left', trkCol(r.trk));
  mlabel('vol', r.vol == null ? '—' : fmt(r.vol, 1), rc.x + rc.w * 0.5, rc.y + 104,
         'left', '#93a6bd');
  mlabel('spk', r.spk == null ? '—' : fmt(r.spk), rc.x + rc.w - 11, rc.y + 104,
         'right', spkCol(r.spk, r.med));

  ctx.textBaseline = 'alphabetic'; ctx.textAlign = 'left';
  ctx.font = '9.5px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = '#64717f';
  ctx.fillText(qfmt(r.quote), rc.x + 11, rc.y + rc.h - 9);
  ctx.textAlign = 'right';
  ctx.fillText((r.upd == null ? '—' : r.upd.toFixed(0)) + '/m · ' + latTxt(r),
               rc.x + rc.w - 11, rc.y + rc.h - 9);
}

function mlabel(label, val, x, y, align, color) {
  ctx.textAlign = align; ctx.textBaseline = 'alphabetic';
  ctx.font = '10px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = color || '#c6d4e6';
  ctx.fillText(val, x, y);
  const w = ctx.measureText(val).width;
  ctx.font = '9px ui-sans-serif,system-ui';
  ctx.fillStyle = '#4a5768';
  ctx.fillText(label, align === 'right' ? x - w - 5 : x + w + 5, y);
}

function kv(label, val, x, y, color) {
  ctx.textAlign = 'left'; ctx.textBaseline = 'top';
  ctx.font = '9.5px ui-sans-serif,system-ui';
  ctx.fillStyle = '#5f6c7d';
  ctx.fillText(label.toUpperCase(), x, y);
  ctx.font = '600 15px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = color || '#dce7f5';
  ctx.fillText(val, x, y + 13);
}

function drawFocus() {
  let r = null;
  for (const x of S.rows) if (x.name === S.focus) { r = x; break; }
  if (!r) { S.focus = null; S.dirty = true; return; }
  const x = PAD, w = W - PAD * 2;
  rr(x, PAD, w, H - PAD * 2, 10);
  ctx.fillStyle = '#11151d'; ctx.fill();
  ctx.strokeStyle = '#1e2632'; ctx.lineWidth = 1; ctx.stroke();

  ctx.textAlign = 'left'; ctx.textBaseline = 'top';
  ctx.font = '600 12px ui-sans-serif,system-ui';
  ctx.fillStyle = '#9fb0c6';
  ctx.fillText(r.name + (r.flag ? '  ·  ' + (r.flag === 'O' ? 'off consensus' : 'stale quote') : ''),
               x + 18, PAD + 16);
  ctx.textAlign = 'right';
  ctx.fillStyle = '#5f6c7d'; ctx.font = '10.5px ui-sans-serif,system-ui';
  ctx.fillText('click anywhere to close', x + w - 18, PAD + 17);

  ctx.textAlign = 'left'; ctx.textBaseline = 'alphabetic';
  ctx.font = '600 46px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = '#eaf2ff';
  ctx.fillText(fmt(r.es), x + 18, PAD + 100);
  const wnum = ctx.measureText(fmt(r.es)).width;
  ctx.font = '600 20px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = clr(r.dev);
  ctx.fillText(sgn(r.dev) + ' pts', x + 30 + wnum, PAD + 100);

  const sb = {x: x + 18, y: PAD + 132, w: w - 36, h: 96};
  ctx.fillStyle = '#0c1017';
  rr(sb.x, sb.y, sb.w, sb.h, 6); ctx.fill();
  spark(r.name, {x: sb.x + 1, y: sb.y + 4, w: sb.w - 2, h: sb.h - 8},
        r.flag ? '#57636f' : '#4da3ff');

  const st = [
    ['venue quote', qfmt(r.quote)],
    ['age', r.age == null ? 'no stamp' : Math.round(r.age) + 's'],
    ['latency', latTxt(r)],
    ['chg/min', (r.upd || 0).toFixed(0)],
    ['1 min', sgn(r.chg60)],
    ['5 min', sgn(r.chg300)],
    ['session', sgn(r.chg_sess)],
    ['day', r.chg_day == null ? 'n/a' : sgn(r.chg_day)],
    ['msgs', r.ok + ' ok / ' + r.err + ' err'],
    ['trk', r.trk == null ? '—' : fmt(r.trk) + ' pts'],
    ['vol', r.vol == null ? '—' : fmt(r.vol, 1) + '/min'],
    ['spike', r.spk == null ? '—' : fmt(r.spk) + ' pts'],
    ['med jump', r.med == null ? '—' : fmt(r.med) + ' pts'],
  ];
  const per = Math.max(96, Math.min(170, (w - 36) / st.length));
  st.forEach(([k, v], i) => kv(k, v, x + 18 + i * per, PAD + 246));

  ctx.textAlign = 'left'; ctx.textBaseline = 'alphabetic';
  ctx.font = '10.5px ui-monospace,Menlo,Consolas,monospace';
  ctx.fillStyle = '#5f6c7d';
  ctx.fillText(r.note.slice(0, Math.floor(w / 6)), x + 18, H - PAD - 22);
}

function flows(byName) {
  const cols = Math.max(2, Math.min(8, Math.floor((W - PAD) / (TILE_MIN_W + PAD))));
  const tw = (W - PAD * (cols + 1)) / cols;
  const items = [];
  let x = PAD, y = PAD, col = 0;
  for (const it of S.order) {
    if (it.h != null) {                 // a group heading always starts a line
      if (col) { y += TILE_H + PAD; x = PAD; col = 0; }
      items.push({head: it.h, cnt: it.cnt, x, y, w: W - PAD * 2});
      y += HDR_H;
    } else {
      items.push({name: it.name, r: byName.get(it.name),
                  x, y, w: tw, h: TILE_H});
      col++;
      if (col === cols) { y += TILE_H + PAD; x = PAD; col = 0; }
      else x += tw + PAD;
    }
  }
  const height = (col ? y + TILE_H : y - PAD) + PAD;
  return {cols, tw, items, height: Math.max(PAD + TILE_H, height)};
}

function drawGroup(it) {
  const label = it.head.toUpperCase() + '   ' + it.cnt;
  ctx.textAlign = 'left'; ctx.textBaseline = 'alphabetic';
  ctx.font = '700 10px ui-sans-serif,system-ui';
  ctx.fillStyle = '#5f7da3';
  ctx.fillText(label, it.x + 2, it.y + 20);
  const w = ctx.measureText(label).width;
  ctx.strokeStyle = '#1b2230'; ctx.lineWidth = 1;
  ctx.beginPath(); ctx.moveTo(it.x + w + 14, it.y + 16);
  ctx.lineTo(it.x + it.w - 2, it.y + 16); ctx.stroke();
}

function draw() {
  const byName = new Map();
  for (const r of S.rows) byName.set(r.name, r);
  const F = flows(byName);
  const need = S.focus ? FOCUS_H : F.height;
  if (Math.abs(need - H) > 0.5) {
    H = need;
    c.width = Math.floor(W * DPR); c.height = Math.floor(H * DPR);
    c.style.height = H + 'px';
  }
  ctx.setTransform(DPR, 0, 0, DPR, 0, 0);
  ctx.fillStyle = '#0a0d12';
  ctx.fillRect(0, 0, W, H);
  if (S.focus) { drawFocus(); return; }
  S.rects = [];
  for (const it of F.items) {
    if (it.head != null) { drawGroup(it); continue; }
    if (!it.r) continue;
    const rc = {x: it.x, y: it.y, w: it.w, h: it.h, name: it.name};
    S.rects.push(rc);
    drawTile(it.r, rc);
  }
}

function resize() {
  const w = document.getElementById('wrap').clientWidth;
  DPR = Math.min(window.devicePixelRatio || 1, 2);
  W = Math.max(320, w);
  H = -1;                      // force re-size inside draw()
  S.dirty = true;
}
addEventListener('resize', resize);

const hit = e => {
  const b = c.getBoundingClientRect();
  const mx = e.clientX - b.left, my = e.clientY - b.top;
  return S.rects.find(t => mx >= t.x && mx <= t.x + t.w && my >= t.y && my <= t.y + t.h);
};
c.addEventListener('mousemove', e => {
  if (S.focus) return;
  const t = hit(e), n = t ? t.name : null;
  if (n !== S.hover) { S.hover = n; S.dirty = true; }
  c.style.cursor = t ? 'pointer' : 'default';
});
c.addEventListener('click', e => {
  if (S.focus) { S.focus = null; S.dirty = true; return; }
  const t = hit(e);
  if (t) { S.focus = t.name; S.dirty = true; }
});
const panel = document.getElementById('panel');
const setInfo = on => panel.classList.toggle('on', on);
const infoOpen = () => panel.classList.contains('on');
document.getElementById('inf').addEventListener('click', () => setInfo(!infoOpen()));
document.getElementById('infx').addEventListener('click', () => setInfo(false));
panel.addEventListener('click', e => { if (e.target === panel) setInfo(false); });
addEventListener('keydown', e => {
  if (e.key === 'Escape') {
    if (infoOpen()) { setInfo(false); return; }
    if (S.focus) { S.focus = null; S.dirty = true; }
    return;
  }
  if (e.key === 'i' || e.key === 'I') setInfo(!infoOpen());
  if (e.key === 'g' || e.key === 'G') setMode(nextMode());
  if (e.key === 's' || e.key === 'S') setSort(nextSort());
  if (e.key === 'v' || e.key === 'V') setView(nextView());
});
document.getElementById('gmb').addEventListener('click', () => setMode(nextMode()));
document.getElementById('smb').addEventListener('click', () => setSort(nextSort()));
document.getElementById('vmb').addEventListener('click', () => setView(nextView()));

function setMode(m) {
  if (m === S.mode) return;
  S.mode = m;
  setT('gm', MODE_LABEL[m]);
  S.order = []; S.sortT = S.t; S.hover = null; S.dirty = true;
  regroup();
}

function regroup() {
  S.order = S.mode === 'kind' ? byKind()
    : S.mode === 'none' ? byFlat() : byQuote();
  if (S.sort !== 'price') S.order = resort(S.order);
}

// Re-sort the members of every group without disturbing the groups themselves:
// walk the flat order, collect the run of names after each heading, sort that
// run. Works the same in all three group modes.
function resort(order) {
  const by = new Map(S.rows.map(r => [r.name, r]));
  const cmp = S.sort === 'accuracy' ? accCmp
    : S.sort === 'volatility' ? volCmp
    : S.sort === 'speed' ? ageCmp : nameCmp;
  const out = [], run = [];
  const flush = () => {
    run.sort((a, z) => cmp(by.get(a.name) || {}, by.get(z.name) || {}));
    for (const it of run) out.push(it);
    run.length = 0;
  };
  for (const it of order) {
    if (it.h != null) { flush(); out.push(it); }
    else run.push(it);
  }
  flush();
  return out;
}

function setSort(m) {
  if (m === S.sort) return;
  S.sort = m;
  setT('sm', SORT_LABEL[m]);
  S.order = []; S.sortT = S.t; S.dirty = true;
  regroup();
}

// No headings at all: one flat ladder, highest ES first, so nothing is spent on
// group titles and every row is a tile. This is the view that fits the whole
// book on one page.
function byFlat() {
  const lvl = r => r.es == null ? -Infinity : r.es;
  return S.rows.slice()
    .sort((a, z) => lvl(z) - lvl(a) || a.name.localeCompare(z.name))
    .map(r => ({name: r.name}));
}

function byKind() {
  const b = new Map();
  for (const g of GROUPS) b.set(g[0], []);
  for (const r of S.rows) {
    const g = GKEY[r.name] || 'other';
    if (!b.has(g)) b.set(g, []);
    b.get(g).push(r);
  }
  const out = [];
  for (const [g, list] of b) {
    if (!list.length) continue;
    list.sort((a, z) => {
      const da = a.dev == null ? -1e9 : Math.abs(a.dev);
      const dz = z.dev == null ? -1e9 : Math.abs(z.dev);
      return dz - da || a.name.localeCompare(z.name);
    });
    out.push({h: g, cnt: list.length});
    for (const r of list) out.push({name: r.name});
  }
  return out;
}

function byQuote() {
  const px = [], rest = [], sorted = [];
  for (const r of S.rows) {
    if (r.es == null) { rest.push(r); continue; }
    px.push([r.es, r]); sorted.push(r.es);
  }
  const out = [];
  if (px.length) {
    sorted.sort((a, z) => a - z);
    const q = f => sorted[Math.min(sorted.length - 1,
                                  Math.max(0, Math.round(f * (sorted.length - 1))))];
    const med = q(.5), core = q(.9) - q(.1);
    // width follows how tightly the pack agrees, not the price level: a 1-pt
    // cluster gets sub-point bands, a 40-pt dislocation gets 10s. The quote
    // fraction fallback covers the one- and two-row cases where core is 0.
    let step = niceStep(Math.max(core / BANDS_WANT, Math.abs(med) * 2e-5, 1e-9));
    for (let g = 0; g < 60 && (sorted[sorted.length - 1] - sorted[0]) / step > MAX_BANDS;
         g++) step = niceStep(step * 2);      // only a far outlier can widen it
    const dec = Math.max(0, Math.min(4, -Math.floor(Math.log10(step))));
    const bands = new Map();
    for (const [p, r] of px) {
      const k = Math.floor(p / step) * step;
      if (!bands.has(k)) bands.set(k, []);
      bands.get(k).push([p, r]);
    }
    for (const k of [...bands.keys()].sort((a, z) => a - z)) {
      const list = bands.get(k);
      list.sort((a, z) => a[0] - z[0] || a[1].name.localeCompare(z[1].name));
      out.push({h: fmt(k, dec) + ' – ' + fmt(k + step, dec), cnt: list.length});
      for (const [, r] of list) out.push({name: r.name});
    }
  }
  if (rest.length) {                    // no price yet: keep them visible, at the end
    rest.sort((a, z) => a.name.localeCompare(z.name));
    out.push({h: 'no quote', cnt: rest.length});
    for (const r of rest) out.push({name: r.name});
  }
  return out;
}

function onMsg(ev) {
  S.msgs++; S.bytes += ev.data.length;
  const m = JSON.parse(ev.data);
  const age = Date.now() / 1000 - m.t;
  S.arrN++; S.arrSum += age; if (age > S.arrMax) S.arrMax = age;
  S.fresh = true;
  S.t = m.t; S.ref = m.ref; S.es = m.es; S.cons = m.cons; S.n = m.n;
  // Sparklines take one point per BUF_DT of snapshot time, not one per push,
  // so their window stays BUF * BUF_DT seconds whatever the push rate; a push
  // inside the current bucket just updates its last point.
  const nb = !(m.t - S.bufT < BUF_DT);
  if (nb) S.bufT = m.t;
  const rows = new Array(m.rows.length);
  for (let i = 0; i < m.rows.length; i++) {
    const a = m.rows[i], o = {};
    for (let j = 0; j < m.fields.length; j++) o[m.fields[j]] = a[j];
    rows[i] = o;
    if (o.es != null) {
      let b = S.buf.get(o.name);
      if (!b) S.buf.set(o.name, b = []);
      if (nb || !b.length) { b.push(o.es); if (b.length > BUF) b.shift(); }
      else b[b.length - 1] = o.es;
    }
  }
  S.rows = rows;
  S.ytdbase = m.ytdbase == null ? null : m.ytdbase;
  if (m.iobasis != null) S.iobasis = m.iobasis;
  if (m.spxprev != null) S.spxprev = m.spxprev;
  if (m.iosrc != null) S.iosrc = m.iosrc;
  const days = rows.map(dayPct).filter(v => v != null).sort((a, z) => a - z);
  S.packDay = days.length ? days[Math.floor(days.length / 2)] : null;
  if (!S.order.length || m.t - S.sortT >= SORT_EVERY) { regroup(); S.sortT = m.t; }
  let live = 0, rate = 0, stale = 0, off = 0;
  for (const r of rows) {
    if (r.es != null) live++;
    rate += r.upd || 0;
    if (r.age != null && r.age > 30) stale++;
    if (r.flag === 'O') off++;
  }
  if (S.view === 'open') {
    const o = openOf(m.cons);
    setT('cons', o == null ? '—' : fmt(o) + (S.spxprev
      ? '  ' + pctTxt((o / S.spxprev - 1) * 100) + '  ' + sgn(o - S.spxprev) : ''));
    setT('consl', 'implied open · cons' + (S.iobasis == null ? ''
      : ' · basis ' + fmt(S.iobasis) + (S.iosrc === 'carry' ? ' carry est' : ' @close')));
  } else {
    setT('cons', m.cons == null ? '—' : fmt(m.cons));
    setT('consl', 'consensus ES');
  }
  setT('ref', (m.ref || '—') + (m.es == null ? '' : '  ' + fmt(m.es)));
  setT('live', live + '/' + rows.length);
  setT('rate', rate.toFixed(0));
  setT('flags', stale + ' / ' + off);
  setT('clock', new Date(m.t * 1000).toISOString().slice(11, 19));
  S.dirty = true;
}

const ms = v => (v * 1000).toFixed(0);
function perfTick(ts) {
  const dt = (ts - S.perfT) / 1000;
  if (dt <= 0) return;
  const arr = S.arrN ? S.arrSum / S.arrN : null, pnt = S.pntN ? S.pntSum / S.pntN : null;
  setT('perf', (S.msgs / dt).toFixed(1) + '/s · ' + (S.bytes / dt / 1024).toFixed(0)
       + ' KB/s · ' + S.drawMs.toFixed(2) + 'ms · ' + (S.paints / dt).toFixed(0) + '/'
       + (S.frames / dt).toFixed(0) + 'fps'
       + (arr == null ? '' : ' · age ' + ms(arr) + '/' + ms(pnt || 0) + 'ms'));
  // every ~5 s hand the browser's view to the server, so --stats shows all
  // three layers in one log line
  if (ts - S.rep >= 5000 && sock && sock.readyState === 1 && arr != null) {
    sock.send(JSON.stringify({perf: {push: S.msgs / dt, fps: S.frames / dt,
      draw: S.drawMs, arr: arr * 1000, arrMax: S.arrMax * 1000,
      pnt: (pnt || 0) * 1000, pntMax: S.pntMax * 1000,
      hidden: document.hidden}}));
    S.rep = ts;
    S.arrMax = 0; S.pntMax = 0;
  }
  S.arrN = S.arrSum = S.pntN = S.pntSum = 0;
  S.msgs = 0; S.bytes = 0; S.frames = 0; S.paints = 0; S.perfT = ts;
}

function frame(ts) {
  if (!S.perfT) S.perfT = ts;
  if (S.dirty) {
    S.dirty = false;
    const t0 = performance.now();
    draw();
    S.paints++;
    S.drawMs = S.drawMs * .85 + (performance.now() - t0) * .15;
    if (S.fresh) {            // only frames that painted a new snapshot
      S.fresh = false;
      const a = Date.now() / 1000 - S.t;
      S.pntN++; S.pntSum += a; if (a > S.pntMax) S.pntMax = a;
    }
  }
  S.frames++;
  if (ts - S.perfT >= 500) perfTick(ts);
  requestAnimationFrame(frame);
}

let sock, retry = 400;
function connect() {
  sock = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://')
                       + location.host + '/ws');
  sock.onopen = () => { retry = 400; document.getElementById('dot').className = 'on'; };
  sock.onmessage = onMsg;
  sock.onclose = () => {
    document.getElementById('dot').className = '';
    setTimeout(connect, retry);
    retry = Math.min(retry * 2, 4000);
  };
  sock.onerror = () => sock.close();
}

setT('gm', MODE_LABEL[S.mode]);
setT('sm', SORT_LABEL[S.sort]);
setT('vm', VIEW_LABEL[S.view]);
resize();
connect();
frame();
</script>
</body></html>
"""


# Alternative view: every venue on one chart as % move from its own first quote
# (or from the start of the visible window). Same /ws feed, built client-side.
OVERLAY = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ES overlay</title>
<style>
  *{box-sizing:border-box}
  html,body{margin:0;height:100%;background:#0a0d12;color:#e6edf7;
    font:13px/1.35 ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif}
  body{display:flex;flex-direction:column}
  #top{display:flex;align-items:flex-end;flex-wrap:wrap;gap:12px 24px;padding:11px 16px;
    background:linear-gradient(#0d1219,#0a0e14);border-bottom:1px solid #1b2230}
  .brand{font-weight:700;letter-spacing:.15em;font-size:12px;color:#5f7da3;
    padding-bottom:7px;white-space:nowrap}
  .kv span{font:600 14px ui-monospace,Menlo,Consolas,monospace;color:#c6d4e6}
  .kv small{display:block;font-size:9.5px;color:#5f6c7d;letter-spacing:.09em;
    text-transform:uppercase;margin-top:2px}
  .btn{cursor:pointer;user-select:none;text-decoration:none}
  .btn:hover span{color:#fff}
  #lv.paused{color:#e0a23a}
  #lv.on{color:#31c48d}
  #dot{margin-left:auto;width:9px;height:9px;border-radius:50%;
    background:#f26d6d;box-shadow:0 0 9px #f26d6d90;margin-bottom:10px}
  #dot.on{background:#31c48d;box-shadow:0 0 9px #31c48d90}
  #main{flex:1;display:flex;min-height:0}
  #wrap{flex:1;position:relative;min-width:0}
  #c{position:absolute;inset:0;width:100%;height:100%;display:block;cursor:crosshair}
  #c.grab{cursor:grabbing}
  #leg{width:290px;overflow-y:auto;border-left:1px solid #1b2230;padding:6px 0;
    font:11px ui-monospace,Menlo,Consolas,monospace}
  .li{display:grid;grid-template-columns:14px 1fr 72px 66px;align-items:center;gap:7px;
    padding:2px 12px;cursor:pointer;user-select:none;white-space:nowrap}
  .li:hover{background:#151b25}
  .li i{height:3px;border-radius:2px}
  .li b{font-weight:500;color:#9fb0c6;overflow:hidden;text-overflow:ellipsis}
  .li em{font-style:normal;text-align:right}
  .li u{text-decoration:none;text-align:right;color:#8fa3ba}
  #lh{cursor:default;position:sticky;top:-6px;background:#0a0d12;z-index:1;
    padding-top:5px;padding-bottom:5px;border-bottom:1px solid #161c26;margin-bottom:3px}
  #lh:hover{background:#0a0d12}
  #lh b,#lh em,#lh u{font:600 9px ui-sans-serif,system-ui;letter-spacing:.08em;
    text-transform:uppercase;color:#5f6c7d}
  #lh u.need{color:#e0a23a}
  .li.off{opacity:.35}
  .li.st b{color:#6b7889}
  .gh{padding:9px 12px 3px;color:#5f7da3;font:700 9.5px ui-sans-serif,system-ui;
    letter-spacing:.09em;text-transform:uppercase;cursor:pointer;user-select:none}
  .gh:hover{color:#9fb7d6}
  .gh.off{opacity:.45}
  #hint{padding:10px 12px;color:#4a5768;font:10px ui-sans-serif,system-ui;line-height:1.55}
  #hint b{color:#6b7c90;font-weight:600}
  @media (max-width:640px){#main{flex-direction:column}#leg{width:auto;height:36%;
    border-left:0;border-top:1px solid #1b2230}}
</style></head><body>
<div id="top">
  <div class="brand">ES&nbsp;OVERLAY</div>
  <div class="kv"><span id="cpct">—</span><small id="cpl">consensus · since base</small></div>
  <div class="kv btn" id="vb" title="what the lines and numbers show (v)"><span id="vl">since base</span><small>value · v</small></div>
  <div class="kv btn" id="lb" title="follow live data (l / double-click chart)"><span id="lv" class="on">live</span><small>view · l</small></div>
  <div class="kv btn" id="wb" title="visible time window (w)"><span id="wl">all</span><small>window · w</small></div>
  <div class="kv btn" id="ob" title="legend order (o)"><span id="ol">biggest move</span><small>sort · o</small></div>
  <div class="kv btn" id="bb" title="what 0% means (b)"><span id="bl">first quote</span><small>base · b</small></div>
  <div class="kv btn" id="sb" title="steps = exact tick timing, lines = smooth trend (s)"><span id="sl">steps</span><small>lines · s</small></div>
  <div class="kv btn" id="xb" title="place ticks by our receive time or the venue's own stamp (x)"><span id="xl">received</span><small>time axis · x</small></div>
  <div class="kv btn" id="rb" title="reset the base to now (r)"><span>&#8634;</span><small>rebase · r</small></div>
  <div class="kv btn" id="ab" title="show every line (a)"><span>all</span><small>show · a</small></div>
  <div class="kv"><span id="clock">—</span><small>utc</small></div>
  <a class="kv btn" href="/"><span>&#8592;</span><small>tiles</small></a>
  <div id="dot"></div>
</div>
<div id="main">
  <div id="wrap"><canvas id="c"></canvas></div>
  <div id="leg"><div id="lh" class="li"><i></i><b>source</b><em id="lhv">since base</em><u id="lhr">first move</u></div><div id="items"></div>
    <div id="hint"><b>Chart:</b> wheel zooms time around the cursor, drag pans,
      shift-drag zooms to a box, double-click returns to live. Click drops a marker:
      the right legend column becomes each source's first price change after it, in ms,
      and sort "first to move" ranks by it (m clears).<br>
      <b>Legend:</b> hover highlights, click hides, double-click solos; click a group
      heading to hide/show the group. Dashed = stale feed. White = consensus.<br>
      Steps (s) put each change at its own tick time, best for who-moved-first; lines
      join tick to tick for a smoother trend. With base "window start" every line
      starts at 0 on the left edge. The y-axis fits the pack; a source spiking far
      outside it runs off the edge and is named top-left (f fits everything).<br>
      <b>Value:</b> since base (rebase-able %), day %, ytd % or ES price. Every view is
      anchored at the base: all lines start where the consensus stood then (its day %,
      ytd % or ES price) and move by their own % change since, so a venue's own close or
      premium never shifts its line. Rebase (<b>r</b>) to re-line them up.</div></div>
</div>
<script>
const MAXPTS = 40000;                        // ticks kept per source
const WINS = [['all', 0], ['60m', 3600], ['15m', 900], ['5m', 300], ['1m', 60], ['10s', 10]];
const SORTS = ['move', 'name', 'kind', 'react', 'frozen'];
const SORT_LABEL = {move: 'biggest move', name: 'alphabetical', kind: 'venue kind',
                    react: 'first to move', frozen: 'frozen'};
const CONS = '__cons';
const MODES = ['base', 'day', 'ytd', 'quote'];
const MODE_LABEL = {base: 'since base', day: 'day %', ytd: 'ytd %', quote: 'ES price'};
const GROUPS = [
  ['CME tape', ['TV']],
  ['TradingView live', ['TV-US500F', 'TV-US500', 'TV-SPY']],
  ['broker CFDs (direct)', ['CAP-US500', 'EC-SPX500', 'PX-US500', 'B2-SPXUSD', 'TN-US500']],
  ['implied / events', ['IMPLIEDOPEN', 'KALSHI']],
  ['S&P 500 perps', ['TRADEXYZ', 'POLY-PERP', 'BG-SP500', 'MX-500', 'MX-500C',
                     'MX-500D1', 'HTX-500', 'OKX-500', 'GATE']],
  ['SPY perps', ['BITGET', 'MEXC', 'HTX', 'DERIBIT', 'GT-SPY', 'OKX-SWAP', 'PHEMEX', 'ARCUS']],
  ['SPY spot tokens', ['OKX-XSPY', 'OKX-XSPC', 'BG-RSPY', 'BN-SPYB', 'SPYB-SOL',
                       'SPYx-SOL', 'SPYON-SOL']],
  ['DEX aggregates', ['RH-SPY', 'ETH-SPYON', 'BSC-SPYON', 'BSC-SPYB', 'SPYx-DEX', 'SPYB-DEX']],
  ['on-chain pools', ['RH-POOL', 'BSC-POOL']],
];
const GKEY = {}, GIDX = {};
GROUPS.forEach((g, i) => { GIDX[g[0]] = i; g[1].forEach(n => { GKEY[n] = g[0]; }); });
const groupOf = n => GKEY[n] || 'other';

const c = document.getElementById('c'), ctx = c.getContext('2d', {alpha: false});
const S = {ser: new Map(), live: new Map(), t: 0, win: 0, base: 'first', baseT: 0,
           axis: 'recv', sort: 'move', frozen: [], hidden: new Set(), hl: null,
           mx: null, dirty: true, order: [], orderT: 0, legT: 0,
           view: null,                       // null = live; else {t0, t1} fixed
           marker: null, drag: null, hoverT: null, plot: null,
           mode: 'base',
           style: 'step',                    // 'step' (tick-exact) | 'line' (trend)
           fit: 'robust', clipped: [],       // y-axis: 'robust' (pack) | 'all'
           // per source: k = ES points per quote unit (current learned ratio),
           // prevQ = previous close in quote units, est = prevQ was estimated
           par: new Map(), ytdbase: null, packDay: null};
let W = 0, H = 0, DPR = 1;
let FIT_K = 2.5;                              // robust fit: sigmas kept around the pack

// ---------------------------------------------------------------- persistence
const SAVE_KEY = 'es-overlay-v2';
function save() {
  try {
    localStorage.setItem(SAVE_KEY, JSON.stringify({hidden: [...S.hidden], sort: S.sort,
      axis: S.axis, base: S.base, frozen: S.frozen, mode: S.mode, style: S.style}));
  } catch (e) {}
}
try {
  const j = JSON.parse(localStorage.getItem(SAVE_KEY) || 'null');
  if (j) {
    S.hidden = new Set(j.hidden || []);
    if (SORTS.includes(j.sort)) S.sort = j.sort;
    if (j.axis === 'venue') S.axis = 'venue';
    if (j.base === 'window') S.base = 'window';
    if (Array.isArray(j.frozen)) S.frozen = j.frozen;
    if (MODES.includes(j.mode)) S.mode = j.mode;
    if (j.style === 'line') S.style = 'line';
  }
} catch (e) {}

// ------------------------------------------------------------------- helpers
const setT = (id, v) => { const e = document.getElementById(id); if (e.textContent !== v) e.textContent = v; };
const fmt = (v, d = 2) => v == null ? '—'
  : v.toLocaleString('en-US', {minimumFractionDigits: d, maximumFractionDigits: d});
const pctTxt = (v, d = 3) => v == null ? '—' : (v > 0 ? '+' : '') + v.toFixed(d) + '%';
const clr = v => v == null ? '#6b7889' : v > 0 ? '#31c48d' : v < 0 ? '#f26d6d' : '#8fa3ba';
function hue(name) {                         // stable per name across reloads
  let h = 2166136261;
  for (let i = 0; i < name.length; i++) h = Math.imul(h ^ name.charCodeAt(i), 16777619);
  return (h >>> 0) % 360;
}
const colOf = n => n === CONS ? '#ffffff' : 'hsl(' + hue(n) + ',72%,63%)';
function niceStep(x) {
  if (!(x > 0) || !isFinite(x)) return 1;
  const e = Math.pow(10, Math.floor(Math.log10(x))), f = x / e;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * e;
}
function upper(a, t) {                       // first index with a[i] > t
  let lo = 0, hi = a.length;
  while (lo < hi) { const m = (lo + hi) >> 1; a[m] <= t ? lo = m + 1 : hi = m; }
  return lo;
}
const isStale = r => r && ((r.age != null && r.age > 30)
  || (r.age == null && r.rage != null && r.rage > 60));
const utc = (t, n) => new Date(t * 1000).toISOString().slice(11, n);

// One step series per source. t = when we received the change; tx = the venue's
// own stamp (falls back to t, forced monotonic so it can be searched).
function push(name, tr, tx, v) {
  let s = S.ser.get(name);
  if (!s) S.ser.set(name, s = {t: [], tx: [], v: []});
  const n = s.v.length;
  if (n && s.v[n - 1] === v) return;         // a tick is a change, not a repeat
  if (n) { if (tr < s.t[n - 1]) tr = s.t[n - 1]; if (tx < s.tx[n - 1]) tx = s.tx[n - 1]; }
  s.t.push(tr); s.tx.push(tx); s.v.push(v);
  if (s.v.length > MAXPTS) { s.t.splice(0, 5000); s.tx.splice(0, 5000); s.v.splice(0, 5000); }
}
const tsOf = s => S.axis === 'venue' ? s.tx : s.t;

function range() {
  if (S.view) return [S.view.t0, S.view.t1];
  const t1 = S.t;
  const t0 = S.win ? t1 - S.win : (S.baseT || t1 - 1);
  return [t0, Math.max(t1, t0 + 0.05)];
}
// level the source stood at when 0% is measured: the base time, or the left edge
function baseOf(s, t0) {
  const a = tsOf(s), i = upper(a, S.base === 'window' ? t0 : S.baseT) - 1;
  return i >= 0 ? s.v[i] : s.v[0];
}
function valAt(s, t) {
  const i = upper(tsOf(s), t) - 1;
  return i >= 0 ? s.v[i] : null;
}
function firstAfter(s, t) {                  // time of the first change after t
  const a = tsOf(s), i = upper(a, t);
  return i < a.length ? a[i] : null;
}
const pct = (v, b) => (v == null || !b) ? null : (v / b - 1) * 100;
// quote -> plotted value for the current mode; null when the mode has no
// reference yet (no base quote; no consensus close / year-start level).
// Every view is anchored at the base: each source starts where the consensus
// stood at the base time (in that view's units) and moves by its own % change
// from there. Without this, day/ytd/ES-price plotted each venue's own level
// (own close, token premium, learned ratio), so the lines never lined up.
function tfOf(n, s, t0) {
  const b = baseOf(s, t0);
  if (!b) return null;
  if (S.mode === 'base') return v => (v / b - 1) * 100;
  const cs = S.ser.get(CONS), rc = cs && levelOf(CONS);
  const c0 = rc ? rc(baseOf(cs, t0)) : null;
  if (c0 == null) return levelOf(n);
  return S.mode === 'quote' ? v => c0 * v / b : v => ((1 + c0 / 100) * v / b - 1) * 100;
}
// the venue's own level in the current view (day/ytd %, or ES price)
function levelOf(n) {
  const p = S.par.get(n) || {};
  if (S.mode === 'day') { const q = p.prevQ; return q ? v => (v / q - 1) * 100 : null; }
  if (S.mode === 'ytd') {
    const k = p.k, y = S.ytdbase;
    return (k && y) ? v => (v * k / y - 1) * 100 : null;
  }
  const k = p.k;
  return k ? v => v * k : null;
}
const isPct = () => S.mode !== 'quote';
const valTxt = v => v == null ? '—' : isPct() ? pctTxt(v) : fmt(v, 2);

// --------------------------------------------------------------------- draw
function resize() {
  const b = document.getElementById('wrap').getBoundingClientRect();
  DPR = Math.min(window.devicePixelRatio || 1, 2);
  W = Math.max(200, b.width); H = Math.max(160, b.height);
  c.width = Math.floor(W * DPR); c.height = Math.floor(H * DPR);
  S.dirty = true;
}
addEventListener('resize', resize);

function draw() {
  ctx.setTransform(DPR, 0, 0, DPR, 0, 0);
  ctx.fillStyle = '#0a0d12'; ctx.fillRect(0, 0, W, H);
  const L = 64, R = 14, T = 14, B = 28, pw = W - L - R, ph = H - T - B;
  const [t0, t1] = range();
  const now = S.t;
  const vis = [];
  for (const [n, s] of S.ser) {
    if (S.hidden.has(n) || !s.v.length) continue;
    const f = tfOf(n, s, t0);
    if (f) vis.push([n, s, f]);
  }
  // y range over what is on screen, including the level carried in at t0. Only
  // "since base" pins 0 in view (every line starts there); day/ytd sit far from
  // 0 (+0.5%, +6%), so pinning it there squeezed every line against the top.
  const pin0 = S.mode === 'base';
  let lo = pin0 ? 0 : Infinity, hi = pin0 ? 0 : -Infinity, nPts = 0;
  const ext = [];                            // [name, lo, hi] per visible source
  for (const [n, s, f] of vis) {
    const a = tsOf(s);
    const i0 = Math.max(0, upper(a, t0) - 1), i1 = upper(a, t1);
    nPts = Math.max(nPts, i1 - i0);
    let l = Infinity, h = -Infinity;
    for (let i = i0; i < i1; i++) {
      const p = f(s.v[i]);
      if (p < l) l = p; if (p > h) h = p;
    }
    if (isFinite(l)) ext.push([n, l, h, i1 - i0]);
  }
  // Robust fit: a thin venue spiking 0.2% would otherwise flatten everyone
  // else. Fence each side at the pack's median +/- FIT_K robust sigmas (MAD);
  // sources past it keep drawing but run off the edge, and are named on the
  // chart. Median/MAD rather than quartiles +/- 3 IQR: in the level views
  // (day/ytd/ES price) a quarter of the venues sit at their own level (own
  // close, token premium), which blew the IQR fence wide open and squeezed
  // the pack into a sliver. The fence is set by venues that actually ticked in
  // view: half the list (DEX tokens, idle books) sits flat at the anchor, which
  // pinned the median there and fenced out the live CFDs. Its width
  // never drops below the consensus's own travel, nor an absolute floor (right
  // after a rebase every line is at 0 and the spread is 0).
  S.clipped = [];
  let lows = ext.map(e => e[1]), highs = ext.map(e => e[2]);
  if (S.fit === 'robust' && ext.length >= 5) {
    const med = arr => { const s = arr.slice().sort((a, z) => a - z), m = s.length >> 1;
                         return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
    const live = ext.filter(e => e[3] >= 3);
    const ref = live.length >= 5 ? live : ext;
    const ce = ext.find(e => e[0] === CONS);
    const floor = Math.max(isPct() ? 0.02 : 1.5, ce ? ce[2] - ce[1] : 0);
    const fence = arr => {
      const m = med(arr), sd = 1.4826 * med(arr.map(v => Math.abs(v - m)));
      return [m, Math.max(FIT_K * sd, floor)];
    };
    const [ml, wl] = fence(ref.map(e => e[1])), [mh, wh] = fence(ref.map(e => e[2]));
    const lf = ml - wl, hf = mh + wh;
    const keep = ext.filter(e => {
      const out = e[1] < lf || e[2] > hf;
      if (out && e[0] !== CONS) S.clipped.push(e[0]);
      return !out || e[0] === CONS;
    });
    lows = keep.map(e => e[1]); highs = keep.map(e => e[2]);
  }
  for (const v of lows) if (v < lo) lo = v;
  for (const v of highs) if (v > hi) hi = v;
  if (!isFinite(lo)) { lo = 0; hi = 1; }
  const minSpan = isPct() ? 0.002 : 0.2;
  if (hi - lo < minSpan) { const m = (hi + lo) / 2; hi = m + minSpan / 2; lo = m - minSpan / 2; }
  const pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
  const X = t => L + pw * (t - t0) / (t1 - t0);
  const Y = p => T + ph - ph * (p - lo) / (hi - lo);
  S.plot = {L, R, T, B, pw, ph, t0, t1};

  // grid
  ctx.font = '10px ui-monospace,Menlo,Consolas,monospace';
  ctx.lineWidth = 1;
  const ys = niceStep((hi - lo) / Math.max(3, ph / 48));
  const yd = Math.max(0, Math.min(5, -Math.floor(Math.log10(ys))));
  ctx.textAlign = 'right'; ctx.textBaseline = 'middle';
  for (let v = Math.ceil(lo / ys) * ys; v <= hi; v += ys) {
    const y = Math.round(Y(v)) + .5;
    ctx.strokeStyle = (isPct() && Math.abs(v) < ys / 2) ? '#3a4658' : '#161c26';
    ctx.beginPath(); ctx.moveTo(L, y); ctx.lineTo(L + pw, y); ctx.stroke();
    ctx.fillStyle = '#5f6c7d';
    ctx.fillText(isPct() ? (v > 0 ? '+' : '') + v.toFixed(yd) + '%' : fmt(v, yd), L - 8, y);
  }
  const span = t1 - t0;
  const steps = [0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 15,
                 30, 60, 120, 300, 600, 900, 1800, 3600, 7200];
  const xs = steps.find(s => span / s <= Math.max(2, pw / 110)) || 7200;
  const lab = xs < 1 ? 23 : xs < 60 ? 19 : 16;
  ctx.textAlign = 'center'; ctx.textBaseline = 'top';
  for (let t = Math.ceil(t0 / xs) * xs; t <= t1; t += xs) {
    const x = Math.round(X(t)) + .5;
    ctx.strokeStyle = '#161c26';
    ctx.beginPath(); ctx.moveTo(x, T); ctx.lineTo(x, T + ph); ctx.stroke();
    ctx.fillStyle = '#5f6c7d';
    ctx.fillText(utc(t, lab), x, T + ph + 8);
  }

  ctx.save();
  ctx.beginPath(); ctx.rect(L, T, pw, ph); ctx.clip();
  ctx.lineJoin = 'round';
  const dots = nPts > 0 && nPts < pw / 7;    // sparse enough to mark every tick
  const line = (n, s, f) => {
    const a = tsOf(s);
    const on = !S.hl || S.hl === n;
    const col = colOf(n);
    ctx.strokeStyle = col;
    ctx.globalAlpha = on ? 1 : 0.12;
    ctx.lineWidth = n === CONS ? 2.2 : S.hl === n ? 2.6 : 1.3;
    ctx.setLineDash(isStale(S.live.get(n)) ? [4, 4] : []);
    const i0 = upper(a, t0) - 1, i1 = upper(a, t1);
    const P = v => Y(f(v));
    ctx.beginPath();
    let cur = null;
    if (i0 >= 0) { cur = s.v[i0]; ctx.moveTo(L, P(cur)); }
    const start = Math.max(0, i0 + 1);
    if (i1 - start > pw * 3) {
      // dense: per pixel column, one vertical stroke covering the level it
      // entered at, its min, its max, and where it left off
      let col = null, mn = 0, mx = 0, last = 0, first = 0;
      const step = S.style === 'step';
      const emit = () => {
        if (col == null) return;
        if (cur == null) ctx.moveTo(col, P(first));
        else ctx.lineTo(col, P(step ? cur : first));   // flat join vs sloped join
        ctx.lineTo(col, P(mn)); ctx.lineTo(col, P(mx)); ctx.lineTo(col, P(last));
        cur = last;
      };
      for (let i = start; i < i1; i++) {
        const x = Math.round(X(a[i])), v = s.v[i];
        if (x !== col) { emit(); col = x; first = mn = mx = last = v; }
        else { if (v < mn) mn = v; if (v > mx) mx = v; last = v; }
      }
      emit();
    } else {
      // sparse: steps put each change exactly at its tick time (flat until the
      // next tick); lines join tick to tick for the smoother trend look
      const step = S.style === 'step';
      for (let i = start; i < i1; i++) {
        const x = X(a[i]);
        if (cur == null) ctx.moveTo(x, P(s.v[i]));
        else { if (step) ctx.lineTo(x, P(cur)); ctx.lineTo(x, P(s.v[i])); }
        cur = s.v[i];
      }
    }
    if (cur != null) ctx.lineTo(X(Math.min(t1, now)), P(cur));   // hold to now
    ctx.stroke();
    if (dots && n !== CONS && S.style === 'step') {
      ctx.fillStyle = col;
      for (let i = start; i < i1; i++) {
        ctx.beginPath(); ctx.arc(X(a[i]), P(s.v[i]), S.hl === n ? 3 : 2, 0, 7); ctx.fill();
      }
    }
  };
  for (const [n, s, f] of vis) if (n !== CONS && n !== S.hl) line(n, s, f);
  for (const [n, s, f] of vis) if (n === CONS) line(n, s, f);
  for (const [n, s, f] of vis) if (n === S.hl && n !== CONS) line(n, s, f);
  ctx.restore();
  ctx.globalAlpha = 1; ctx.setLineDash([]);

  if (S.clipped.length) {
    ctx.font = '10px ui-sans-serif,system-ui'; ctx.textAlign = 'left'; ctx.textBaseline = 'top';
    ctx.fillStyle = '#e0a23a';
    const txt = 'off scale (f = fit all): ' + S.clipped.slice(0, 6).join(', ')
      + (S.clipped.length > 6 ? ' +' + (S.clipped.length - 6) : '');
    ctx.fillText(txt, L + 6, T + 4);
  }

  // marker: the moment you want to compare reactions from
  if (S.marker != null && S.marker >= t0 && S.marker <= t1) {
    const x = Math.round(X(S.marker)) + .5;
    ctx.strokeStyle = '#e0a23a'; ctx.setLineDash([5, 4]);
    ctx.beginPath(); ctx.moveTo(x, T); ctx.lineTo(x, T + ph); ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = '#e0a23a'; ctx.textAlign = 'left'; ctx.textBaseline = 'top';
    ctx.fillText(utc(S.marker, 23), Math.min(x + 5, L + pw - 90), T + ph - 16);
  }

  // shift-drag box
  if (S.drag && S.drag.box && S.drag.moved) {
    const xa = Math.max(L, Math.min(S.drag.x0, S.mx)), xb = Math.min(L + pw, Math.max(S.drag.x0, S.mx));
    ctx.fillStyle = '#4da3ff22'; ctx.fillRect(xa, T, xb - xa, ph);
    ctx.strokeStyle = '#4da3ff88'; ctx.strokeRect(xa + .5, T + .5, xb - xa, ph);
  }

  // crosshair
  S.hoverT = null;
  if (S.mx != null && S.mx >= L && S.mx <= L + pw && !(S.drag && S.drag.moved)) {
    const t = t0 + (S.mx - L) / pw * (t1 - t0);
    S.hoverT = t;
    ctx.strokeStyle = '#4a5768';
    ctx.beginPath(); ctx.moveTo(S.mx + .5, T); ctx.lineTo(S.mx + .5, T + ph); ctx.stroke();
    for (const [n, s, f] of vis) {
      if (S.hl && S.hl !== n) continue;
      const v = valAt(s, t);
      if (v == null) continue;
      const p = f(v);
      ctx.fillStyle = colOf(n);
      ctx.beginPath(); ctx.arc(S.mx, Y(p), n === S.hl || n === CONS ? 3.5 : 2, 0, 7); ctx.fill();
    }
    ctx.fillStyle = '#9fb0c6'; ctx.textAlign = 'left'; ctx.textBaseline = 'top';
    ctx.fillText(utc(t, span < 120 ? 23 : 19), Math.min(S.mx + 6, L + pw - 90), T + 4);
  }
}

// ------------------------------------------------------------------- legend
const items = document.getElementById('items');
const nodes = new Map();
function legendRows() {
  const [t0, t1] = range();
  const t = S.hoverT != null ? S.hoverT : t1;
  const out = new Map();
  for (const [n, s] of S.ser) {
    const f = tfOf(n, s, t0), v = valAt(s, t);
    const p = (f && v != null) ? f(v) : null;
    let re = null;
    if (S.marker != null) {
      const f = firstAfter(s, S.marker);
      if (f != null) re = (f - S.marker) * 1000;
    }
    out.set(n, {p, re});
  }
  return out;
}
function computeOrder(rows) {
  const names = [...rows.keys()].filter(n => n !== CONS);
  const byName = (a, z) => a.localeCompare(z);
  let list;
  if (S.sort === 'move') {
    const v = n => rows.get(n).p == null ? -1e9 : rows.get(n).p;
    list = names.sort((a, z) => v(z) - v(a) || byName(a, z));
  } else if (S.sort === 'react' && S.marker != null) {
    const v = n => rows.get(n).re == null ? 1e12 : rows.get(n).re;
    list = names.sort((a, z) => v(a) - v(z) || byName(a, z));
  } else if (S.sort === 'kind') {
    const gi = n => GIDX[groupOf(n)] == null ? 99 : GIDX[groupOf(n)];
    list = names.sort((a, z) => gi(a) - gi(z) || byName(a, z));
    const out = [CONS];
    let g = null;
    for (const n of list) {
      if (groupOf(n) !== g) { g = groupOf(n); out.push('h:' + g); }
      out.push(n);
    }
    return rows.has(CONS) ? out : out.slice(1);
  } else if (S.sort === 'frozen') {
    const pos = new Map(S.frozen.map((n, i) => [n, i]));
    const v = n => pos.has(n) ? pos.get(n) : 1e6;
    list = names.sort((a, z) => v(a) - v(z) || byName(a, z));
  } else {
    list = names.sort(byName);
  }
  return rows.has(CONS) ? [CONS, ...list] : list;
}
function nodeFor(k) {
  let e = nodes.get(k);
  if (e) return e;
  e = document.createElement('div');
  if (k.startsWith('h:')) {
    const g = k.slice(2);
    e.className = 'gh'; e.textContent = g;
    e.onclick = () => {
      const mem = [...S.ser.keys()].filter(n => groupOf(n) === g);
      const allOff = mem.every(n => S.hidden.has(n));
      mem.forEach(n => allOff ? S.hidden.delete(n) : S.hidden.add(n));
      save(); S.dirty = true; legend(true);
    };
  } else {
    e.className = 'li';
    e.innerHTML = '<i></i><b></b><em></em><u></u>';
    e.firstChild.style.background = colOf(k);
    e.children[1].textContent = k === CONS ? 'CONSENSUS' : k;
    e.onmouseenter = () => { S.hl = k; S.dirty = true; };
    e.onmouseleave = () => { if (S.hl === k) { S.hl = null; S.dirty = true; } };
    e.onclick = () => {
      S.hidden.has(k) ? S.hidden.delete(k) : S.hidden.add(k); save(); S.dirty = true; legend(true);
    };
    e.ondblclick = () => {
      S.hidden = new Set([...S.ser.keys()].filter(n => n !== k)); save(); S.dirty = true; legend(true);
    };
  }
  nodes.set(k, e);
  return e;
}
const sortLabel = () => SORT_LABEL[S.sort]
  + (S.sort === 'react' && S.marker == null ? ' · set marker' : '');
function legendHead() {
  setT('lhv', MODE_LABEL[S.mode]);
  const need = S.marker == null;
  const u = document.getElementById('lhr');
  // the reaction column is empty until a marker exists; say so instead of
  // leaving a blank column (and an alphabetical "first to move" sort)
  setT('lhr', need && S.sort === 'react' ? 'click chart' : 'first move');
  u.classList.toggle('need', need && S.sort === 'react');
  setT('ol', sortLabel());
}
function legend(force) {
  legendHead();
  const rows = legendRows();
  const resort = S.sort === 'move' || S.sort === 'react';
  if (force || !S.order.length || S.order.filter(k => !k.startsWith('h:')).length !== rows.size
      || (resort && S.t - S.orderT >= 2)) {
    S.order = computeOrder(rows);
    S.orderT = S.t;
  }
  // drop nodes no longer in the order (e.g. group headings after a mode change)
  const want = new Set(S.order);
  for (const [k, e] of nodes) if (!want.has(k) && e.parentNode) e.remove();
  S.order.forEach((k, i) => {
    const e = nodeFor(k);
    if (items.children[i] !== e) items.insertBefore(e, items.children[i] || null);
    if (k.startsWith('h:')) {
      const g = k.slice(2);
      e.classList.toggle('off', [...S.ser.keys()].filter(n => groupOf(n) === g)
                                               .every(n => S.hidden.has(n)));
      return;
    }
    const r = rows.get(k) || {};
    const em = e.children[2], u = e.children[3];
    const txt = valTxt(r.p);
    if (em.textContent !== txt) em.textContent = txt;
    em.style.color = isPct() ? clr(r.p) : '#c6d4e6';
    const rt = S.marker == null ? '' : r.re == null ? '—' : '+' + (r.re < 10000
      ? r.re.toFixed(0) + 'ms' : (r.re / 1000).toFixed(1) + 's');
    if (u.textContent !== rt) u.textContent = rt;
    e.classList.toggle('off', S.hidden.has(k));
    e.classList.toggle('st', isStale(S.live.get(k)));
  });
}

// ------------------------------------------------------------------- data in
let FI = null;
function onMsg(ev) {
  const m = JSON.parse(ev.data);
  S.t = m.t;
  if (!S.baseT) S.baseT = m.t;
  if (!FI || FI.key !== m.fields.join()) {
    const f = n => m.fields.indexOf(n);
    FI = {key: m.fields.join(), n: f('name'), q: f('quote'), a: f('age'), r: f('rage'),
          tc: f('tchg'), xc: f('xchg'), es: f('es'), cd: f('chg_day')};
  }
  S.ytdbase = m.ytdbase == null ? S.ytdbase : m.ytdbase;
  // pack median day %, the fallback close for venues that publish none
  const days = [];
  for (const a of m.rows) {
    const es = a[FI.es], cd = a[FI.cd];
    if (es != null && cd != null && es - cd) days.push(cd / (es - cd) * 100);
  }
  days.sort((x, z) => x - z);
  if (days.length) S.packDay = days[days.length >> 1];
  const setPar = (name, q, k, cd) => {
    let p = S.par.get(name);
    if (!p) S.par.set(name, p = {k: null, prevQ: null, est: false});
    if (k) p.k = k;
    if (cd != null && p.k) { p.prevQ = q - cd / p.k; p.est = false; }
    else if (p.prevQ == null && S.packDay != null) {
      // set once, so the line keeps this venue's own moves instead of tracking
      // the pack median as it changes
      p.prevQ = q / (1 + S.packDay / 100); p.est = true;
    }
  };
  for (const a of m.rows) {
    const name = a[FI.n];
    S.live.set(name, {age: a[FI.a], rage: a[FI.r]});
    const q = a[FI.q];
    if (q == null) continue;
    const es = a[FI.es];
    setPar(name, q, (es != null && q) ? es / q : null, a[FI.cd]);
    // % move is taken on the venue's own quote, so the ES anchor (which
    // re-learns on every CME print) cannot fake a simultaneous step everywhere
    const tr = (FI.tc >= 0 && a[FI.tc] != null) ? a[FI.tc] : m.t;
    const tx = (FI.xc >= 0 && a[FI.xc] != null) ? a[FI.xc] : tr;
    push(name, tr, tx, q);
  }
  if (m.cons != null) { setPar(CONS, m.cons, 1, null); push(CONS, m.t, m.t, m.cons); }
  setT('clock', utc(m.t, 19));
  const cs = S.ser.get(CONS);
  if (cs) {
    const [t0] = range();
    const f = tfOf(CONS, cs, t0);
    const p = f ? f(cs.v[cs.v.length - 1]) : null;
    setT('cpct', valTxt(p));
    document.getElementById('cpct').style.color = isPct() ? clr(p) : '#c6d4e6';
  }
  if (!S.view) S.dirty = true;
}

// --------------------------------------------------------------- controls
function setLive(on) {
  if (on) S.view = null;
  const e = document.getElementById('lv');
  e.textContent = on ? 'live' : 'paused';
  e.className = on ? 'on' : 'paused';
  S.dirty = true;
}
const setWin = () => {
  const i = (WINS.findIndex(w => w[1] === S.win) + 1) % WINS.length;
  S.win = WINS[i][1]; setT('wl', WINS[i][0]); setLive(true);
};
const setSort = () => {
  S.sort = SORTS[(SORTS.indexOf(S.sort) + 1) % SORTS.length];
  if (S.sort === 'frozen') S.frozen = S.order.filter(k => !k.startsWith('h:') && k !== CONS);
  setT('ol', SORT_LABEL[S.sort] + (S.sort === 'react' && S.marker == null ? ' (set marker)' : ''));
  save(); legend(true);
};
const setBase = () => {
  S.base = S.base === 'first' ? 'window' : 'first';
  setT('bl', S.base === 'first' ? 'first quote' : 'window start'); save(); S.dirty = true;
};
const setAxis = () => {
  S.axis = S.axis === 'recv' ? 'venue' : 'recv';
  setT('xl', S.axis === 'recv' ? 'received' : 'venue stamp'); save(); S.dirty = true; legend(true);
};
const setMode = () => {
  S.mode = MODES[(MODES.indexOf(S.mode) + 1) % MODES.length];
  setT('vl', MODE_LABEL[S.mode]); setT('cpl', 'consensus · ' + MODE_LABEL[S.mode]);
  save(); S.dirty = true; legend(true);
};
const setStyle = () => {
  S.style = S.style === 'step' ? 'line' : 'step';
  setT('sl', S.style === 'step' ? 'steps' : 'lines'); save(); S.dirty = true;
};
const rebase = () => { S.baseT = S.t; S.base = 'first'; setT('bl', 'first quote'); save(); S.dirty = true; };
const showAll = () => { S.hidden.clear(); save(); S.dirty = true; legend(true); };
const setMarker = t => {
  S.marker = t;
  setT('ol', SORT_LABEL[S.sort] + (S.sort === 'react' && t == null ? ' (set marker)' : ''));
  S.dirty = true; legend(true);
};
document.getElementById('lb').onclick = () => setLive(true);
document.getElementById('vb').onclick = setMode;
document.getElementById('sb').onclick = setStyle;
document.getElementById('wb').onclick = setWin;
document.getElementById('ob').onclick = setSort;
document.getElementById('bb').onclick = setBase;
document.getElementById('xb').onclick = setAxis;
document.getElementById('rb').onclick = rebase;
document.getElementById('ab').onclick = showAll;
addEventListener('keydown', e => {
  const k = e.key.toLowerCase();
  if (k === 'w') setWin(); else if (k === 'o') setSort(); else if (k === 'b') setBase();
  else if (k === 'v') setMode(); else if (k === 's') setStyle();
  else if (k === 'f') { S.fit = S.fit === 'robust' ? 'all' : 'robust'; S.dirty = true; }
  else if (k === 'x') setAxis(); else if (k === 'r') rebase(); else if (k === 'a') showAll();
  else if (k === 'l') setLive(true); else if (k === 'm') setMarker(null);
  else if (k === 'escape') { S.hl = null; setMarker(null); }
});

// chart mouse: wheel = zoom time at cursor, drag = pan, shift-drag = box zoom,
// click = marker, double-click = back to live
const MIN_SPAN = 0.02;
const tAtX = x => { const p = S.plot; return p.t0 + (x - p.L) / p.pw * (p.t1 - p.t0); };
const relX = e => e.clientX - c.getBoundingClientRect().left;
c.addEventListener('wheel', e => {
  if (!S.plot) return;
  e.preventDefault();
  const [t0, t1] = range();
  const tc = tAtX(Math.max(S.plot.L, Math.min(S.plot.L + S.plot.pw, relX(e))));
  const dy = e.deltaMode === 1 ? e.deltaY * 33 : e.deltaY;   // lines -> px
  const f = Math.pow(1.0015, dy);               // smooth on trackpads, ~1.16x per notch
  let a = tc - (tc - t0) * f, b = tc + (t1 - tc) * f;
  if (b - a < MIN_SPAN) { const m = (a + b) / 2; a = m - MIN_SPAN / 2; b = m + MIN_SPAN / 2; }
  S.view = {t0: a, t1: b}; setLive(false);
}, {passive: false});
c.addEventListener('mousedown', e => {
  if (e.button !== 0 || !S.plot) return;
  const [t0, t1] = range();
  S.drag = {x0: relX(e), t0, t1, box: e.shiftKey, moved: false};
});
addEventListener('mousemove', e => {
  if (!S.plot) return;
  const d = S.drag;
  const b = c.getBoundingClientRect();
  const inside = e.clientX >= b.left && e.clientX <= b.right
    && e.clientY >= b.top && e.clientY <= b.bottom;
  if (!inside && !d) { if (S.mx != null) { S.mx = null; S.dirty = true; } return; }
  S.mx = relX(e);
  if (d) {
    if (Math.abs(S.mx - d.x0) > 3) d.moved = true;
    if (d.moved && !d.box) {
      const dt = (S.mx - d.x0) / S.plot.pw * (d.t1 - d.t0);
      S.view = {t0: d.t0 - dt, t1: d.t1 - dt};
      if (S.view.t1 !== d.t1) setLive(false);
      c.classList.add('grab');
    }
  }
  S.dirty = true;
});
addEventListener('mouseup', e => {
  const d = S.drag;
  S.drag = null; c.classList.remove('grab');
  if (!d || !S.plot) return;
  if (!d.moved) {
    const x = relX(e);
    if (x < S.plot.L || x > S.plot.L + S.plot.pw) return;
    const t = tAtX(x);
    // clicking on the existing marker removes it
    const px = S.marker == null ? 1e9 : Math.abs((S.marker - S.plot.t0) / (S.plot.t1 - S.plot.t0) * S.plot.pw + S.plot.L - x);
    setMarker(px < 5 ? null : t);
  } else if (d.box) {
    const a = tAtX(Math.min(d.x0, S.mx)), b = tAtX(Math.max(d.x0, S.mx));
    if (b - a >= MIN_SPAN) { S.view = {t0: a, t1: b}; setLive(false); }
  }
  S.dirty = true;
});
c.addEventListener('mouseleave', () => { if (!S.drag) { S.mx = null; S.dirty = true; } });
c.addEventListener('dblclick', () => { setLive(true); });

// --------------------------------------------------------------------- loop
function frame(ts) {
  if (S.dirty) { S.dirty = false; draw(); }
  if (ts - S.legT > 250) { S.legT = ts; legend(false); }
  requestAnimationFrame(frame);
}
let sock, retry = 400;
function connect() {
  sock = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://')
                       + location.host + '/ws');
  sock.onopen = () => { retry = 400; document.getElementById('dot').className = 'on'; };
  sock.onmessage = onMsg;
  sock.onclose = () => {
    document.getElementById('dot').className = '';
    setTimeout(connect, retry); retry = Math.min(retry * 2, 4000);
  };
  sock.onerror = () => sock.close();
}
setT('ol', SORT_LABEL[S.sort]);
setT('vl', MODE_LABEL[S.mode]); setT('cpl', 'consensus · ' + MODE_LABEL[S.mode]);
setT('sl', S.style === 'step' ? 'steps' : 'lines');
setT('bl', S.base === 'first' ? 'first quote' : 'window start');
setT('xl', S.axis === 'recv' ? 'received' : 'venue stamp');
resize();
connect();
requestAnimationFrame(frame);
</script>
</body></html>
"""


if __name__ == "__main__":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    main()

