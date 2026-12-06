#!/usr/bin/env python3
"""
build_static.py -- the serverless twin of dashboard.py.

    python build_static.py            -> static/index.html + static/overlay.html

Each page is dashboard.py's own PAGE / OVERLAY with one change: the socket to
the local server is swapped for EngineSocket (static_engine.js), which opens
every venue's public feed from the browser and builds the same push message.
The venue tables are taken from futures_tracker.py at build time, so the two
dashboards watch the same symbols; rebuild after editing either file.

The output is plain static files: open static/index.html straight from disk, or
host the folder anywhere (GitHub Pages, S3, ...). No keys are embedded -- the
pool rows use the public RPC nodes, never the Alchemy endpoints.

Missing versus the Python dashboard (not reachable from a browser):
  TV, TV-US500F, TV-US500, TV-SPY   TradingView 403s any Origin but its own
  KALSHI                            Kalshi 403s a foreign Origin
  PX-US500                          PrimeXBT sends no CORS header
ES anchor tape is impliedopen.com's futures_price instead of TradingView.
"""
import argparse
import json
import os
import re
import urllib.request

import dashboard as d
import futures_tracker as ft

HERE = os.path.dirname(os.path.abspath(__file__))
SKIP = {"TV", "TV-US500F", "TV-US500", "TV-SPY", "KALSHI", "PX-US500"}


def eightcap_ws():
    """Eightcap's config endpoint has no CORS, so resolve its socket URL now."""
    try:
        req = urllib.request.Request(ft.EC_CFG, headers={
            "User-Agent": ft.UA, "Referer": "https://www.eightcap.com/"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.load(r)["url"]
    except Exception as e:
        print(f"  eightcap: socket URL unavailable ({e!r:.80}); row will be blank")
        return None


def config(args):
    level = [n for n in ft.LEVEL if n not in SKIP]
    return {
        "LEVEL": level,
        "ANCHORED": {n: k for n, k in ft.ANCHORED.items() if n in level},
        "FIELDS": d.FIELDS,
        # OKX is retiring :8443 ("WebSocket port 8443 will be retired soon")
        "WS_SPY": [{k: v for k, v in sp.items() if k != "origin"}
                   | {"url": sp["url"].replace("ws.okx.com:8443", "ws.okx.com")}
                   for sp in ft.WS_SPY],
        "WS_KEEPALIVE": ft.WS_KEEPALIVE,
        "REST_SPY": ft.REST_SPY,
        "REST_EVERY": ft.REST_EVERY,
        "DEX_SPY": ft.DEX_SPY,
        # public endpoints only: a static page must never carry an RPC key
        "POOLS": [{**sp, "http": ft.PUBLIC_URLS[sp["name"]][0],
                   "ws": ft.PUBLIC_URLS[sp["name"]][1]} for sp in ft.POOLS],
        "SWAP_V3": ft.SWAP_V3,
        "PHEMEX_SPOT": ft.PHEMEX_SPOT,
        "IOPEN_URL": ft.IOPEN_URL,
        "PPERP_BASE": ft.PPERP_BASE, "PPERP_WS": ft.PPERP_WS,
        "PPERP_SYMBOL": ft.PPERP_SYMBOL,
        "HL_INFO": ft.HL_INFO, "HL_WS": ft.HL_WS,
        "TRADEXYZ_COIN": ft.TRADEXYZ_COIN, "TRADEXYZ_DEX": ft.TRADEXYZ_DEX,
        "CAP_WS": ft.CAP_WS, "CAP_CHANNEL": ft.CAP_CHANNEL,
        "EC_WS": eightcap_ws() if not args.no_brokers else None,
        "EC_SYMBOL": ft.EC_SYMBOL,
        "B2_WS": ft.B2_WS, "B2_MARKET": ft.B2_MARKET,
        "TN_WS": ft.TN_WS, "TN_QUOTE": ft.TN_QUOTE,
        "ANCHOR_ALPHA": ft.ANCHOR_ALPHA, "TAPE_FRESH_S": ft.TAPE_FRESH_S,
        "XFER_MAX": ft.XFER_MAX, "CONSENSUS_FRESH_S": ft.CONSENSUS_FRESH_S,
        "CONSENSUS_MAX_DEV": ft.CONSENSUS_MAX_DEV, "WS_SILENT_S": ft.WS_SILENT_S,
        "REF_RANK": [n for n in ft.REF_RANK if n in level],
        "DEX_MIN_VOL24": ft.DEX_MIN_VOL24, "DEX_MIN_TXNS24": ft.DEX_MIN_TXNS24,
        "MET_WIN": d.MET_WIN, "MET_EVERY": d.MET_EVERY,
        "PUSH_HZ": args.hz, "INTERVAL": args.interval,
        "YTD_BASE": args.ytd_base,
        "CLOSE_URL": ft.CLOSE_URL, "CLOSE_EVERY": ft.CLOSE_EVERY,
        "ENABLE": {"spy": not args.no_spy, "iopen": not args.no_iopen,
                   "pperp": not args.no_pperp, "txyz": not args.no_txyz,
                   "brokers": not args.no_brokers},
    }


SOCK_RE = re.compile(r"new WebSocket\(\(location\.protocol[^;]*?'/ws'\)", re.S)

# Header control for the push rate (static only: the Python server's rate is
# its --hz flag). Cycles ENGINE.RATES on click or 'h'; the choice is remembered.
RATE_BTN = ('<div class="kv{btn}" id="hzb" title="update rate: every display frame '
            'with new data, or a fixed rate per second (h)"><span id="hzl">-</span>'
            '<small>rate &middot; h</small></div>\n  ')
RATE_JS = """<script>
(() => {
  const lbl = () => { document.getElementById('hzl').textContent =
    ENGINE.rate === 'display' ? 'display' : ENGINE.rate + '/s'; };
  const next = () => { ENGINE.nextRate(); lbl(); };
  document.getElementById('hzb').addEventListener('click', next);
  addEventListener('keydown', e => {
    if (e.key === 'h' || e.key === 'H') next();
  });
  lbl();
})();
</script>
"""
# info-panel wording that only holds for the Python server
WORDING = [
    ("Nothing polls from the browser: the local server pushes a snapshot, the canvas\n"
     "     redraws.",
     "No server: this page opens every venue's public feed itself and builds a\n"
     "     snapshot at the rate set under <b>rate</b>, then the canvas redraws."),
    ("Snapshots per second arriving from the local server",
     "Snapshots per second built in this page"),
]


def convert(page, cfg_js, engine_js, title):
    page, n = SOCK_RE.subn("new EngineSocket()", page)
    if n != 1:
        raise SystemExit(f"expected one /ws socket in the page, found {n}; "
                         "dashboard.py's connect() changed -- update SOCK_RE")
    page = page.replace('href="/overlay"', 'href="overlay.html"')
    page = page.replace('href="/"', 'href="index.html"')
    page = re.sub(r"<title>[^<]*</title>", f"<title>{title}</title>", page, count=1)
    for old, new in WORDING:
        page = page.replace(old, new)
    btn = RATE_BTN.format(btn=" btn" if 'class="kv btn"' in page else "")
    if page.count('<div id="dot"></div>') != 1:
        raise SystemExit("expected one header status dot -- update the rate button anchor")
    page = page.replace('<div id="dot"></div>', btn + '<div id="dot"></div>')
    page = page.replace("</style>", "  #hzb{cursor:pointer;user-select:none}\n"
                        "  #hzb:hover span{color:#fff}\n</style>", 1)
    inject = f"<script>\nconst CFG = {cfg_js};\n{engine_js}\n</script>\n"
    i = page.index("<script>")
    page = page[:i] + inject + page[i:]
    i = page.rindex("</body>")
    return page[:i] + RATE_JS + page[i:]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(HERE, "static"))
    ap.add_argument("--hz", type=float, default=d.PUSH_HZ)
    ap.add_argument("--interval", type=float, default=1.5)
    ap.add_argument("--ytd-base", type=float, default=None,
                    help="ES year-start level for the ytd view (Yahoo has no CORS)")
    for f in ("spy", "iopen", "pperp", "txyz", "brokers"):
        ap.add_argument(f"--no-{f}", action="store_true")
    args = ap.parse_args()

    if args.ytd_base is None:          # resolve it now, while we have a server-side fetch
        try:
            ft.bootstrap_reference()
            args.ytd_base = ft.REF.get("es_ytd_base")
        except Exception:
            pass

    with open(os.path.join(HERE, "static_engine.js"), encoding="utf-8") as fh:
        engine = fh.read()
    cfg_js = json.dumps(config(args), separators=(",", ":")).replace("</", "<\\/")
    os.makedirs(args.out, exist_ok=True)
    for fname, page, title in (("index.html", d.PAGE, "ES track (static)"),
                               ("overlay.html", d.OVERLAY, "ES overlay (static)")):
        path = os.path.join(args.out, fname)
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(convert(page, cfg_js, engine, title))
        print(f"  wrote {path}")


if __name__ == "__main__":
    main()
