/* static_engine.js -- futures_tracker + dashboard.payload(), in the browser.

The static dashboard has no server: this file opens every venue's public feed
straight from the page and builds the same push message dashboard.py sends over
/ws, so the tile and overlay UIs run unchanged. build_static.py inlines it into
static/index.html and static/overlay.html together with CFG, a JSON dump of the
venue tables in futures_tracker.py (one source of truth for symbols and URLs).

What a browser cannot reach, and so is missing here (see build_static.SKIP):
  TV, TV-*   data.tradingview.com answers 403 to any Origin but its own
  KALSHI     external-api.kalshi.com answers 403 to a foreign Origin
  PX-US500   PrimeXBT's bars endpoint sends no CORS header
Eightcap's config call has no CORS either, so its socket URL is fetched once
at build time and embedded (CFG.EC_WS).

Anchor tape: with TradingView gone, the ES level everything is scaled to is
impliedopen's inputs.futures_price (Yahoo ES=F), paired with each class's quote
at meta.futures_market_time -- the same time-aligned, per-print EMA that
futures_tracker.learn_anchors() runs against TV.
*/
'use strict';
const ENGINE = (() => {
  const C = CFG;
  const TAPE = 'IMPLIEDOPEN';
  const now = () => (performance.timeOrigin + performance.now()) / 1000;
  const sleep = ms => new Promise(r => setTimeout(r, ms));

  // ------------------------------------------------------------- utilities
  function num(v) {
    if (v == null) return null;
    if (typeof v === 'number') return Number.isFinite(v) ? v : null;
    const s = String(v).replace(/,/g, '').replace(/\+/g, '').trim();
    if (!s) return null;
    const f = Number(s);
    return Number.isFinite(f) ? f : null;
  }
  const epochOf = v => { v = num(v); return v == null ? null : (v > 1e11 ? v / 1000 : v); };
  function epochUnit(v, unit = 'ms') {
    v = num(v);
    if (v == null) return null;
    if (v < 1e10) return v;
    return v / ({ns: 1e9, us: 1e6, ms: 1e3, s: 1}[unit] || 1e3);
  }
  const r2 = v => Math.round(v * 100) / 100;
  const fmt2 = v => v.toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
  const fmt0 = v => v.toLocaleString('en-US', {maximumFractionDigits: 0});
  const pyf = v => (v == null ? 'None' : String(v));
  function median(a) {
    const s = [...a].sort((x, y) => x - y), n = s.length;
    return n % 2 ? s[(n - 1) >> 1] : (s[n / 2 - 1] + s[n / 2]) / 2;
  }
  // index of the last [t, v] pair with t <= x, or -1
  function lastAtOrBefore(arr, x) {
    let lo = 0, hi = arr.length;
    while (lo < hi) { const m = (lo + hi) >> 1; if (arr[m][0] <= x) lo = m + 1; else hi = m; }
    return lo - 1;
  }
  function dig(obj, path) {
    for (const k of path || []) { if (obj == null) return null; obj = obj[k]; }
    return obj === undefined ? null : obj;
  }
  function findObj(node, key, value) {
    const want = String(value).toUpperCase();
    if (Array.isArray(node)) {
      for (const v of node) { const h = findObj(v, key, value); if (h) return h; }
    } else if (node && typeof node === 'object') {
      if (String(node[key] ?? '').toUpperCase() === want) return node;
      for (const v of Object.values(node)) { const h = findObj(v, key, value); if (h) return h; }
    }
    return null;
  }
  async function gunzip(buf) {
    const s = new Blob([buf]).stream().pipeThrough(new DecompressionStream('gzip'));
    return new Response(s).text();
  }

  // ------------------------------------------------------------ source state
  const S = {};
  function src(name) {
    return S[name] || (S[name] = {
      price: null, exch_ts: null, recv_ts: null, lat_ms: null, note: '', ok: 0, err: 0,
      last_err: null, ticks: [], samples: [], changes: 0, extra: {}, xfer: [], chg_xts: null});
  }
  let CHANGED = true;            // anything published or failed since the last push
  function publish(name, price, exch_ts, lat_ms, note, extra, t) {
    CHANGED = true;
    const st = src(name);
    t = t || now();
    const prev = st.price;
    extra = extra || {};
    st.ok++; st.recv_ts = t; st.lat_ms = lat_ms ?? null; st.note = note || '';
    const keep = {};
    for (const [k, v] of Object.entries(st.extra))
      if (k.startsWith('prev_') && v != null && extra[k] == null) keep[k] = v;
    st.extra = Object.assign(keep, extra);
    if (price != null) {
      st.price = price;
      st.exch_ts = exch_ts || null;
      if (exch_ts) {
        st.xfer.push(t - exch_ts);
        if (st.xfer.length > 400) st.xfer.splice(0, 200);
      }
      st.samples.push([t, price]);
      if (st.samples.length > 40000) st.samples.splice(0, 10000);
      if (prev == null || Math.abs(price - prev) > 1e-9) {
        st.changes++;
        st.chg_xts = exch_ts || null;
        st.ticks.push([t, price]);
        if (st.ticks.length > 20000) st.ticks.splice(0, 5000);
      }
    }
    return prev;
  }
  function fail(name, err) {
    CHANGED = true;
    const st = src(name);
    st.err++;
    st.last_err = String(err && err.message ? err.message : err).slice(0, 180);
    st.recv_ts = now();
  }
  function xferS(name) {
    const xs = src(name).xfer.slice(-300).sort((a, b) => a - b);
    if (!xs.length) return null;
    const est = Math.max(0, xs[Math.floor(xs.length * 0.1)]);
    return est <= C.XFER_MAX ? Math.round(est * 1000) / 1000 : null;
  }
  function pxAt(name, t) {
    const s = src(name).samples;
    if (!s.length || s[0][0] > t) return null;
    const i = lastAtOrBefore(s, t);
    return i >= 0 ? s[i][1] : null;
  }

  // -------------------------------------------------------------- transport
  async function http(url, opts = {}, timeout = 10) {
    const ac = new AbortController();
    const tm = setTimeout(() => ac.abort(), timeout * 1000);
    const t0 = performance.now();
    try {
      const r = await fetch(url, {...opts, signal: ac.signal, cache: 'no-store'});
      const body = await r.text();
      return {status: r.status, headers: r.headers, lat: performance.now() - t0, t: now(),
              json: () => JSON.parse(body)};
    } finally {
      clearTimeout(tm);
    }
  }
  const postJSON = (url, obj, timeout) =>
    http(url, {method: 'POST', headers: {'Content-Type': 'application/json'},
               body: JSON.stringify(obj)}, timeout);

  // Fixed-rate poll with 429 backoff -- futures_tracker.Pacer.
  function loop(base, body, cap = 30) {
    const p = {base, period: base, next: now()};
    p.check = r => {
      if (r.status === 429) {
        p.period = Math.min(cap, p.period * 2);
        const ra = parseFloat(r.headers.get('retry-after')) || 0;
        p.next = Math.max(p.next, now() + ra);
        throw new Error(`429 rate limited, polling every ${p.period}s`);
      }
      if (r.status >= 400) throw new Error(`HTTP ${r.status}`);
      p.period = Math.max(p.base, p.period * 0.8);
    };
    (async () => {
      for (;;) {
        try { await body(p); } catch (e) { /* body reports its own failures */ }
        p.next += p.period;
        const t = now();
        if (p.next < t) p.next = t;
        await sleep((p.next - t) * 1000);
      }
    })();
  }

  // Reconnecting socket. `ka` = [seconds, frame] keepalive; a socket silent for
  // `silent` seconds is torn down and rebuilt (half-open after a network change).
  const SOCKS = [];
  let STOPPED = false;
  // Chrome caps live websockets per renderer (~30), and a same-origin
  // navigation or reload does not release the old page's sockets for tens of
  // seconds -- every new handshake then dies at once with 1006. Closing them
  // ourselves on pagehide frees the slots immediately.
  addEventListener('pagehide', () => {
    STOPPED = true;
    for (const s of SOCKS) { try { s.ws && s.ws.close(1000); } catch (e) {} }
  });
  addEventListener('pageshow', ev => { if (ev.persisted) location.reload(); });
  function openSock(o) {
    const names = o.names || [o.name];
    const failAll = e => names.forEach(n => fail(n, e));
    const rec = {name: names.join(','), url: o.url, ws: null, opens: 0, fails: 0};
    SOCKS.push(rec);
    // Chrome throttles websocket handshakes when many fail at once (seen right
    // after navigating away from a page that held ~25 sockets): a fixed 3 s
    // retry kept every socket failing for ~30 s. Back off exponentially with
    // jitter instead, and reset once a socket opens.
    const retry = () => {
      const s = Math.min(30, 2 * 2 ** Math.min(rec.fails++, 4));
      setTimeout(start, s * (0.5 + Math.random()) * 1000);
    };
    function start() {
      if (STOPPED) return;
      let ws, kaT = null, wdT = null, lastMsg = now();
      try { ws = new WebSocket(o.url); } catch (e) { failAll(e); retry(); return; }
      rec.ws = ws;
      if (o.binary) ws.binaryType = 'arraybuffer';
      ws.onopen = () => {
        rec.opens++;
        rec.fails = 0;
        lastMsg = now();
        try { o.open && o.open(ws); } catch (e) { failAll(e); }
        if (o.ka) kaT = setInterval(() => { if (ws.readyState === 1) ws.send(o.ka[1]); },
                                    o.ka[0] * 1000);
      };
      ws.onmessage = ev => {
        const t = now();
        lastMsg = t;
        try { o.msg(ev.data, t, ws); } catch (e) { failAll(e); }
      };
      ws.onclose = ev => {
        clearInterval(kaT); clearInterval(wdT);
        if (STOPPED) return;
        failAll(`socket closed ${ev.code}${ev.reason ? ' ' + ev.reason : ''}`);
        retry();
      };
      const silent = o.silent || C.WS_SILENT_S;
      wdT = setInterval(() => {
        if (now() - lastMsg > silent) { lastMsg = now(); try { ws.close(); } catch (e) {} }
      }, 5000);
    }
    setTimeout(start, SOCKS.length * 60);          // stagger the opening handshakes
  }

  // ------------------------------------------------------- SPY-complex sockets
  function spyPub(sp, px, ts, note, extra, t) {
    if (px != null) publish(sp.name, px, ts, null, `${sp.tag} ${note}`.slice(0, 46), extra, t);
  }
  function spyHandle(sp, j, t) {
    const k = sp.kind;
    if (k === 'bitget') {
      for (const d of j.data || [])
        spyPub(sp, num(d.lastPr), epochOf(d.ts), `ws bid ${pyf(num(d.bidPr))}`,
               {bid: num(d.bidPr), ask: num(d.askPr)}, t);
    } else if (k === 'mexc') {
      const d = j.data;
      if (d && typeof d === 'object' && !Array.isArray(d))
        spyPub(sp, num(d.lastPrice), epochOf(d.timestamp), 'ws tick',
               {index: num(d.indexPrice)}, t);
    } else if (k === 'htx') {
      if (String(j.ch || '').endsWith('.detail')) {
        const tk = j.tick || {};
        spyPub(sp, num(tk.close), epochOf(j.ts || tk.ts), 'ws detail', {}, t);
      }
    } else if (k === 'deribit') {
      const d = (j.params || {}).data || {};
      spyPub(sp, num(d.last_price), epochOf(d.timestamp), `ws mark ${pyf(num(d.mark_price))}`,
             {index: num(d.index_price)}, t);
    } else if (k === 'okx') {
      for (const d of j.data || [])
        spyPub(sp, num(d.last), epochOf(d.ts), `ws bid ${pyf(num(d.bidPx))}`,
               {bid: num(d.bidPx), ask: num(d.askPx)}, t);
    } else if (k === 'gate') {
      const res = j.result;
      for (const d of Array.isArray(res) ? res : res ? [res] : [])
        if (d && typeof d === 'object' && d.contract === subKey(sp))
          spyPub(sp, num(d.last), epochOf(j.time_ms || d.time_ms),
                 `ws mark ${pyf(num(d.mark_price))}`, {index: num(d.index_price)}, t);
    } else if (k === 'phemex') {
      const d = j.spot_market24h || {};
      if (String(d.symbol || '').toUpperCase() !== C.PHEMEX_SPOT) return;
      const sc = v => (v ? v / 1e8 : null);
      const bid = sc(num(d.bidEp)), ask = sc(num(d.askEp));
      spyPub(sp, sc(num(d.lastEp)), epochUnit(j.timestamp, 'ns'), `ws bid ${pyf(bid)}`,
             {bid, ask, index: sc(num(d.indexEp))}, t);
    }
  }
  // Instruments that share a venue endpoint share one socket (17 rows -> 7
  // sockets), so a message is routed by the instrument it names.
  function subKey(sp) {
    const s = Array.isArray(sp.sub) ? sp.sub[0] : sp.sub;
    switch (sp.kind) {
      case 'bitget': case 'okx': return s.args[0].instId;
      case 'mexc': return s.param.symbol;
      case 'htx': return s.sub;
      case 'gate': return s.payload[0];
      default: return '*';
    }
  }
  function msgKey(kind, j) {
    switch (kind) {
      case 'bitget': case 'okx': return (j.arg || {}).instId;
      case 'mexc': return j.symbol;
      case 'htx': return j.ch;
      default: return '*';
    }
  }
  function spyText(group, raw, t, ws) {
    if (!raw || raw === 'pong') return;
    let j;
    try { j = JSON.parse(raw); } catch (e) { return; }
    if (!j || typeof j !== 'object' || Array.isArray(j)) return;
    if ('ping' in j) { ws.send(JSON.stringify({pong: j.ping})); return; }   // HTX keepalive
    const kind = group[0].kind;
    if (kind === 'gate') { group.forEach(sp => spyHandle(sp, j, t)); return; }  // per-item filter
    const key = msgKey(kind, j);
    for (const sp of group) if (key === '*' || subKey(sp) === key) spyHandle(sp, j, t);
  }
  function spySocket(group) {
    const kind = group[0].kind, ka = C.WS_KEEPALIVE[kind];
    const names = group.map(sp => sp.name);
    let q = Promise.resolve();            // keep gzip frames in arrival order
    openSock({
      names, url: group[0].url, binary: kind === 'htx', ka: ka || null,
      open: ws => {
        for (const sp of group)
          for (let m of Array.isArray(sp.sub) ? sp.sub : [sp.sub]) {
            m = {...m};
            if (kind === 'gate') m.time = Math.floor(now());
            ws.send(JSON.stringify(m));
          }
      },
      msg: (raw, t, ws) => {
        if (typeof raw !== 'string') {
          q = q.then(() => gunzip(raw)).then(s => spyText(group, s, t, ws))
               .catch(e => names.forEach(n => fail(n, e)));
          return;
        }
        spyText(group, raw, t, ws);
      },
    });
  }

  // ------------------------------------------------------------- REST venues
  function arcusSpy(j) {
    for (const m of (j || {}).markets || [])
      if (String(m.marketDisplayName || '').toUpperCase() === 'SPY-USD') return m;
    return {};
  }
  function spyRest() {
    const groups = {};
    for (const sp of C.REST_SPY) (groups[sp.url] = groups[sp.url] || []).push(sp);
    for (const [url, specs] of Object.entries(groups)) {
      loop(C.REST_EVERY[url] ?? C.INTERVAL, async p => {
        let r, j;
        try { r = await http(url); p.check(r); j = r.json(); }
        catch (e) { specs.forEach(sp => fail(sp.name, e)); return; }
        for (const sp of specs) {
          try {
            const base = sp.pick === 'arcus' ? arcusSpy(j)
                       : sp.pick_key ? (j[sp.pick_key] || {})
                       : sp.find ? (findObj(j, sp.find[0], sp.find[1]) || {}) : j;
            const px = num(dig(base, sp.price));
            const ts = sp.ts ? epochUnit(dig(base, sp.ts), sp.unit || 'ms') : null;
            publish(sp.name, px, ts, r.lat, `${sp.tag} rest` + (ts ? '' : ' (no venue ts)'),
                    {prev_day: sp.prev ? num(dig(base, sp.prev)) : null}, r.t);
          } catch (e) { fail(sp.name, e); }
        }
      });
    }
  }

  function wmedian(rows) {
    rows = [...rows].sort((a, b) => a[0] - b[0] || a[1] - b[1]);
    const half = rows.reduce((s, r) => s + r[1], 0) / 2;
    let acc = 0;
    for (const [v, w] of rows) { acc += w; if (acc >= half) return v; }
    return rows[rows.length - 1][0];
  }
  function dexPools(pairs, addr) {
    const out = [];
    for (const p of pairs || []) {
      const base = String(((p.baseToken || {}).address) || '').toLowerCase();
      if (base !== addr.toLowerCase()) continue;
      const px = num(p.priceUsd);
      if (px == null || px <= 0) continue;
      const vol = num((p.volume || {}).h24) || 0;
      const liq = num((p.liquidity || {}).usd) || 0;
      const tx = Object.values(((p.txns || {}).h24) || {}).reduce((s, v) => s + (parseInt(v) || 0), 0);
      const pct = num((p.priceChange || {}).h24);
      out.push([px, pct, Math.max(vol + 0.01 * liq, 1), vol, tx]);
    }
    return out;
  }
  function dexPrice(pairs, addr) {
    const pools = dexPools(pairs, addr);
    if (!pools.length) return [null, 0, 0];
    return [wmedian(pools.map(p => [p[0], p[2]])), pools.length,
            pools.reduce((s, p) => s + p[3], 0)];
  }
  function dexPrevPx(pairs, addr, pxNow) {
    const pools = dexPools(pairs, addr).filter(p => p[1] != null && p[1] > -100);
    if (!pools.length) return null;
    if (pools.reduce((s, p) => s + p[3], 0) < C.DEX_MIN_VOL24 ||
        pools.reduce((s, p) => s + p[4], 0) < C.DEX_MIN_TXNS24) return null;
    const pct = wmedian(pools.map(p => [p[1], p[2]]));
    const px = pxNow || dexPrice(pairs, addr)[0];
    return px ? px / (1 + pct / 100) : null;
  }
  function dexFeed() {
    const BASE = 'https://api.dexscreener.com/latest/dex/tokens/';
    loop(Math.max(2, C.INTERVAL * 2), p => Promise.all(C.DEX_SPY.map(async sp => {
      try {
        const r = await http(BASE + sp.addr);
        p.check(r);
        const pairs = (r.json() || {}).pairs;
        const [px, n, vol] = dexPrice(pairs, sp.addr);
        publish(sp.name, px, null, r.lat,
                px != null ? `${sp.tag} dex ${n} pools $${fmt0(vol)}/24h`
                           : `${sp.tag} dex (no live pools)`,
                {prev_day: dexPrevPx(pairs, sp.addr, px)}, r.t);
      } catch (e) { fail(sp.name, e); }
    })));
  }

  // fallback basis (futures_tracker.iopen_carry_basis), ES contract minus implied
  // cash open: the pair's
  // own difference on weekdays; in weekend mode its "futures" is a cash proxy,
  // so the carry to the ES expiry is rebuilt from its rate/dividend inputs
  function iopenBasis(fut, io, inputs, meta) {
    if (io == null) return null;
    const tte = num(inputs.time_to_expiry_days);
    if (fut != null && tte) return r2(fut - io);
    const r = num(inputs.risk_free_rate), q = num(inputs.dividend_yield) || 0;
    const days = (Date.parse(meta.expiry) - Date.now()) / 864e5;
    if (r == null || !(days > 0)) return null;
    return r2(io * (Math.exp((r - q) * days / 365) - 1));
  }

  // SPX close + the ES settle from the same bell, from CNBC (CORS-open), for
  // the implied-open view: futures_tracker.close_anchor_from, line for line
  const CLOSE = {spx: null, es: null, t: null};
  function closeAnchor() {
    const f = v => (v == null || v === '') ? null : num(String(v).replace(/,/g, ''));
    loop(C.CLOSE_EVERY ?? 600, async p => {
      try {
        const r = await http(C.CLOSE_URL);
        p.check(r);
        const q = {};
        for (const x of r.json().FormattedQuoteResult.FormattedQuote) q[x.symbol] = x;
        const es = q['@SP.1'] || {}, spx = q['.SPX'] || {};
        const settle = f(es.settlePrice), sdate = es.settleDate;
        if (settle == null || !sdate) return;
        const close = spx.last_time === sdate ? f(spx.last) : f(spx.previous_day_closing);
        if (close != null) Object.assign(CLOSE, {spx: close, es: settle, t: sdate});
      } catch (e) { /* keep the last anchor; the view falls back to carry */ }
    }, 1800);
  }

  function impliedOpen() {
    loop(C.REST_EVERY[C.IOPEN_URL] ?? 3, async p => {
      try {
        const r = await http(C.IOPEN_URL);
        p.check(r);
        const j = r.json(), inputs = j.inputs || {}, meta = j.meta || {};
        const fut = num(inputs.futures_price), io = num(j.implied_open);
        const ch = num(j.implied_change), vix = num(meta.vix);
        let note = io != null ? `impl open ${fmt2(io)}` : 'implied open';
        if (ch != null) note += ` (${ch >= 0 ? '+' : ''}${ch.toFixed(2)})`;
        if (vix) note += ` VIX ${vix}`;
        const mt = Date.parse(meta.futures_market_time);
        publish(TAPE, fut, null, r.lat, note,
                {implied_open: io, implied_change: ch, carry_basis: iopenBasis(fut, io, inputs, meta),
                 spot: num(inputs.spot_price),
                 sigma_1d: num(j.sigma_1d), futures_ticker: meta.futures_ticker,
                 reported: j.timestamp, mkt_ts: Number.isFinite(mt) ? mt / 1000 : null}, r.t);
      } catch (e) { fail(TAPE, e); }
    });
  }

  // ----------------------------------------------------------- on-chain pools
  function poolFeed(sp) {
    let orient = null;
    const blk = new Map();
    const rpc = async (method, params, timeout = 10) => {
      const r = await postJSON(sp.http, {jsonrpc: '2.0', id: 1, method, params}, timeout);
      const j = r.json();
      if (j.error) throw new Error(j.error.message || 'rpc error');
      return j.result;
    };
    async function side() {
      if (orient == null) {
        const t0 = await rpc('eth_call', [{to: sp.pool, data: '0x0dfe1681'}, 'latest']);
        if (typeof t0 !== 'string' || t0.length < 42) throw new Error('token0() unavailable');
        orient = ('0x' + t0.slice(-40)).toLowerCase() === sp.base.toLowerCase();
      }
      return orient;
    }
    async function pub(hex, ts, how, t) {
      const s = Number(BigInt('0x' + hex));
      let px = null;
      if (s > 0 && s < 2 ** 160) {
        const b0 = await side();
        const d0 = b0 ? sp.dec_base : sp.dec_quote, d1 = b0 ? sp.dec_quote : sp.dec_base;
        const ratio = (s / 2 ** 96) ** 2 * 10 ** (d0 - d1);
        if (ratio > 0) {
          px = b0 ? ratio : 1 / ratio;
          if (!(px >= 10 && px <= 1e6)) px = null;
        }
      }
      if (px == null) { fail(sp.name, `implausible sqrtPriceX96 ${s}`); return; }
      publish(sp.name, px, ts, null, `${sp.tag} ${how}` + (ts ? '' : ' (no venue ts)'), {}, t);
    }
    let q = Promise.resolve();
    openSock({
      name: sp.name, url: sp.ws, silent: 120,
      // an idle pool is silent, not broken: a cheap call keeps traffic flowing
      ka: [30, JSON.stringify({jsonrpc: '2.0', id: 2, method: 'eth_chainId', params: []})],
      open: ws => {
        ws.send(JSON.stringify({jsonrpc: '2.0', id: 1, method: 'eth_subscribe',
                                params: ['logs', {address: sp.pool, topics: [C.SWAP_V3]}]}));
        rpc('eth_call', [{to: sp.pool, data: '0x3850c7bd'}, 'latest'])
          .then(r => (typeof r === 'string' && r.length >= 66)
                ? pub(r.slice(2, 66), null, 'slot0', now()) : null)
          .catch(e => fail(sp.name, e));
      },
      msg: (raw, t, ws) => {
        const m = JSON.parse(raw);
        if (m.id === 1 && m.error) { fail(sp.name, m.error.message || 'subscribe refused'); ws.close(); return; }
        const res = (m.params || {}).result || {};
        const data = String(res.data || '').slice(2);
        if (data.length < 192) return;
        const hex = data.slice(128, 192), bn = res.blockNumber;   // word 3 = sqrtPriceX96
        q = q.then(async () => {
          let ts = blk.get(bn);
          if (ts == null) {
            try {
              const b = await rpc('eth_getBlockByNumber', [bn, false], 6);
              ts = parseInt((b || {}).timestamp || '0x0', 16) || null;
            } catch (e) { /* keep the price, lose the stamp */ }
            if (ts) {
              blk.set(bn, ts);
              if (blk.size > 256) blk.delete(blk.keys().next().value);
            }
          }
          await pub(hex, ts, 'push', t);
        }).catch(e => fail(sp.name, e));
      },
    });
  }

  // ----------------------------------------------------- S&P perps (direct)
  async function polyPerp() {
    const N = 'POLY-PERP';
    let iid = null;
    while (iid == null) {
      try {
        const r = await http(C.PPERP_BASE + '/v1/info/instruments', {}, 12);
        for (const i of r.json()) {
          const sym = String(i.symbol || '').toUpperCase();
          const dsp = String(i.display_symbol || '').toUpperCase();
          if (sym === C.PPERP_SYMBOL.toUpperCase() || dsp.startsWith('USA500')) {
            iid = i.instrument_id; break;
          }
        }
      } catch (e) { fail(N, e); }
      if (iid == null) await sleep(10000);
    }
    const snap = async () => {
      try {
        const r = await http(`${C.PPERP_BASE}/v1/info/tickers?instrument_id=${iid}`, {}, 12);
        const t = (r.json() || [{}])[0] || {};
        const mark = num(t.mark_price), mid = num(t.mid_price);
        const px = mid || mark || num(t.last_price);
        if (px != null)
          publish(N, px, epochOf(t.timestamp), r.lat,
                  `rest mark ${pyf(mark)} idx ${pyf(num(t.index_price))}`,
                  {index_price: num(t.index_price), mark_price: mark,
                   open_interest: num(t.open_interest), funding_rate: num(t.funding_rate)}, r.t);
      } catch (e) { fail(N, e); }
    };
    snap();
    setInterval(snap, 20000);
    openSock({
      name: N, url: C.PPERP_WS, silent: 600,
      open: ws => ws.send(JSON.stringify({id: 1, req: 'sub', chs: [`bbo::${iid}`, `trades::${iid}`]})),
      msg: (raw, tr) => {
        let j;
        try { j = JSON.parse(raw); } catch (e) { return; }
        const ch = String(j.ch || ''), ts = j.ts, ets = j.ets;
        const xchg = (ts && ets) ? `${((ts - ets) / 1000).toFixed(3)}s` : 'unknown';
        if (ch.startsWith('bbo::')) {
          const d = j.data || {}, bp = num(d.bp), ap = num(d.ap);
          if (bp && ap)
            publish(N, (bp + ap) / 2, epochOf(ets) || epochOf(ts), null,
                    `bbo ${bp}/${ap} xchg ${xchg}`,
                    {bid: bp, ask: ap, spread: ap - bp, sequence: j.sq,
                     xchg_delay_ms: (ts && ets) ? ts - ets : null}, tr);
        } else if (ch.startsWith('trades::')) {
          for (const x of j.data || []) {
            const p = num(x.price);
            if (p != null)
              publish(N, p, epochOf(x.timestamp), null, `trade ${p} xchg ${xchg}`,
                      {last_trade: p, sequence: j.sq}, tr);
          }
        }
      },
    });
  }

  function tradeXyz() {
    const N = 'TRADEXYZ';
    const snap = async () => {
      try {
        const r = await postJSON(C.HL_INFO, {type: 'metaAndAssetCtxs', dex: C.TRADEXYZ_DEX}, 12);
        const [meta, ctxs] = r.json();
        const names = (meta.universe || []).map(u => u.name);
        const i = names.indexOf(C.TRADEXYZ_COIN);
        if (i < 0) { fail(N, `${C.TRADEXYZ_COIN} not on dex ${C.TRADEXYZ_DEX}`); return; }
        const ctx = ctxs[i] || {};
        const px = num(ctx.midPx) || num(ctx.markPx) || num(ctx.oraclePx);
        if (px == null) return;
        const orc = num(ctx.oraclePx);
        publish(N, px, null, r.lat, `rest mid ${fmt2(px)}` + (orc ? ` oracle ${fmt2(orc)}` : ''),
                {mark: num(ctx.markPx), oracle: orc, prev_day: num(ctx.prevDayPx),
                 funding: num(ctx.funding), open_interest: num(ctx.openInterest),
                 day_volume: num(ctx.dayNtlVlm)}, r.t);
      } catch (e) { fail(N, e); }
    };
    snap();
    setInterval(snap, 20000);
    openSock({
      name: N, url: C.HL_WS, silent: 600,
      ka: [50, JSON.stringify({method: 'ping'})],
      open: ws => {
        for (const kind of ['bbo', 'trades'])
          ws.send(JSON.stringify({method: 'subscribe', subscription: {type: kind, coin: C.TRADEXYZ_COIN}}));
      },
      msg: (raw, t) => {
        let j;
        try { j = JSON.parse(raw); } catch (e) { return; }
        const ch = j.channel;
        if (ch === 'error') { fail(N, j.data); return; }
        const d = j.data || {};
        if (ch === 'bbo') {
          const lv = d.bbo || [];
          if (lv.length < 2) return;
          const bp = num((lv[0] || {}).px), ap = num((lv[1] || {}).px);
          if (bp && ap)
            publish(N, (bp + ap) / 2, epochOf(d.time), null, `bbo ${bp}/${ap}`,
                    {bid: bp, ask: ap, spread: ap - bp}, t);
        } else if (ch === 'trades') {
          for (const x of Array.isArray(d) ? d : [d]) {
            const p = num(x.px);
            if (p != null)
              publish(N, p, epochOf(x.time), null, `trade ${p}`,
                      {last_trade: p, side: x.side, size: num(x.sz)}, t);
          }
        }
      },
    });
  }

  // ------------------------------------------------------------- broker CFDs
  function capital() {
    const N = 'CAP-US500';
    openSock({
      name: N, url: C.CAP_WS, silent: 120, ka: [30, '{"event":"pusher:ping","data":{}}'],
      open: ws => ws.send(JSON.stringify({event: 'pusher:subscribe', data: {channel: C.CAP_CHANNEL}})),
      msg: (raw, t, ws) => {
        const j = JSON.parse(raw), ev = j.event;
        if (ev === 'pusher:ping') { ws.send('{"event":"pusher:pong","data":{}}'); return; }
        if (ev === 'pusher:error') { fail(N, JSON.stringify(j.data)); return; }
        if (ev !== 'bbo') return;
        const d = typeof j.data === 'string' ? JSON.parse(j.data) : (j.data || {});
        const bp = num(d.bid), ap = num(d.ask);
        if (bp && ap)
          publish(N, (bp + ap) / 2, epochOf(d.ts), null, `bbo ${bp}/${ap}`,
                  {bid: bp, ask: ap, spread: ap - bp, bid_size: num(d.bidV), ask_size: num(d.askV)}, t);
      },
    });
  }

  function eightcap() {
    const N = 'EC-SPX500';
    if (!C.EC_WS) { fail(N, 'no socket URL embedded at build time'); return; }
    let off = null;            // MT server clock - UTC, whole hours
    openSock({
      name: N, url: C.EC_WS,
      open: ws => ws.send(JSON.stringify({symbols: [C.EC_SYMBOL]})),
      msg: (raw, t) => {
        const d = JSON.parse(raw);
        if (d.symbol !== C.EC_SYMBOL) return;
        const bp = num(d.bid), ap = num(d.ask);
        let ts = epochOf(d.timestamp_ms);
        if (ts != null) {
          if (off == null || Math.abs(ts - off - t) > 1800) off = Math.round((ts - t) / 3600) * 3600;
          ts -= off;
        }
        if (bp && ap)
          publish(N, (bp + ap) / 2, ts, null,
                  `bbo ${bp}/${ap}` + (off ? ` srv${off >= 0 ? '+' : ''}${(off / 3600).toFixed(0)}h` : ''),
                  {bid: bp, ask: ap, spread: ap - bp}, t);
      },
    });
  }

  function b2prime() {
    const N = 'B2-SPXUSD', RS = '\x1e';
    let subbed = false;
    openSock({
      name: N, url: C.B2_WS, silent: 120, ka: [15, '{"type":6}' + RS],
      open: ws => { subbed = false; ws.send(JSON.stringify({protocol: 'json', version: 1}) + RS); },
      msg: (raw, t, ws) => {
        if (!subbed) {                             // first frame is the '{}' handshake ack
          subbed = true;
          ws.send(JSON.stringify({type: 4, invocationId: '1', target: 'Tob',
                                  arguments: [[C.B2_MARKET]]}) + RS);
          return;
        }
        for (const part of String(raw).split(RS)) {
          if (!part) continue;
          const j = JSON.parse(part);
          if (j.type === 7 || (j.type === 3 && j.error)) {
            fail(N, `b2prime: ${j.error || 'closed'}`); ws.close(); return;
          }
          if (j.type !== 2) continue;
          for (const mk of (j.item || {}).markets || []) {
            if (mk.marketId !== C.B2_MARKET) continue;
            const bp = num(mk.bid), ap = num(mk.ask);
            if (bp && ap)
              publish(N, (bp + ap) / 2, null, null, `bbo ${bp}/${ap} (no venue ts)`,
                      {bid: bp, ask: ap, spread: ap - bp}, t);
          }
        }
      },
    });
  }

  function tradeNation() {
    const N = 'TN-US500';
    openSock({
      name: N, url: C.TN_WS, silent: 120, ka: [20, '2'],      // Engine.IO v3: client pings
      msg: (raw, t, ws) => {
        raw = String(raw);
        if (raw.startsWith('40')) { ws.send(`42["subscribe",${C.TN_QUOTE}]`); return; }
        if (!raw.startsWith('42')) return;
        const [ev, data] = JSON.parse(raw.slice(2));
        if (ev !== 'onFeedIn' || typeof data !== 'string') return;
        const f = data.split(',');
        if (f.length < 7 || f[0] !== String(C.TN_QUOTE)) return;
        const sell = num(f[1]), buy = num(f[2]), chg = num(f[3]);
        if (!(sell && buy)) return;
        const mid = num(f[6]) || (sell + buy) / 2;
        publish(N, mid, null, null, `bbo ${sell}/${buy} (no venue ts)`,
                {bid: sell, ask: buy, spread: buy - sell, day_high: num(f[4]), day_low: num(f[5]),
                 prev_close: chg != null ? mid - chg : null}, t);
      },
    });
  }

  // ------------------------------------------------------- anchors + levels
  const ANCHOR_CLASS = {};
  for (const [n, k] of Object.entries(C.ANCHORED)) (ANCHOR_CLASS[k] = ANCHOR_CLASS[k] || []).push(n);
  const ANCHOR = {}, ANCHOR_HOW = {}, ANCHOR_SEEN = {};
  for (const k in ANCHOR_CLASS) ANCHOR[k] = null;

  function learnAnchors() {
    const tape = src(TAPE), es = tape.price;
    if (!es) return;
    const ets = tape.extra.mkt_ts || tape.recv_ts;
    for (const [k, names] of Object.entries(ANCHOR_CLASS)) {
      let pxs = names.map(n => pxAt(n, ets)).filter(p => p);
      let how = 'aligned';
      if (!pxs.length) {
        if (ANCHOR_HOW[k] === 'aligned') continue;   // keep a good anchor rather than regress
        how = 'naive';                               // startup, until history covers the tape
        pxs = names.map(n => src(n).price).filter(p => p);
      }
      if (!pxs.length) continue;
      const stamp = `${ets}|${es}|${how}|${pxs.length}`;
      if (ANCHOR_SEEN[k] === stamp) continue;        // once per tape print
      ANCHOR_SEEN[k] = stamp;
      const m = es / median(pxs);
      ANCHOR[k] = (ANCHOR[k] == null || ANCHOR_HOW[k] !== how) ? m
                : (1 - C.ANCHOR_ALPHA) * ANCHOR[k] + C.ANCHOR_ALPHA * m;
      ANCHOR_HOW[k] = how;
    }
  }

  function consensus(levels) {
    const t = now(), live = {};
    for (const [name, row] of Object.entries(levels)) {
      const st = src(name);
      if (row.es == null || st.price == null || st.recv_ts == null) continue;
      if (t - st.recv_ts > C.CONSENSUS_FRESH_S) continue;
      if (st.exch_ts != null && t - st.exch_ts > C.TAPE_FRESH_S) continue;
      live[name] = row.es;
    }
    const vals = Object.values(live);
    if (!vals.length) return {px: null, n: 0, trimmed: {}, members: []};
    const med = median(vals), trimmed = {};
    for (const [n, v] of Object.entries(live)) if (Math.abs(v - med) > C.CONSENSUS_MAX_DEV) trimmed[n] = v - med;
    const keep = Object.entries(live).filter(([n]) => !(n in trimmed)).map(([, v]) => v);
    return {px: median(keep), n: keep.length, lo: Math.min(...keep), hi: Math.max(...keep),
            members: Object.keys(live).filter(n => !(n in trimmed)).sort(), trimmed};
  }

  function levelView() {
    learnAnchors();
    const t = now(), rows = {};
    for (const name of C.LEVEL) {
      const st = src(name);
      let es = st.price;
      if (name in C.ANCHORED) {
        const a = ANCHOR[C.ANCHORED[name]];
        es = (st.price != null && a != null) ? st.price * a : null;
      }
      rows[name] = {es, age: st.exch_ts ? t - st.exch_ts : null, lat: st.lat_ms, note: st.note,
                    xfer: xferS(name), ok: st.ok, err: st.err, dev: null};
    }
    const cons = consensus(rows);
    let refName = null, refPx = null;
    // futures_tracker.ranked_ref: first live venue in REF_RANK is the reference
    for (const name of C.REF_RANK) {
      const r = rows[name], st = src(name);
      if (!r || r.es == null || st.recv_ts == null || t - st.recv_ts > C.CONSENSUS_FRESH_S) continue;
      if (r.age != null && r.age > C.TAPE_FRESH_S) continue;
      refName = name; refPx = r.es;
      break;
    }
    if (refName == null) {
      const fresh = C.LEVEL.filter(n => rows[n].es != null && rows[n].age != null && rows[n].age <= C.TAPE_FRESH_S);
      const pool = fresh.filter(n => !(n in cons.trimmed));
      const cand = pool.length ? pool : fresh.length ? fresh : C.LEVEL;
      let best = 1e18;
      for (const name of cand) {
        const r = rows[name];
        if (r.es == null) continue;
        const a = r.age != null ? r.age : 1e18;
        if (a < best) { refName = name; refPx = r.es; best = a; }
      }
    }
    for (const name of C.LEVEL) {
      const r = rows[name];
      r.dev = (r.es != null && refPx != null) ? r.es - refPx : null;
    }
    return [rows, refName, refPx, cons];
  }

  function updPerMin(name) {
    const ticks = src(name).ticks, cut = now() - 60;
    let n = 0;
    for (let i = ticks.length - 1; i >= 0 && ticks[i][0] >= cut; i--) n++;
    return n;
  }

  // ------------------------------------------- dashboard.payload(), ported
  const CONS = [], MET = {}, PREV = {};
  function before(st, dt) {
    const s = st.samples;
    if (!s.length) return null;
    const i = lastAtOrBefore(s, now() - dt);
    return i >= 0 ? s[i][1] : null;
  }
  const scale = (es, q) => (es != null && q) ? es / q : null;
  function chg(st, es, dt) {
    const q = st.price, p0 = before(st, dt), k = scale(es, q);
    return (p0 == null || k == null) ? null : r2((q - p0) * k);
  }
  function prevClose(name, st) {
    for (const k of ['prev_day', 'prev_close', 'prev_close_price', 'prevDayPx']) {
      const v = st.extra[k];
      if (v) { PREV[name] = v; return v; }
    }
    return PREV[name] ?? null;
  }
  function day(name, st, es) {
    const q = st.price, p = prevClose(name, st), k = scale(es, q);
    return (p == null || k == null) ? null : r2((q - p) * k);
  }
  function consAt(t) {
    if (!CONS.length) return null;
    const i = lastAtOrBefore(CONS, t);
    return i >= 0 ? CONS[i][1] : CONS[0][1];
  }
  function metrics(st, es, t) {
    const k = scale(es, st.price), s = st.samples;
    if (k == null || s.length < 3) return null;
    const cut = t - C.MET_WIN;
    let i = s.length - 1;
    while (i > 0 && s[i - 1][0] >= cut) i--;
    const seg = s.slice(i);
    if (seg.length < 3) return null;
    let grid = [], lastS = null;
    for (const [ts, p] of seg) {
      const si = Math.trunc(ts);
      if (si !== lastS) { grid.push([si, p]); lastS = si; } else grid[grid.length - 1] = [si, p];
    }
    if (grid.length < 3) return null;
    if (grid.length > 600) {
      const stride = grid.length / 600, g = [];
      for (let j = 0; j < 600; j++) g.push(grid[Math.floor(j * stride)]);
      g.push(grid[grid.length - 1]);
      grid = g;
    }
    const steps = [];
    let sumSq = 0, nTrk = 0, prev = grid[0][1] * k;
    for (const [ts, p] of grid) {
      const v = p * k;
      if (Math.abs(v - prev) > 1e-9) { steps.push(Math.abs(v - prev)); prev = v; }
      const c = consAt(ts);
      if (c != null) { sumSq += (v - c) ** 2; nTrk++; }
    }
    const span = grid[grid.length - 1][0] - grid[0][0];
    if (span <= 0) return null;
    return [nTrk ? r2(Math.sqrt(sumSq / nTrk)) : null,
            Math.round(steps.reduce((a, b) => a + b, 0) * 60 / span * 10) / 10,
            steps.length ? r2(Math.max(...steps)) : 0,
            steps.length ? r2(median(steps)) : 0];
  }
  function metricsCached(name, st, es, t) {
    const hit = MET[name];
    if (hit && t - hit[0] < C.MET_EVERY) return hit[1];
    const v = metrics(st, es, t);
    if (v == null) return hit ? hit[1] : null;
    MET[name] = [t, v];
    return v;
  }

  const IOB = {basis: null, prev: null, src: null};
  function payload() {
    const [levels, refName, refPx, cons] = levelView();
    const t = now();
    if (cons.px != null) {
      CONS.push([t, cons.px]);
      while (CONS.length > 8 && t - CONS[0][0] > C.MET_WIN + 60) CONS.shift();
    }
    const rows = [];
    for (const name of C.LEVEL) {
      const r = levels[name], st = src(name), age = r.age;
      const rage = st.recv_ts ? t - st.recv_ts : null;
      const flag = (age != null && age > C.TAPE_FRESH_S) ? 'S' : (name in cons.trimmed ? 'O' : '');
      const first = st.samples.length ? st.samples[0][1] : null;
      const k = scale(r.es, st.price);
      const m = metricsCached(name, st, r.es, t) || [null, null, null, null];
      let note = r.note;
      if (st.err && st.price == null && st.last_err) note = `err: ${st.last_err}`;
      rows.push([
        name, r.es, r.dev, age, rage, r.lat, updPerMin(name), r.ok, r.err, flag, st.price,
        chg(st, r.es, 60), chg(st, r.es, 300),
        (first == null || k == null) ? null : r2((st.price - first) * k),
        day(name, st, r.es), (note || '').slice(0, 64), m[0], m[1], m[2], m[3], r.xfer,
        st.ticks.length ? Math.round(st.ticks[st.ticks.length - 1][0] * 1e4) / 1e4 : null,
        st.chg_xts,
      ]);
    }
    // fair-value basis and SPX prev close from impliedopen's own pair (see
    // dashboard.py _iopen_basis); the page's implied-open view uses them
    const io = src(TAPE), iox = io.extra || {};
    // basis measured at the last bell (CNBC settle, closeAnchor below), else
    // impliedopen's carry estimate until CNBC has answered
    const ca = CLOSE;
    if (ca.es != null && ca.spx != null) {
      IOB.basis = r2(ca.es - ca.spx); IOB.prev = ca.spx; IOB.src = 'close';
    } else {
      if (iox.carry_basis != null) { IOB.basis = iox.carry_basis; IOB.src = 'carry'; }
      if (iox.implied_open && iox.implied_change != null)
        IOB.prev = r2(iox.implied_open - iox.implied_change);
    }
    return {t, ref: refName, es: refPx, cons: cons.px, n: cons.n, ytdbase: C.YTD_BASE ?? null,
            iobasis: IOB.basis, spxprev: IOB.prev, iosrc: IOB.src, fields: C.FIELDS, rows};
  }

  // ------------------------------------------------------------ push rate
  // 'display' = push on every display frame that has new data (so the page
  // paints at up to the monitor's refresh), else a fixed number per second.
  // Pushes ride requestAnimationFrame either way, so each one lands right
  // before the page's own frame callback and is painted in the same frame:
  // this loop is registered when the engine script runs, ahead of the page
  // script's, and rAF runs callbacks in registration order.
  const RATES = ['display', 60, 30, 20, 10, 5, 2, 1];
  const RATE_KEY = 'es-static-rate';
  const IDLE_MS = 250;           // display mode still pushes this often, so ages tick
  const clients = new Set();
  let rate = C.PUSH_HZ, lastPush = 0;
  try {
    const q = new URLSearchParams(location.search).get('hz');
    const saved = q != null ? q : localStorage.getItem(RATE_KEY);
    if (saved != null) rate = saved === 'display' ? 'display' : (+saved || rate);
  } catch (e) { /* storage blocked: keep the build default */ }

  function push() {
    lastPush = performance.now();
    CHANGED = false;
    let msg;
    try { msg = JSON.stringify(payload()); } catch (e) { console.error('payload', e); return; }
    for (const c of clients) if (c.readyState === 1 && c.onmessage) c.onmessage({data: msg});
  }
  function tick(ts) {
    requestAnimationFrame(tick);
    if (!clients.size) return;
    const since = ts - lastPush;
    if (rate === 'display' ? (CHANGED || since >= IDLE_MS)
                           : since >= 1000 / rate - 4) push();   // 4 ms: frame-boundary slack
  }
  requestAnimationFrame(tick);
  // rAF stops in a hidden tab; keep the consensus history (trk) filling anyway
  setInterval(() => { if (clients.size && performance.now() - lastPush > 1000) push(); }, 1000);

  function setRate(r) {
    rate = r === 'display' ? 'display' : (+r || C.PUSH_HZ);
    try { localStorage.setItem(RATE_KEY, String(rate)); } catch (e) {}
    return rate;
  }

  // ------------------------------------------------------------------ start
  let started = false;
  function start() {
    if (started) return;
    started = true;
    const on = n => C.ENABLE[n] !== false;
    if (on('spy')) {
      const byUrl = {};
      for (const sp of C.WS_SPY) (byUrl[sp.url] = byUrl[sp.url] || []).push(sp);
      Object.values(byUrl).forEach(spySocket);
      spyRest();
      dexFeed();
      C.POOLS.forEach(poolFeed);
    }
    if (on('iopen')) impliedOpen();
    closeAnchor();
    if (on('pperp')) polyPerp();
    if (on('txyz')) tradeXyz();
    if (on('brokers')) { capital(); eightcap(); b2prime(); tradeNation(); }
  }

  return {
    S, ANCHOR, ANCHOR_HOW, SOCKS, payload, start, RATES, setRate,
    get rate() { return rate; },
    nextRate() { return setRate(RATES[(RATES.indexOf(rate) + 1) % RATES.length]); },
    attach(c) { clients.add(c); start(); },
    detach(c) { clients.delete(c); },
    // console helper: ENGINE.status() -> one row per venue, errors first
    status() {
      const t = now();
      return C.LEVEL.map(n => {
        const st = src(n);
        return {venue: n, price: st.price, ok: st.ok, err: st.err,
                rage: st.recv_ts ? +(t - st.recv_ts).toFixed(1) : null, last_err: st.last_err};
      });
    },
  };
})();

// Stands in for the page's `new WebSocket(.../ws)`: same events, fed by ENGINE.
class EngineSocket {
  constructor() {
    this.readyState = 0;
    this.onopen = this.onmessage = this.onclose = this.onerror = null;
    setTimeout(() => {
      this.readyState = 1;
      ENGINE.attach(this);
      if (this.onopen) this.onopen();
    }, 0);
  }
  send() { /* the page's perf reports have no server to go to */ }
  close() {
    if (this.readyState === 3) return;
    this.readyState = 3;
    ENGINE.detach(this);
    if (this.onclose) this.onclose();
  }
}
