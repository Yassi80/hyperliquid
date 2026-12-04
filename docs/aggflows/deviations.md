# Aggregated Flows — deviations from the spec

Live responses win over the spec (spec §3). Each entry: what the spec says, what the live API
or the existing app actually does, and what we do.

## 2026-11-25 (Phase 0, live calls from the owner's Mac)

### OKX `/api/v5/public/funding-rate`
- Spec: fields `fundingRate, fundingTime, nextFundingTime`; interval = `(nextFundingTime − fundingTime) / 3.6e6`.
- Live (BTC-USDT-SWAP): `fundingTime` is the **upcoming** settlement (not the last one),
  `nextFundingTime` is the one after it, and there is also `prevFundingTime`.
  `fundingRate` is the rate for the current (unsettled) period; `settFundingRate` is the last
  settled rate. Example: `prevFundingTime=…593600000`, `fundingTime=…622400000`,
  `nextFundingTime=…651200000` (8h steps).
- We do: interval from `nextFundingTime − fundingTime` (still 8h, formula holds);
  `funding_rate = fundingRate` (current period, comparable to Binance `lastFundingRate` and
  Bybit `fundingRate`, which are also the current period's rate); `next_funding_ms = fundingTime`.

### OKX `/api/v5/public/open-interest`
- Live response also has `oiUsd`. We still compute `oi_usd = oiCcy × markPx` as the spec
  says, for consistency across venues.

### OKX `/api/v5/market/candles` (for V2)
- Returns unlabelled arrays: `[ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm]`.
  `volCcyQuote` is index 7.

### Bybit spot ZEC
- `BYBIT:ZECUSDT-SPOT` → `retCode 10001 "Not supported symbols"`. Dropped from the market list.

### Binance HYPEUSDT funding interval
- `/fapi/v1/fundingInfo` lists HYPEUSDT with `fundingIntervalHours: 4` (BTC/ETH/SOL/ZEC: 8).
  Confirms the spec's rule to read the interval rather than assume 8h.

## Existing-app conventions that override the spec

### Config format
- Spec: `config/aggflows.yaml`.
- App: TOML parsed by msgspec (`/etc/hlflows/hlflows.toml`); no YAML dependency.
- We do: an `[aggflows]` section in `hlflows.toml` with the spec's fields (spec §3, "match
  the existing config style").

### Infra location
- Spec: everything under `/opt/aggflows/`, including data.
- App: code / config / data are split (`/opt`, `/etc`, `/var/lib`), and `/opt/hlflows` is
  wiped on every deploy.
- We do: compose project in `/opt/aggflows`, config in `/etc/aggflows`, data in
  `/var/lib/aggflows/{influx,aggr-products}`; source files in the repo under `deploy/aggflows/`.

## 2026-12-04 (Phase 1, aggr-server source at aed6102)

### `/historical` mixes two row formats
- Spec §5.1: response is `{format:'point', columns:{...}, results:[[...], ...]}`, time in epoch
  seconds; "not-yet-resampled bars are appended to responses whose `to` is recent".
- Source (`src/storage/influx.js` `fetch` → `appendPendingBarsToResponse` → `getPendingBars`):
  when `to > now − influxResampleInterval` (60s), the server appends its **pending bars** —
  the ones not yet written to InfluxDB — as **objects** `{time, market, open, high, low, close,
  vbuy, vsell, cbuy, csell, lbuy, lsell}` with `time` in **ms** and at the **10s base
  timeframe**, whatever timeframe was requested. Stored rows stay arrays at the requested
  timeframe (time in s). If InfluxDB returned nothing, `columns` is `{}` and only objects come back.
  Pending bars with no trade (`close === null`, e.g. liquidation-only) are skipped.
- Also: stored rows for a bar with liquidations but no trades have null `vbuy/vsell/cbuy/csell`.
- We do (Phase 3): the interface accepts both shapes, re-buckets pending 10s bars into the
  requested timeframe, treats nulls as 0 only for liquidation-only bars, and marks a bar
  `complete` only once `bar_close + 2 × influxResampleInterval ≤ now` (resampling runs every
  60s and writes are flushed every 10s, so a just-closed bar may still be missing its tail).

### `/historical` origin check
- No `Origin` header is fine: the server compares the string `"undefined"` against
  `origin: '.*'`. Local curl/httpx calls need no extra headers.

### An unknown symbol crashes aggr-server (patched)
- Spec §5.1: "An unknown symbol is only logged at debug level".
- Source: `Exchange.link()` throws `"<pair> did NOT match with any existing symbol"`.
  `getProductsAndConnect` calls the async `link()` inside a try/catch without `await`, so
  the error escapes as an unhandled promise rejection and **Node 20 exits**. With
  `restart: unless-stopped` that is a crash loop that stops collection for every market.
  Found in the local test run (2026-12-04) with `BYBIT:SOLUSDT`.
- We do: `deploy/aggflows/patches/0001-…patch` catches the rejection (`link(pair).catch(…)`),
  so a bad or delisted symbol is logged and skipped. Same patch `await`s `formatProducts`,
  which 0002 needs.

### Bybit product list stops at the first page (patched)
- Source: `bybit.js` fetches `instruments-info` for spot/linear/inverse once, without
  `limit` (default 500) and without following `nextPageCursor`. Bybit linear has 951
  instruments (2026-12-04), so everything after "MAGMA…" alphabetically — including
  **SOLUSDT and ZECUSDT** — was missing and could not be subscribed.
- We do: `deploy/aggflows/patches/0002-…patch` requests `limit=1000` and follows
  `nextPageCursor`. Bybit's product count went from 1016 to 1467.
- Patches are applied by `setup-aggflows.sh` on top of the pinned commit aed6102 on every
  deploy (the checkout is reset first). Worth reporting upstream.

## Phase 3: interface choices the spec leaves open

### Return types
- Spec 7.2: functions return "rows"; get_oi_funding has "per venue {oi_base, oi_usd,
  funding_8h, ok}".
- We do: polars DataFrames (as `hlflows.data` does). Per-venue values are flat columns
  `oi_usd_<venue>` etc. rather than nested dicts, so the dashboard can plot them directly.
  get_event_snapshot returns a plain dict (JSON-able).

### "Reports" for thin markets
- Spec: a thin market reports a bar if "its last trade was within its threshold".
- We do: the last trade time is taken as the close of the market's last bar with trades,
  at the requested timeframe (an upper bound, exact to the bar). Measured against the bar's
  close, or now for the forming bar. Threshold `thin_silence_min` = 60 (spec 9).

### Snapshot windows end at the settled minute; window quality uses silence
- Spec: "trailing CLOSED bars ending at or before ts_ms"; quality lists missing markets.
- We do:
  - Windows end at `min(ts, now − 2 min)` floored to the minute, returned as
    `window_end_ms`. A live call would otherwise always include minutes aggr-server
    hasn't resampled yet.
  - The windows are built from 1m bars. A market is missing from a window if it went
    silent inside it, using the alert thresholds of spec 9 (10 min, 60 for thin markets).
  - Per-minute "reports" would flag any market that had a single trade-less minute in 24h.

### OI "at" a moment
- We do: a venue's OI at time T is its latest ok poll for a minute that had ended by T, and
  at most 2 minutes old. Older or failed polls mean the venue is missing (quality flag), not
  carried forward. In get_oi_funding a venue's bar value is its last ok poll in the bar.

### HL liquidations
- Spec 10: HL liquidations are absent (aggr's HL connector doesn't flag them).
- We do: `liq_*` stays aggr-only (HL = 0) exactly as specified. The recorder's own,
  partial HL liquidations are offered separately: `get_hl_liquidations()` and the snapshot
  fields `hl_liq_long_usd_partial` / `hl_liq_short_usd_partial`.

### HL ZEC OI and funding
- Spec 7.2: HL OI/funding come from the existing collector. It doesn't record ZEC.
- We do: ZEC's `hl` venue is reported missing (quality flag) until it's added to the
  recorder's coins or to the poller.

### Binance liquidations stream path
- Binance serves `forceOrder` streams on `wss://fstream.binance.com/market/ws`; the old
  `/ws` path connects but stays silent (checked 2026-12-04). aggr-server aed6102 already
  uses `/market/ws` (that commit is "restore USDⓈ-M liquidations"), so no change was needed.

## Phase 4: dashboard choices the spec leaves open

### Spot HL basket on the panels
- Spec 8 lists spot_cex, perp_cex and perp_hl.
- We do: the same, plus spot_hl where an asset has one (HYPE). HL spot is HYPE's main spot
  market, so leaving it out would misstate HYPE's spot flow. BTC shows the three spec baskets.

### Timeframes
- Spec 8: "1h bars" for the delta panel.
- We do: the panels follow the dashboard's timeframe picker (15m, 1h, 4h, 1d; 1h is the
  page's default), over the same 200-bar window as the HL charts.

### Partial data on the charts
- Partial delta bars are drawn faded; a CVD line turns dotted from the first bar that is
  partial or has no data since its anchor (`partial_since_anchor`). The readout names the
  markets missing from each bar.
- The quality badge counts markets and OI venues in the **last closed** bar of the selected
  timeframe (the open bar is always short of some markets early on).

### Liquidations panel
- From the perp baskets via aggr-server only (Binance, Bybit, OKX). The recorder's partial
  HL liquidations stay on the HL chart above, as before; they are not mixed in here.
