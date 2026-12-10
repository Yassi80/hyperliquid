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

### Trades recovered after a reconnect came back short (patched)
- Found by V2, 2026-12-04: OKX dropped the websocket twice (18:00:22–18:01:02 and
  18:01:12–18:02:16 UTC; both times OKX stopped sending 40–60 s before closing with 1006).
  aggr-server refilled both gaps over REST, yet OKX BTC-USDT-SWAP was −11.5 / −18.2 / −5.7%
  and ETH-USDT-SWAP −21.0 / −44.3 / −3.2% vs OKX's candles for 18:00 / 18:01 / 18:02.
- Cause 1, OKX (`okex.js`): `history-trades` was paged by timestamp (`type=2&after=<oldest ts>`).
  One taker order fills many makers in the same millisecond, so every fill of a page's last
  millisecond beyond the 100-trade page was skipped. Measured on live minutes with
  aggr-server's own code: −13.9 to −21.9% of BTC-USDT-SWAP volume, −23.8% of ETH-USDT-SWAP.
  `patches/0003-…` pages by `tradeId` (`type=1`) after the first page.
- Cause 2, Binance (`binance.js`, `binance_futures.js`): same pattern with `aggTrades`
  (`startTime=<last ts + 1>`, 1000 per page): −0 to −2.7% of BTCUSDT futures volume per
  recovered minute. `patches/0004-…` pages by aggregate trade id (`fromId`), and on HTTP 429
  waits `Retry-After` and resumes (futures `aggTrades` costs weight 20 of 2400/min; at one
  request per 250 ms a recovery longer than ~2 min of BTC trades was cut off at the first
  429). Spot also no longer keeps trades at or after the reconnect time.
- Cause 3, storage (`influx.js`): a written 10 s bar stays in memory for 100 bars (16 min
  40 s). Recovery is sequential per exchange (one outage of 10 OKX markets took 10 min), and
  a trade recovered later than that rebuilt its bar from recovered trades alone and
  overwrote the stored point, dropping the live trades in it (only bars at the edges of a
  blackout hold both). `patches/0005-…` keeps them for 1 hour (~3 MB for 39 markets).
- Check: `deploy/aggflows/tests/recovery-live.js` runs each connector's recovery over closed
  minutes against the venues' candles (OKX BTC/ETH perps, Binance futures/spot BTC, and a
  forced 429): 5/5 exact with the patches.
- Not fixable here: Bybit's REST only returns the latest 1000 trades (no history paging), so
  a Bybit blackout with more trades than that stays short; Hyperliquid has no recovery;
  Coinbase pages by trade id already. Such minutes still count as "reporting".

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
- Spec 7.2: HL OI/funding come from the existing collector. It didn't record ZEC.
- Until 2026-12-06 ZEC's `hl` venue was reported missing. Since then ZEC is one of the
  recorder's default coins (owner's choice), so its OI, funding and trades are recorded.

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
- From the perp baskets via aggr-server only (Binance, Bybit, OKX; Bitget since 2026-12-06). The recorder's partial
  HL liquidations stay on the HL chart above, as before; they are not mixed in here.

## 2026-12-06: more venues than the spec's four

### Why
- Spec 2: "No attempt to match Coinglass's venue coverage. Four venues is the target."
- The owner asked why BTC has only 8 markets, and chose to add the larger venues aggr-server
  supports, for all five assets, with Bitget OI/funding.
- BTC 24h quote volume at 2026-12-05 ~23:00 UTC (venue tickers; the 8 markets collected until then
  covered 64% of spot and 75% of perp volume across the venues listed):

  | Market | 24h $B | Share |
  |---|---|---|
  | BINANCE_FUTURES:btcusdc | 9.5 | 7.6% of perps |
  | BITGET:BTCUSDT | 7.9 | 6.3% |
  | Gate.io BTC_USDT perp | 7.4 | 5.9% |
  | MEXC BTC_USDT perp | 6.2 | 4.9% |
  | Gate.io BTC_USDT spot | 1.9 | 8.7% of spot |
  | BINANCE:btcusdc | 1.4 | 6.2% |
  | MEXC BTCUSDT spot | 1.4 | 6.1% |
  | BITGET:BTCUSDT-SPOT | 1.2 | 5.6% |
  | KRAKEN:XBT/USD | 1.2 | 5.2% |

### What was added
- Per asset: BINANCE:<x>usdc, BINANCE_FUTURES:<x>usdc, BITGET:<X>USDT-SPOT, BITGET:<X>USDT,
  KRAKEN:<X>/USD (BTC is `XBT/USD` on Kraken). 25 markets; 64 in all. All five assets list
  all five markets (checked 2026-12-06).
- Bitget OI/funding in the poller (`venues.parse_bitget`): `/api/v2/mix/market/ticker`
  (`markPrice`, `holdingAmount` = OI in coin, the same number as `/open-interest` `size`)
  and `/current-fund-rate` (`fundingRate` of the running period, `fundingRateInterval` in
  hours, `nextUpdate`). Bitget HYPEUSDT settles every 4 h, the rest every 8 h (2026-12-06).
  Polled at +11 s; a config that sets `poll_offsets_s` without `bitget` gets the default.

### Left out on purpose
- **Gate.io and MEXC:** large reported volume, but much of it is widely held to be
  zero-fee or wash trading; adding it would make the CVD bigger, not better.
- **Coin-margined contracts** (still spec non-goal), Bitstamp (1.6% of spot), and the
  USDC markets of Bybit and OKX (under 1% each).
- **Binance USDC perp OI/funding:** `oi_venues` holds one symbol per venue, so OI and
  funding cover the USDT perps only; the USDC perp's flow is in perp_cex.

### Consequences
- **History:** no per-market start dates. Bars from before a market was deployed list it as
  missing (partial), exactly like bars before collection started; the CVD for an anchor
  before the deploy stays dotted until the anchor moves past it. OI totals jump when Bitget
  joins and are dotted before it.
- **Recovery after a reconnect:** Kraken spot refills from `/0/public/Trades` (checked
  exact by `recovery-live.js`, within Kraken's VWAP rounding); Binance USDC uses the
  patched Binance code (checked exact). Bitget's connector had no `getMissingTrades`;
  patch 0006 adds one (next section).
- **Bitget liquidation side (V4):** Bitget's `side` is the liquidated position's side, which
  aggr-server's connector flips into the forced order's side. Checked on 15 live messages
  (2026-12-05 23:06–23:13 UTC): every `sell` was priced above that minute's candle high
  and every `buy` below its low, i.e. at a short's / long's bankruptcy price. So `sell` ->
  `lbuy` -> liq_short, `buy` -> `lsell` -> liq_long; recorded in `v4-liquidations.js` (11/11).
- **Market ids with "/":** `KRAKEN:XBT/USD` must be percent-encoded in `/historical` URLs
  (aggr-server's route matches `[^/]*` on the raw path, then decodes). `AggrClient`,
  `validate.py` and `check.sh` encode each id.

## 2026-12-06: recovery for Bitget; Hyperliquid baskets from the recorder

### Bitget recovery (patch 0006)
- aggr-server only refills a blackout for connectors with `getMissingTrades`; `bitget.js`
  had none.
- `patches/0006-…` adds it: `/api/v2/{mix,spot}/market/fills-history` (public, newest
  first, up to 1000 per page, at least 3 days back), paged back by trade id (`idLessThan`)
  within [last trade received, reconnect]; trades emitted oldest first; HTTP 429 waits
  `Retry-After` (default 1 s) and resumes, up to 5 times. Coin-margined contracts are not
  refilled (not collected).
- Checked 2026-12-05: a minute rebuilt this way equals Bitget's candle quote volume
  (0.00000%, perp and spot, also 3 days back), and all 318 trades of a 20 s websocket
  recording were in the REST history with the same trade id and side. `recovery-live.js`:
  Bitget perp BTCUSDT (3 min), spot BTCUSDT (5 min) and HYPEUSDT with a forced 429, all exact.
- Once, the Binance futures BTCUSDT case of `recovery-live.js` came up −0.057% (23:40 UTC);
  replaying the same minutes afterwards was exact, and three more full runs passed 10/10.
  Binance's REST trade history was briefly behind its candles; a live recovery at that
  moment would have been as short.

### Hyperliquid: from the recorder, not aggr-server
- Spec 5.6: perp_hl = `HYPERLIQUID:<X>` (aggr-server).
- Hyperliquid has no public trade history (`recentTrades` returns the last 10 trades; the
  S3 archive is delayed and requester-pays), so aggr-server can't refill an HL gap, and it
  doesn't know it had one: a short HL minute counted as reporting.
- We do: perp_hl = `HL:<coin>`, the recorder's 1m bars with their taker split (like
  spot_hl), summed by `data.load_bars`. The recorder runs redundant websocket connections
  and records its own gaps (`coverage`, stream `taker_1m`). An `HL:` market reports a bar
  only if that coverage spans the whole bar; in snapshots it is missing from a window if
  any minute of it isn't covered. Bars with no taker split at all are left out.
- aggr-server keeps collecting `HYPERLIQUID:<coin>`: V3 compares it with the recorder.
- ZEC was added to the recorder's default coins for this (owner's choice, 2026-12-06), with
  SOL's thresholds (similar HL OI: $238M vs $248M on 2026-12-05) and a 0.1 footprint tick.
- Per-coin tables (`wallets.qualify_ntl`, `large_trade_ntl`, the `alerts.*_ntl` tables,
  `footprint.tick`) from a config that lacks a coin now use the built-in value for it,
  so adding a coin to `markets.coins` is the only edit an older config needs.


## 2026-12-10: coin volume recorded by aggr-server (patch 0007)

- The dashboard's CVD panels are in coin units (owner's request). aggr-server's bars held
  only quote volume (`vbuy`/`vsell` = Σ price × size), although every connector already
  normalises `trade.size` to coin units (contracts × contract value, inverse converted).
- `patches/0007-…` (`src/storage/influx.js`) also sums `trade.size` into `sbuy`/`ssell`,
  writes them with the bar, and adds them to the resample query (1m → 1h → 1d).
  `/historical` returns them without change (it selects every field). A bar restored at
  startup from a point written before the patch has no `s*` fields; they start at 0.
- No backfill: bars stored before the patch have null `sbuy`/`ssell`, and a bar spanning
  the restart has only part of it. So the interface uses them only from
  `[aggflows] coin_volume_since` (a UTC hour: the first full hour after deploy); earlier
  bars keep the per-hour estimate (quote volume / that hour's last price; README).
- Liquidations stay in USD (`lbuy`/`lsell` unchanged).
