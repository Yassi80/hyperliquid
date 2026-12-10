# Aggregated Flows (aggflows)

Cross-exchange flows for BTC, ETH, SOL, HYPE and ZEC: spot vs perp delta and CVD,
liquidations, OI and funding. Spec: `aggrflows/spec.md`. Other docs here:
`phase0-findings.md`, `markets.md` (market list and check results), `deviations.md`
(where live behaviour differs from the spec).

| Piece | Where | Runs as |
|---|---|---|
| aggr-server + InfluxDB 1.8 (trade bars for 64 markets) | `deploy/aggflows/` | Docker Compose in `/opt/aggflows` |
| OI/funding poller (Binance, Bybit, OKX, Bitget) | `src/hlflows/aggflows/poller.py` | `hlflows-aggpoller.service` → table `cex_oi_funding` |
| Interface (the only reader of both) | `src/hlflows/aggflows/interface.py` | library + `hlflows agg …` |

## The interface

```python
from hlflows import db
from hlflows.config import load_config
from hlflows.aggflows.interface import AggFlows

cfg = load_config()
flows = AggFlows.from_config(cfg, db.connect(cfg.storage.db_path))
flows.get_flow_bars("BTC", "perp_cex", "1h", start_ms, end_ms)  # polars DataFrame
flows.get_cvd("BTC", "spot_cex", "1h", weekly_open_ms)
flows.get_oi_funding("HYPE", "1h", start_ms)
flows.get_hl_liquidations("HYPE", "1h", start_ms)               # partial, see below
flows.get_event_snapshot("SOL", ts_ms)                          # dict, for the level board
```

All times are UTC ms epoch; a bar's `ts` is its open. Timeframes: 1m 5m 15m 1h 4h 1d (from
aggr-server) and 1w 1M (summed here from 1d; weeks start on `[time] week_start`).

**Baskets.** `spot_cex`, `perp_cex`, `perp_hl` are aggr-server markets; `spot_hl` is HL spot
from the existing recorder (only HYPE: `HL:HYPE/spot`); `spot_all` = spot_cex + spot_hl and
`perp_all` = perp_cex + perp_hl.

**get_flow_bars** rows: `ts, close_ref` (reference market's last trade in the bar, null if it
had none), `buy_usd, sell_usd, delta_usd, delta_ratio` (null when there was no volume), `delta_base`
(the delta in coin units, see below),
`liq_long_usd` (longs liquidated), `liq_short_usd`, `trades`, `markets_expected,
markets_reporting, complete, partial, missing_markets`.
- A market *reports* a bar if it traded in it; a thin market (`thin_markets`) also reports
  if its last trade was at most `thin_silence_min` before the bar's close.
- `complete` is false until aggr-server has settled the bar (close + 2 min): the newest
  minute or two can still grow.
- Bars where no market of the basket has any data are left out, never filled in.
- `delta_base`: HL markets (recorder) use the exact traded sizes. aggr-server records
  coin volume (`sbuy`/`ssell`, our patch 0007) from `[aggflows] coin_volume_since`, the
  first full hour after that patch went live; bars from then on use it. Before it
  aggr-server stored only quote (USD) volume, so each hour's (for 1m–1h bars, each bar's)
  buys and sells are divided by that market's last trade price in it and summed. That is
  an estimate: each hour's buys (and sells) are off by at most that hour's price range in
  percent, and much less unless the flow was lopsided within the hour.

**get_cvd** starts at 0 on the anchor, which must be a bar open (weekly open, monthly
open, Monday close…). `partial_since_anchor` turns true from the first partial or
missing bar after the anchor: the line is missing flow from there on.

**get_oi_funding** rows: per venue `oi_base_<v>, oi_usd_<v>, funding_8h_<v>, ok_<v>` for v in
binance, bybit, okx, hl; then `oi_base_total, oi_usd_total, oi_change_pct, funding_8h_oiw,
venues_expected, venues_reporting, complete, partial`.
- Each venue's value for a bar is its last successful poll in that bar.
- Totals and the OI-weighted funding (Σ funding_8h × oi_usd / Σ oi_usd) use only venues
  that were ok.
- `oi_change_pct` compares with the previous bar, over the venues ok in both.
- HL comes from the recorder's `asset_ctx`: oi × mark, hourly funding × 8.

**get_event_snapshot(asset, ts)** returns trailing 1h / 4h / 24h windows of spot and perp
delta, liquidations, OI change (total and per venue), the OI-weighted funding now, and its
30-day percentile (null until the poller has 30 days of history).
- It never uses data that wasn't known by `ts` (test V8).
- The windows end at `window_end_ms`: `ts` floored to the minute, or, for a live call,
  the newest settled minute (2 min ago).
- A market counts as missing from a window if it went silent inside it (`silence_min`,
  `thin_silence_min` for thin markets).
- An OI venue counts as missing if it has no ok poll within 2 minutes of either end of
  the window.
- `hl_liq_*_usd_partial` are the recorder's HL liquidations, kept separate from `liq_*`.

The interface caches aggr-server responses for 30 s in the process.

## Command line

```
hlflows agg bars BTC --basket perp_all --tf 1h --hours 24
hlflows agg cvd HYPE --basket spot_cex --tf 1h --anchor week     # or month, or a date
hlflows agg oi SOL --tf 1h --hours 24
hlflows agg snapshot ETH [--at 2026-12-05T14:00]
hlflows agg v3 --coins HYPE,BTC --hours 24                       # check V3
hlflows aggpoller --once                                         # one live poll, printed
```

## Dashboard

The dashboard page (`hlflows dashboard`, rebuilt every 5 minutes on the VM) has a
"cross-exchange flows" card under the HL charts for each coin in
`[aggflows] dashboard_assets` (default all five assets; the coin must also be in
`markets.coins`). It follows the page's coin and timeframe pickers and has its own
**OI in** control (USD or coin units).

Panels, top to bottom: reference price; liquidations per bar (longs liquidated blue,
shorts red); spot CVD and perp CVD,
each one line over all venues (HL included); spot CVD and perp CVD by exchange, one line
per exchange (Binance = its USDT + USDC markets; same colour in both panels; named at the
line's end); total OI; OI-weighted funding
(8h %).

The dashboard's CVD lines are in coin units (`delta_base`; since 2026-12-10, before that
USD) and start at 0 at the left edge of the window (200 bars by default,
like the HL charts), or at a line's first bar with data if that is later. A line is dotted
around a bar in which one of its markets reported nothing: the sum after it is short by
that flow. A bar with no data at all is a break; the sum resumes after it. (Until
2026-12-07 they started at the weekly or monthly open and stayed dotted after the first
partial bar; `get_cvd` / `hlflows agg cvd` still work that way.) Hovering shows every value for that bar, including CVD, OI and funding per venue
and which markets didn't report. (A per-bar taker delta panel was removed on 2026-12-07 at
the owner's request; per-bar deltas stay in the interface, `hlflows agg bars`.)
The badge shows markets and OI venues reporting in the last closed bar; its tooltip lists
what's missing and the known limitations below. The "Table" view lists the same series.

The panel series are built by `src/hlflows/aggflows/panels.py`. If aggr-server is down, the
card says so and still draws OI and funding (they come from the database).

## Known limitations

- **Liquidations are a lower bound.**
  - Binance's `@forceOrder` stream pushes at most the latest liquidation per symbol per
    second, so it undercounts during cascades.
  - HL liquidations are absent from `liq_*`: HL has no exchange-wide feed and aggr's HL
    connector doesn't flag them. The recorder's own HL liquidations (watched wallets and
    known liquidators only) are reported separately as `hl_liq_*_usd_partial`.
  - Spot venues have none by nature.
  - Use liquidations for direction and relative size, not absolute totals vs Coinglass.
- **History starts at go-live:** trade bars from 2026-12-04 16:32 UTC, OI/funding from
  17:23 UTC. The Binance USDC, Bitget and Kraken markets and Bitget OI/funding start later,
  when they were deployed (`markets.md`). Bars before that list them as missing, so they
  are partial, and a CVD line that includes them is dotted around those bars.
  - InfluxDB keeps 1m bars for about 35 days, 1h bars for about 5.7 years.
  - The nightly 1h rollup (Phase 5) will keep research history in the app database.
- **Quotes:** USDT, USD and USDC are all treated as $1.
- **Coverage:** six CEX venues plus HL, USDT/USDC/USD markets only (no coin-margined
  contracts), is less than Coinglass covers. Gate.io and MEXC are left out on purpose (see
  `deviations.md`). What matters is the shape (spot vs perp, direction, divergence), not
  matching absolute totals. OI and funding cover the USDT perps only (not Binance USDC).
- **Reconnects and restarts:** after a reconnect aggr-server refills the gap from the
  venue's REST trade history: exactly for OKX, Binance and Bitget (with our patches
  0003/0004/0006, see `deviations.md`), Coinbase and Kraken; only the latest 1000 trades for
  Bybit. A market silent for a whole bar shows as partial; a minute that was only partly
  refilled does not (yet) — it still counts as reporting.
- **Hyperliquid** has no public trade history, so nothing can refill an HL gap. The HL
  baskets (`HL:<coin>`, `HL:HYPE/spot`) therefore come from this app's recorder, not from
  aggr-server: it runs redundant connections and records every minute it missed, so an HL
  bar counts as reporting only if the recorder's taker coverage spans all of it.
  aggr-server still collects `HYPERLIQUID:<coin>` for the V3 cross-check.
