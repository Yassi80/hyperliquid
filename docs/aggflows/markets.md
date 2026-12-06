# Aggregated Flows — market list

Verified 2026-12-04. Collection started **2026-12-04 16:32:44 UTC** on the VM (europe-west1-b);
there is no aggregated data before that. Source of truth for aggr-server:
`deploy/aggflows/aggr.config.json`.

## Markets (64)

Since 2026-12-04 16:32:44 UTC (39 markets):

| Asset | spot_cex | perp_cex | perp_hl | spot_hl (existing collector) |
|---|---|---|---|---|
| BTC | BINANCE:btcusdt, COINBASE:BTC-USD, OKEX:BTC-USDT, BYBIT:BTCUSDT-SPOT | BINANCE_FUTURES:btcusdt, BYBIT:BTCUSDT, OKEX:BTC-USDT-SWAP | HYPERLIQUID:BTC → `HL:BTC` (recorder) since 2026-12-06 | — (UBTC is `low_significance`) |
| ETH | BINANCE:ethusdt, COINBASE:ETH-USD, OKEX:ETH-USDT, BYBIT:ETHUSDT-SPOT | BINANCE_FUTURES:ethusdt, BYBIT:ETHUSDT, OKEX:ETH-USDT-SWAP | HYPERLIQUID:ETH → `HL:ETH` (recorder) since 2026-12-06 | — |
| SOL | BINANCE:solusdt, COINBASE:SOL-USD, OKEX:SOL-USDT, BYBIT:SOLUSDT-SPOT | BINANCE_FUTURES:solusdt, BYBIT:SOLUSDT, OKEX:SOL-USDT-SWAP | HYPERLIQUID:SOL → `HL:SOL` (recorder) since 2026-12-06 | — |
| HYPE | BINANCE:hypeusdt, COINBASE:HYPE-USD, OKEX:HYPE-USDT, BYBIT:HYPEUSDT-SPOT | BINANCE_FUTURES:hypeusdt, BYBIT:HYPEUSDT, OKEX:HYPE-USDT-SWAP | HYPERLIQUID:HYPE → `HL:HYPE` (recorder) since 2026-12-06 | `HYPE/spot` (@107, HYPE/USDC) |
| ZEC | BINANCE:zecusdt, COINBASE:ZEC-USD, OKEX:ZEC-USDT | BINANCE_FUTURES:zecusdt, BYBIT:ZECUSDT, OKEX:ZEC-USDT-SWAP | HYPERLIQUID:ZEC → `HL:ZEC` (recorder) since 2026-12-06 | — |

Added 2026-12-06 (owner's request; why and what was left out: `deviations.md`, "more venues
than the spec's four"). Collection starts at the deploy: **start time: fill in from the
deploy** (first bar of `check.sh`). For each asset `<x>`/`<X>` (Kraken calls BTC `XBT`):

| Basket | Markets added |
|---|---|
| spot_cex | BINANCE:<x>usdc, BITGET:<X>USDT-SPOT, KRAKEN:<X>/USD |
| perp_cex | BINANCE_FUTURES:<x>usdc, BITGET:<X>USDT |

OI/funding venues: binance, bybit, okx, bitget (USDT perps) and hl.

Reference price market (spec §5.7): BINANCE_FUTURES:<x>usdt for BTC/ETH/SOL/ZEC,
HYPERLIQUID:HYPE for HYPE. Binance is reachable from the VM, so no Bybit fallback is needed.

## Dropped

| Market | Why |
|---|---|
| BYBIT:ZECUSDT-SPOT | Not listed: Bybit `instruments-info?category=spot` has no ZECUSDT; tickers returns `retCode 10001 "Not supported symbols"` (2026-12-04). |

## Verification

- All 39 symbols are in aggr-server's product lists (`/var/lib/aggflows/aggr-products/*.json`),
  no `couldn't match` lines with `debug: true`. BYBIT:SOLUSDT and BYBIT:ZECUSDT needed the
  pagination patch (`deploy/aggflows/patches/0002-…`); see deviations.md.
- First VM check (16:39 UTC): 39/39 markets with trades in every 1m bar since start, 0 restarts.
- Local pre-test (Mac, 2026-12-04 16:01–16:11 UTC): 10 markets × 10 closed 1m bars vs venue
  klines, totals within ±0.12% (Binance, Bybit, OKX spot and perp).

## Thin markets

To decide after 24 h of data: a market is **thin** if more than ~5% of its 1m bars have no
trades. Candidates by volume in the first minutes: COINBASE:HYPE-USD, OKEX:HYPE-USDT,
BINANCE:hypeusdt, OKEX:ZEC-USDT, OKEX:ETH-USDT, COINBASE:ZEC-USD. (In the first 5 minutes every
market still traded in every minute.) The list goes into the interface config in Phase 3.
Added 2026-12-06, smallest by 24h volume (~$26–90M): BITGET:HYPEUSDT-SPOT,
BINANCE_FUTURES:hypeusdc, BINANCE:hypeusdc, KRAKEN:HYPE/USD, BITGET:ZECUSDT-SPOT,
BINANCE:zecusdc, KRAKEN:ZEC/USD, KRAKEN:SOL/USD. Same 24 h test once they have a day of data.

## Checks for the markets added 2026-12-06

| Check | How | Result |
|---|---|---|
| Symbols match, connect | local aggr-server, `debug: true`, 64 pairs | ✅ 2026-12-05 23:05 UTC: no `couldn't match`, 64/64 connected |
| Every market trades every minute | `check.sh 3` (local) | ✅ 64/64 |
| Volume vs venue candles | `validate.py --tf 1m` (local; BTC rows + ad hoc HYPE/ZEC/ETH/SOL) | ✅ 23:06–23:10: ±0.00% for every full minute (Kraken ±0.01%: its VWAP is rounded); the start minute was short, as expected |
| Recovery after a reconnect | `tests/recovery-live.js` (Kraken XBT/USD, Binance futures BTCUSDC; Bitget perp/spot + forced 429 with patch 0006) | ✅ 10/10 |
| V4 Bitget liquidation side | 3 live Bitget messages through `bitget.js` (`tests/test_aggflows_v4_node.py`) | ✅ 11/11 with Binance and Bybit |
| Bitget OI/funding | `hlflows aggpoller --once` (local) | ✅ 20/20 rows ok; HYPE 4 h interval picked up |
| Bitget OI vs Coinglass (V6) | owner, with the Phase 2 V6 query | pending |
| On the VM | `check.sh` + `validate.py --tf 1m --bars 10` after the deploy | pending |

## Phase 1 checks

| Check | How | Result |
|---|---|---|
| V1 volume units (Binance Futures, Bybit) | `python3 /opt/aggflows/validate.py` (3 closed 1h bars, ±3%) | ✅ 2026-12-04, 17:00–20:00: −0.00/+0.00% every hour (also Binance ETH, Binance spot, Bybit ZEC) |
| V2 OKX contract conversion | same run, then `--tf 1m --bars 60 --end 2026-12-04T19:00` | ✅ conversion 2026-12-04: ±0.00% in 57 of 60 minutes (BTC and ETH). The 1h check failed (BTC −3.02%, ETH −8.67% in 18:00) because of an OKX reconnect, see below |
| V7 restart | `debug: false` deploy restarts aggr; then `validate.py --tf 1m --bars 20` + `check.sh` | pending |
| 24 h of bars, no unexplained restarts | `check.sh 1440` | pending (2026-12-05 16:33 UTC) |

### OKX reconnect 2026-12-04 ~18:00 UTC

OKX dropped the websocket twice (18:00:22–18:01:02 and 18:01:12–18:02:16). aggr-server
refilled both gaps over REST (`[OKEX.recoverMissingTrades]` in its log), but only partly:
aggr vs OKX 1m volume was BTC −11.5 / −18.2 / −5.7% and ETH −21.0 / −44.3 / −3.2% for
18:00 / 18:01 / 18:02, exact before and after. Those minutes still count as "reporting" in
the interface, so they are not flagged partial. Cause: recovery paged OKX's trade history by
timestamp and skipped same-millisecond fills; fixed by patches 0003–0005 (see
`deviations.md`, "Trades recovered after a reconnect came back short"). The 18:00–18:02
minutes already stored stay short.

## Phase 2 checks (OI/funding poller)

Poller (`hlflows-aggpoller.service`) live on the VM since **2026-12-04 17:23 UTC** (first poll
minute); first 19 minutes: 15/15 rows ok every minute, no warnings, 56 MB RSS.

| Check | How | Result |
|---|---|---|
| V5 funding normalisation | `tests/test_aggflows_poller.py::test_v5_funding_8h` (0.0001 @ 8h/4h/1h → 0.0001/0.0002/0.0008) | ✅ 2026-12-04 |
| Live loop | Mac, 3 minutes: 15/15 rows ok each minute, keyed to the minute, venues at +2/+5/+8 s | ✅ 2026-12-04 |
| 24 h of rows, ≥ 99% ok per venue/asset | SQL below, 24 h after deploy | pending |
| V6 OI vs Coinglass per exchange, ±10% | owner, by hand, from the latest rows (SQL below) | pending |

```sql
-- ok share per venue/asset, last 24 h (expect 1440 rows each and ok_pct >= 99)
SELECT venue, asset, COUNT(*) AS rows, ROUND(100.0 * AVG(ok), 2) AS ok_pct
FROM cex_oi_funding WHERE ts_ms >= (strftime('%s','now') - 86400) * 1000
GROUP BY venue, asset ORDER BY venue, asset;

-- V6: latest OI per venue in $M, for comparison with Coinglass
SELECT asset, venue, ROUND(oi_usd / 1e6, 1) AS oi_usd_m, ROUND(oi_base) AS oi_coin,
       ROUND(funding_8h * 100, 4) AS funding_8h_pct, datetime(ts_ms / 1000, 'unixepoch') AS utc
FROM cex_oi_funding WHERE ts_ms = (SELECT MAX(ts_ms) FROM cex_oi_funding WHERE ok = 1)
ORDER BY asset, venue;
```

## Phase 3 checks (interface)

| Check | How | Result |
|---|---|---|
| V3 HL cross-check (HYPE, BTC): 1h delta corr > 0.98, 24 h sum ±3% | `hlflows agg v3 --coins HYPE,BTC --hours 24` on the VM | pending (needs 24 h: after ~2026-12-05 17:00 UTC) |
| V4 liquidation side | `tests/test_aggflows_v4_node.py`: 8 recorded Binance/Bybit messages through aggr-server's own connectors (`deploy/aggflows/tests/`); `test_v4_liquidation_side_mapping` for lsell → liq_long | ✅ 2026-12-04 (8/8) |
| V8 no look-ahead | `tests/test_aggflows_interface.py::test_v8_snapshot_never_looks_ahead` (future data poisoned, snapshot unchanged; also fails if the window is moved a minute forward) | ✅ 2026-12-04 |
| Shapes for all 5 assets | `test_snapshot_shape_for_every_asset`, `test_oi_funding_shape_for_every_asset`; live run against a local aggr-server | ✅ 2026-12-04 |

## Phase 4 checks (dashboard)

Cross-exchange card under the HL charts for `aggflows.dashboard_assets` (default all five assets since 2026-12-06; BTC and HYPE before).

| Check | How | Result |
|---|---|---|
| Panels built from the interface, nothing filled in | `tests/test_aggflows_panels.py` | ✅ 2026-12-04 |
| aggr-server down: page still builds, OI/funding still drawn, error shown | `test_aggr_server_down_keeps_oi` | ✅ 2026-12-04 |
| Owner reviews the BTC and HYPE panels | https://hlflows.duckdns.org (BTC / HYPE, card "cross-exchange flows") | pending |
