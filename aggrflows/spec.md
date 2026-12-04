Aggregated Flows — Build Spec for Claude Code

Project: Add cross-exchange flows (spot vs perp CVD, liquidations, OI, funding) to the existing Hyperliquid flows app on the GCP VM.
Assets: BTC, ETH, SOL, HYPE, ZEC
Status: v1 spec, 2026-11-25. aggr-server facts below were checked against its source at commit aed6102 (2026-05-03).

Claude Code: read this whole file before writing any code. Phase 0 is mandatory and ends with a stop for the owner's confirmation.

1. Context
The owner trades BTC, ETH, SOL, HYPE and ZEC perps on higher timeframes: 1M/1W/1D for bias, 4h for location, 1h as the trigger timeframe, and 15m for execution only.
The existing system is a Hyperliquid flows app, built earlier with Claude Code and running on a GCP VM. It collects HL OI, funding and CVD (built from the HL trade stream) plus wallet positioning, and it has a dashboard.
The gap: for BTC, ETH, SOL and ZEC, HL-only CVD and liquidations don't represent the market. Cross-venue aggregation is needed, with spot and perp kept separate so the owner can tell spot-led moves from perp-led ones. For HYPE, HL stays the primary venue, but CEX flow is still useful context.
This project adds three components:
A. aggr-server, an open-source multi-exchange trade collector, with InfluxDB behind it. It produces per-market bars of buy/sell volume, trade counts and liquidations.
B. An OI & funding poller for Binance, Bybit and OKX perps. aggr-server collects neither OI nor funding.
C. One interface module that the flows app, and later the weekly level board, read from. Nothing else talks to aggr-server or the poller tables directly.
2. Goals and non-goals

Goals

Spot CEX, perp CEX and perp HL buy/sell volume, delta and anchored CVD per asset at 1m / 5m / 15m / 1h / 4h / 1d.
Aggregated liquidations (long vs short) per asset.
OI (USD and coin) per venue and in total, and funding normalised to an 8h-equivalent, both per venue and OI-weighted.
An event-snapshot function the weekly level board will call when a level changes state (swept / probing / accepted / failed).
Data-quality flags everywhere. The owner must always be able to see when a number is partial.

Non-goals (v1)

No order execution and no exchange API keys. Everything uses public endpoints.
Don't change the existing HL collector's behaviour. Read its data; don't rewrite it.
No historical backfill. Aggregated trade data starts the day collection starts, and that's accepted.
No inverse / coin-margined contracts (e.g. btcusd_perp, BTC-USD-SWAP, Deribit).
No attempt to match Coinglass's venue coverage. Four venues is the target.
3. Ground rules
Phase 0 first. Inspect the repo and the VM, write docs/aggflows/phase0-findings.md, then stop and ask the owner before Phase 1.
Match the existing stack. Use the same language, DB, config style, process manager, logging and dashboard library as the flows app. The only new runtimes allowed are Node 20 (inside Docker, for aggr-server) and InfluxDB 1.8 (Docker).
Nothing listens publicly. Bind every port to 127.0.0.1. Don't add firewall rules.
Pin versions: aggr-server commit aed6102, influxdb:1.8.10, node:20-slim.
UTC everywhere. Use ms epoch at module boundaries. A bar's timestamp is its open time.
Never interpolate or forward-fill. Missing data stays null/absent and gets a quality flag.
No look-ahead. Any function that takes a timestamp ts may only use bars whose close is ≤ ts.
Secrets (Telegram token etc.) go in .env, which is git-ignored.
Live responses win over this spec. If a live API response doesn't match the field names here, trust the response, record the difference in docs/aggflows/deviations.md, and tell the owner.
Small commits. Each phase ends with its acceptance checks passing.
4. Phase 0 — Inspect and preflight (no code changes)
4.1 Repo inspection: answer in phase0-findings.md
Language/runtime, package manager, and how the app is started (systemd / pm2 / docker).
Storage engine and the exact tables/series holding HL CVD, OI and funding, with schema and units.
How the dashboard is built (framework, chart library) and how new panels get added.
Whether an alerting channel already exists (e.g. Telegram) and how it's called.
Whether HL spot HYPE trades are collected (spot pair @107 / HYPE/USDC). aggr-server's HL connector is perps-only, so if the existing app has them, they become the spot_hl basket for HYPE.
4.2 VM preflight: run and record the results
bash
# zone
curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/zone
# venue reachability (200 = ok; 451/403 = geo-blocked)
for u in https://api.binance.com/api/v3/ping \
         https://fapi.binance.com/fapi/v1/ping \
         https://api.bybit.com/v5/market/time \
         https://www.okx.com/api/v5/public/time \
         https://api.exchange.coinbase.com/time ; do
  printf "%s " "$u"; curl -s -o /dev/null -w "%{http_code}\n" -m 10 "$u"; done
free -m; df -h /; nproc; docker --version; docker compose version

Decision rules

Binance returns 451 or 403 (it blocks US IPs): stop and ask. The options are moving the VM to a europe-west zone, or dropping the BINANCE and BINANCE_FUTURES markets and the Binance poller venue. Don't choose for the owner.
Bybit blocked: same rule.
Less than ~2.5 GB RAM free after the existing app: recommend resizing to e2-medium (4 GB) before Phase 1. aggr-server and InfluxDB each get a 1 GB limit.
4.3 Open questions for the owner (ask at the end of Phase 0)
VM zone / Binance reachability decision (only if blocked).
OK to resize the VM if needed?
Use the existing alert channel, or set up a Telegram bot?
Nightly export bucket in GCS: a name, or skip it?
Which dashboard panels first? Default: BTC and HYPE.
5. Component A — aggr-server + InfluxDB
5.1 Facts verified in aggr-server source (commit aed6102)
Node.js app; node index.js runs it. It reads config.json from the repo root. If that file is missing, it copies config.json.example, which contains many unrelated pairs. Always mount our config.
The connectors used here are BINANCE, BINANCE_FUTURES, BYBIT, OKEX, COINBASE and HYPERLIQUID. The source has 26 in total.
Each market gets one bar per timeframe with these fields: open, high, low, close, vbuy, vsell, cbuy, csell, lbuy, lsell.
vbuy/vsell: aggressor buy/sell volume in quote currency (price × size).
cbuy/csell: trade counts.
lbuy/lsell: liquidation volume in quote currency.
Liquidation side convention: the side is the side of the forced order. lsell = longs liquidated (forced sells) and lbuy = shorts liquidated. See binance_futures.js → formatLiquidation (o.S === 'BUY' ? 'buy' : 'sell') and bybit.js (position side Buy → 'sell').
Contract sizes: OKX swap sizes are converted to coin using ctVal, and Binance coin-margined sizes are converted too. Linear USDT contracts are already sized in coin.
Historical API: GET /historical/{from_ms}/{to_ms}/{timeframe_ms}/{markets}, where markets are joined with +. The response is {format:'point', columns:{...}, results:[[...], ...]}. Read the columns map; don't hard-code column order. The time column is epoch seconds.
The API needs a storage with format point, which means InfluxDB. The files storage has format trade, and /historical returns 501 no compatible storage with it. src/storage/binaries.js exists but is undocumented and not wired into the config options, so don't use it.
Base timeframe influxTimeframe = 10s. Bars are resampled every 60s to 30s, 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h and 1d. Not-yet-resampled bars are appended to responses whose to is recent.
Retention per timeframe = timeframe × influxRetentionPerTimeframe. The default of 5000 keeps 10s bars for about 14 hours and 1h bars for about 208 days.
maxFetchLength = 100000 bars per request.
An unknown symbol is only logged at debug level ([EXCHANGE.isMatching] couldn't match <pair>). Product lists are cached in products/<EXCHANGE>.json.
The HL connector is perps-only (its products come from meta.universe), and HL trades carry no liquidation flag. So HL liquidations are always 0 in aggr data.
The upstream docker/Dockerfile builds on node:current-alpine, runs on node:20.5.0-slim, and bakes config.json into the image. Don't use it. Write our own (below).
5.2 Layout
/opt/aggflows/
  aggr-server/              # git clone https://github.com/Tucsky/aggr-server && git checkout aed6102
  Dockerfile.aggr
  docker-compose.yml
  config/aggr.config.json
  data/influx/
  data/aggr-products/

If the existing app has a conventional location for infra files, put this there instead and note it in the findings.

5.3 Dockerfile.aggr
dockerfile
FROM node:20-slim
WORKDIR /app
COPY aggr-server/package*.json ./
RUN npm ci --omit=dev
COPY aggr-server/ ./
ENV NODE_ENV=production
CMD ["node", "index.js"]
5.4 docker-compose.yml
yaml
services:
  influx:
    image: influxdb:1.8.10
    restart: unless-stopped
    ports: ["127.0.0.1:8086:8086"]
    volumes: ["./data/influx:/var/lib/influxdb"]
    mem_limit: 1g
    logging: { driver: json-file, options: { max-size: "20m", max-file: "3" } }

  aggr:
    build: { context: ., dockerfile: Dockerfile.aggr }
    restart: unless-stopped
    depends_on: [influx]
    ports: ["127.0.0.1:3000:3000"]
    volumes:
      - ./config/aggr.config.json:/app/config.json:ro
      - ./data/aggr-products:/app/products
    mem_limit: 1g
    logging: { driver: json-file, options: { max-size: "20m", max-file: "3" } }
5.5 config/aggr.config.json
json
{
  "port": 3000,
  "api": true,
  "collect": true,
  "storage": ["influx"],
  "influxHost": "influx",
  "influxPort": 8086,
  "influxRetentionPerTimeframe": 50000,
  "debug": true,
  "pairs": [ "... see 5.6 ..." ]
}
Retention 50000 means 10s bars kept about 5.8 days, 1m about 35 days, 5m about 174 days, 15m about 1.4 years, and 1h about 5.7 years. Set it before the first start, because retention policies are created at startup.
Set debug back to false after the Phase 1 symbol verification.
aggr-server creates the InfluxDB database itself on startup (createDatabase in influx.js).
5.6 Market matrix (candidate symbols, aggr-server format)
Asset	spot_cex	perp_cex	perp_hl
BTC	BINANCE:btcusdt COINBASE:BTC-USD OKEX:BTC-USDT BYBIT:BTCUSDT-SPOT	BINANCE_FUTURES:btcusdt BYBIT:BTCUSDT OKEX:BTC-USDT-SWAP	HYPERLIQUID:BTC
ETH	BINANCE:ethusdt COINBASE:ETH-USD OKEX:ETH-USDT BYBIT:ETHUSDT-SPOT	BINANCE_FUTURES:ethusdt BYBIT:ETHUSDT OKEX:ETH-USDT-SWAP	HYPERLIQUID:ETH
SOL	BINANCE:solusdt COINBASE:SOL-USD OKEX:SOL-USDT BYBIT:SOLUSDT-SPOT	BINANCE_FUTURES:solusdt BYBIT:SOLUSDT OKEX:SOL-USDT-SWAP	HYPERLIQUID:SOL
HYPE	BINANCE:hypeusdt¹ COINBASE:HYPE-USD¹ OKEX:HYPE-USDT BYBIT:HYPEUSDT-SPOT	BINANCE_FUTURES:hypeusdt BYBIT:HYPEUSDT OKEX:HYPE-USDT-SWAP	HYPERLIQUID:HYPE
ZEC	BINANCE:zecusdt COINBASE:ZEC-USD² OKEX:ZEC-USDT BYBIT:ZECUSDT-SPOT²	BINANCE_FUTURES:zecusdt BYBIT:ZECUSDT OKEX:ZEC-USDT-SWAP	HYPERLIQUID:ZEC

¹ Recent listings: Binance HYPE spot from Sept 2026, Coinbase HYPE-USD from Feb 2026. Verify they exist. ² Not confirmed. Verify, and drop if absent.

Symbol format rules from the connectors: Binance spot and futures use lowercase; Bybit spot gets a -SPOT suffix while Bybit linear has none; OKX uses -USDT for spot and -USDT-SWAP for perps; Coinbase uses -USD; Hyperliquid uses the bare coin name.

Phase 1 verification procedure

Start with debug: true and grep the aggr logs for couldn't match.
For each unmatched symbol, look in data/aggr-products/<EXCHANGE>.json for the right spelling. If it doesn't exist, remove it.
Record the final list in docs/aggflows/markets.md with the date, including what was dropped and why.
Mark low-liquidity markets as thin in the interface config (5.7/7.1). They get a longer silence threshold.
5.7 Reference price market per asset

Basket OHLC comes from one reference market, never an average:

BTC, ETH, SOL, ZEC: BINANCE_FUTURES:<x>usdt. If Binance is unavailable, use BYBIT:<X>USDT.
HYPE: HYPERLIQUID:HYPE.
6. Component B — OI & funding poller
6.1 Venues and endpoints (public, no keys)
Venue	Calls per asset	Fields used
Binance USDⓈ-M	GET https://fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT and GET /fapi/v1/premiumIndex?symbol=BTCUSDT	openInterest (coin); markPrice, lastFundingRate, nextFundingTime
Binance (hourly, all symbols)	GET /fapi/v1/fundingInfo	fundingIntervalHours. It only lists symbols with adjusted cap/floor/interval. A symbol that isn't listed is 8h. Binance can switch a symbol to 1h after its funding hits the cap/floor, so refresh this every hour.
Bybit linear	GET https://api.bybit.com/v5/market/tickers?category=linear&symbol=BTCUSDT	openInterest (coin), openInterestValue, markPrice, fundingRate, nextFundingTime, fundingIntervalHour
OKX swap	GET https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId=BTC-USDT-SWAP, GET /api/v5/public/funding-rate?instId=BTC-USDT-SWAP and GET /api/v5/public/mark-price?instType=SWAP&instId=BTC-USDT-SWAP	oiCcy (coin; oi is in contracts); fundingRate, fundingTime, nextFundingTime; markPx. Interval hours = (nextFundingTime − fundingTime) / 3.6e6. Verify this against the live response.
Hyperliquid	Existing collector	Read through the interface; don't poll again. HL funding is hourly.

Venue symbols are BTCUSDT / ETHUSDT / SOLUSDT / HYPEUSDT / ZECUSDT on Binance and Bybit, and <X>-USDT-SWAP on OKX. Skip any that don't exist (check in Phase 0).

6.2 Cadence and behaviour
Poll every 60s, aligned to the minute (ts floored to the minute, UTC). Stagger venues by a few seconds.
The volume is about 25 requests a minute, far below every venue's limits. Still honour 429 / Retry-After with backoff.
One venue failing must never block the others. Write the row with ok = 0 and null values. Don't carry the last value forward.
Timeouts are 10s, with one retry per call.
6.3 Normalisation
oi_usd = oi_base × mark_price. Always store OI in coin as well, because USD OI moves with price even when no position changes.
funding_8h = funding_rate × 8 / funding_interval_h
funding_apr = funding_rate × (24 / funding_interval_h) × 365
Sign convention: positive means longs pay shorts, on every venue.
OI-weighted funding (in the interface): Σ(funding_8h × oi_usd) / Σ oi_usd over venues with ok = 1, HL included.
6.4 Schema (adapt the types to the existing DB)
sql
CREATE TABLE cex_oi_funding (
  ts_ms              INTEGER NOT NULL,   -- poll minute, UTC
  venue              TEXT    NOT NULL,   -- binance | bybit | okx
  asset              TEXT    NOT NULL,   -- BTC | ETH | SOL | HYPE | ZEC
  symbol             TEXT    NOT NULL,   -- venue-native symbol
  mark_price         REAL,
  oi_base            REAL,
  oi_usd             REAL,
  funding_rate       REAL,               -- raw, per interval
  funding_interval_h REAL,
  funding_8h         REAL,
  next_funding_ms    INTEGER,
  ok                 INTEGER NOT NULL,   -- 1 = all calls for this row succeeded
  PRIMARY KEY (venue, asset, ts_ms)
);

If the DB is SQLite, make sure WAL mode is on, since the dashboard reads while the poller writes.

Run the poller as its own service, using the same process manager as the existing app, so a crash in it can't take down the HL collector.

7. Component C — Interface module (aggflows)

This is the only code that talks to aggr-server and the poller table. It goes in the existing app's language, as a module/package called aggflows.

7.1 Config: config/aggflows.yaml
yaml
aggr_url: http://127.0.0.1:3000
assets:
  BTC:
    reference_market: BINANCE_FUTURES:btcusdt
    spot_cex: [BINANCE:btcusdt, COINBASE:BTC-USD, OKEX:BTC-USDT, BYBIT:BTCUSDT-SPOT]
    perp_cex: [BINANCE_FUTURES:btcusdt, BYBIT:BTCUSDT, OKEX:BTC-USDT-SWAP]
    perp_hl:  [HYPERLIQUID:BTC]
    oi_venues: {binance: BTCUSDT, bybit: BTCUSDT, okx: BTC-USDT-SWAP, hl: BTC}
    thin_markets: []
  HYPE:
    reference_market: HYPERLIQUID:HYPE
    # ...
    spot_hl: existing_collector     # only if Phase 0 found HL spot HYPE data
  ZEC:
    # ...
    thin_markets: [COINBASE:ZEC-USD, BYBIT:ZECUSDT-SPOT]   # adjust after Phase 1
derived_baskets:
  perp_all: [perp_cex, perp_hl]
  spot_all: [spot_cex, spot_hl]

The final market lists come from docs/aggflows/markets.md (Phase 1).

7.2 Functions (names may follow the app's conventions; keep the semantics exact)

get_flow_bars(asset, basket, timeframe, start_ms, end_ms) -> rows

timeframe ∈ {1m, 5m, 15m, 1h, 4h, 1d}. Weekly/monthly are summed from 1d in the interface.
Each row has: ts_ms (bar open), close_ref (reference-market close), buy_usd, sell_usd, delta_usd (= buy − sell), delta_ratio (= delta / (buy + sell), null if 0), liq_long_usd (= Σ lsell), liq_short_usd (= Σ lbuy), trades (= Σ cbuy + csell), markets_expected, markets_reporting, complete (false for the bar still forming), partial (true if reporting < expected).
Basket values are the sum over the basket's markets for the same bar timestamp.
A market "reports" a bar if it has a bar with trades > 0, or if it's a thin market whose last trade was within its threshold.

get_cvd(asset, basket, timeframe, anchor_ms, end_ms) -> rows

Cumulative delta_usd starting at 0 at anchor_ms. CVD is only ever anchored. There's no unanchored "lifetime" CVD.
Typical anchors are weekly open (Monday 00:00 UTC), Monday close, and monthly open, matching the level board.

get_oi_funding(asset, timeframe, start_ms, end_ms) -> rows

Resample the 1-minute poller rows to the timeframe using the last value in each bar.
Each row has: ts_ms, per venue {oi_base, oi_usd, funding_8h, ok}, oi_usd_total, oi_change_pct (vs previous bar, from venues that reported in both bars), funding_8h_oiw, and venues_reporting.
HL values come from the existing collector's tables, mapped to the same units.

get_event_snapshot(asset, ts_ms) -> dict (called by the level board on each level state change)

{
  asset, ts_ms,
  windows: {                       # trailing CLOSED bars ending at or before ts_ms
    "1h":  { spot_delta_usd, spot_delta_ratio,
             perp_cex_delta_usd, perp_hl_delta_usd, perp_delta_ratio,
             liq_long_usd, liq_short_usd,
             oi_change_pct_total, oi_change_pct_by_venue },
    "4h":  { ...same... },
    "24h": { ...same... }
  },
  funding_8h_oiw_now,
  funding_8h_oiw_pctile_30d,       # percentile vs trailing 30 days (null until 30d of data exist)
  quality: { missing_markets: [...], missing_oi_venues: [...], partial: bool }
}
No look-ahead (rule 7).
7.3 Caching and rollups
In-process TTL cache (30s) on /historical calls, keyed by (markets, timeframe, from, to rounded to the timeframe).
Nightly rollup: write yesterday's closed 1h basket bars into the app DB (agg_flow_bars_1h: asset, basket, ts_ms, buy_usd, sell_usd, liq_long_usd, liq_short_usd, trades, markets_reporting, partial). This keeps research history outside InfluxDB retention and lets the scanner join on it.
Nightly export (if the owner provides a bucket): yesterday's 1m per-market bars as gzipped CSV to gs://<bucket>/aggflows/YYYY/MM/DD.csv.gz. This data can't be downloaded again later, so this is the backup.
8. Dashboard integration (minimal, inside the existing app)

For each asset, using the existing dashboard's library and style:

Spot vs perp delta. 1h bars: spot_cex, perp_cex, perp_hl side by side, or as a selectable series.
Anchored CVD lines since weekly open for spot_cex, perp_cex and perp_hl. Let the user switch the anchor between weekly and monthly open.
Liquidations. Long vs short bars, shown below the price line.
OI. A total USD line with a per-venue breakdown on hover, plus a toggle to show OI in coin.
Funding. OI-weighted funding_8h line, with per-venue values on hover.
Data-quality badge. Markets reporting x/y and poller venues OK x/y. Tooltip lists the known limitations from §10.

Don't introduce a new frontend framework.

9. Monitoring and alerts

Use the existing alert channel, or a Telegram bot if there is none (token and chat id in .env).

Market silence: no trades for 10 min (60 min for thin markets). Check by querying the last window from /historical.
Poller: any venue with ok = 0 for 5 consecutive polls.
Containers: more than 3 restarts in an hour (docker inspect restart count, checked by a cron/systemd timer).
Disk usage over 80% on the data volume.
Daily summary (one message): markets reporting x/y over 24h, poller success % per venue, InfluxDB disk size.
10. Known limitations (put these in docs/aggflows/README.md and the dashboard tooltip)
Liquidations are a lower bound. Binance's @forceOrder stream is a snapshot that pushes at most the latest liquidation per symbol per second, so it undercounts during cascades. HL liquidations are absent: HL has no exchange-wide feed, and aggr's HL connector doesn't flag them. Spot venues have none by nature. Use them for direction and relative size, not absolute totals vs Coinglass.
History starts at go-live. Fine-grained history is limited by InfluxDB retention. The nightly 1h rollup keeps the research history.
USDT, USD and USDC quotes are all treated as $1.
Four venues is less coverage than Coinglass. What matters is the shape (spot vs perp, direction, divergence), not matching absolute totals.
After a reconnect, aggr-server tries to recover missed trades over REST for some exchanges, but not all. A restart gap shows up as partial bars, which is correct behaviour.
11. Validation checks (all must pass before the phase that introduces them is done)
#	Check	Pass criterion
V1	Volume units: Σ(vbuy+vsell) for 3 closed 1h bars on BINANCE_FUTURES:btcusdt vs Binance /fapi/v1/klines quote volume (index 7); BYBIT:BTCUSDT vs Bybit /v5/market/kline turnover	Within ±3%
V2	OKX contract conversion: OKEX:BTC-USDT-SWAP vs OKX /api/v5/market/candles quote volume (volCcyQuote, verify field)	Within ±3%
V3	HL cross-check: 1h delta_usd for HYPERLIQUID:HYPE and HYPERLIQUID:BTC over 24h vs the existing collector's HL CVD deltas	Correlation > 0.98 and 24h sum within ±3%. If it fails, find the bug; don't adjust the threshold.
V4	Liquidation side: unit tests with recorded messages (Binance forceOrder S=SELL → liq_long; Bybit S=Buy → liq_long)	Tests pass
V5	Funding normalisation unit tests: rate 0.0001 at 8h → 0.0001; at 4h → 0.0002; at 1h → 0.0008 funding_8h	Tests pass
V6	OI sanity: per-venue oi_usd vs Coinglass per-exchange OI at one moment (owner checks by hand; record in findings)	Within ±10%
V7	Restart: docker compose restart aggr during collection	Gap shows as partial bars with flags, nothing interpolated, collection resumes on its own
V8	No look-ahead: a test that get_event_snapshot(ts) never uses a bar with close > ts	Test passes
12. Phases and acceptance
Phase	Work	Done when
0	Repo inspection, VM preflight, findings doc, open questions	Owner has answered the questions in §4.3
1	aggr-server + InfluxDB via compose; symbol verification; markets.md	All verified markets produce bars for 24h with no unexplained restarts; V1, V2, V7 pass; debug set back to false
2	OI/funding poller, schema, normalisation	24h of rows for all venue/asset pairs with ≥ 99% ok; V5 passes; owner did V6
3	aggflows interface + config + caching	V3, V4, V8 pass; functions return correct shapes for all 5 assets
4	Dashboard panels + quality badge	Owner reviews the BTC and HYPE panels
5	Alerts, nightly rollup, nightly export	Each alert triggered once in a test; one rollup and one export completed

Start collection (Phase 1) as early as possible. Every day it isn't running is history that can't be recovered.

13. Later (not in v1)
A HL spot HYPE basket, if the existing collector doesn't already have the data.
More venues (Bitget, Gate, Binance USDC pairs) once v1 data quality is proven.
Level board integration: the board calls get_event_snapshot on each level state change and stores the result next to the event.
