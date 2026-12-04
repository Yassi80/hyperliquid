# Aggregated Flows — Phase 0 findings

Date: 2026-11-25. Spec: `aggrflows/spec.md` (v1). Status: **repo inspection done; VM
preflight waiting on the owner (§2); open questions in §4.** No code has been changed.

## 1. Repo inspection (spec §4.1)

### 1.1 Language, packaging, process management

| | |
|---|---|
| Language | Python ≥ 3.12 (`.python-version`), package `hlflows` in `src/hlflows/` |
| Package manager | `uv` (pinned 0.11.28 on the VM), `uv.lock` committed, `uv_build` backend |
| Libraries | httpx (REST), websockets, msgspec (config + API types), polars (queries), typer (CLI), rich |
| Tests / lint | pytest + pytest-asyncio + respx; mypy `--strict`; ruff (line length 100) |
| Config | **TOML**, `/etc/hlflows/hlflows.toml` on the VM, parsed with msgspec structs (`forbid_unknown_fields=True`). Template: `hlflows.example.toml` |
| Process manager | **systemd**. `hlflows-recorder.service` runs all the time (`Restart=always`, `MemoryMax=700M`); timers: sync (hourly), dashboard + alerts (every 5 min), backup (daily 01:30 UTC) |
| Logging | stdout/stderr → journald, capped at 200 MB (`/etc/systemd/journald.conf.d/hlflows.conf`) |
| Deploy | `deploy/gcp/push.sh` on the Mac: `git archive HEAD` → VM → **`rm -rf /opt/hlflows`**, unpack, `setup-vm.sh BUCKET` (idempotent; restarts the recorder) |
| VM layout | code `/opt/hlflows` (wiped on every deploy), venv `/opt/hlflows-runtime`, data `/var/lib/hlflows`, config `/etc/hlflows`, user `hlflows` |
| Docker | **Not installed** by `setup-vm.sh`; nothing in the app uses it |

**Infra location for aggflows.** `/opt/hlflows` is deleted on every deploy, so nothing
stateful can live there. Proposed layout, following the existing split of code / data / config:

```
repo: deploy/aggflows/{Dockerfile.aggr, docker-compose.yml, aggr.config.json, setup-aggflows.sh}
VM:   /opt/aggflows/                 compose project; aggr-server clone pinned to aed6102 (kept across deploys)
      /etc/aggflows/aggr.config.json config (mounted read-only)
      /var/lib/aggflows/influx       InfluxDB data
      /var/lib/aggflows/aggr-products aggr-server product cache
```

Docker containers are managed by `restart: unless-stopped` (as in the spec) under the Docker
daemon, which systemd starts. The OI/funding poller is a new systemd unit
`hlflows-aggpoller.service` running `hlflows aggpoller` from the same venv (own process, so a
crash can't affect the recorder).

### 1.2 Storage: where HL CVD, OI and funding live

One SQLite database, `/var/lib/hlflows/hlflows.sqlite`, **already in WAL mode**
(`db.py: connect()`), `synchronous=NORMAL`, `busy_timeout=30s`, WAL capped at 64 MB.
Migrations are append-only (`db.MIGRATIONS`, `PRAGMA user_version`, currently 6). New tables
(`cex_oi_funding`, `agg_flow_bars_1h`) will be migration 7+. All timestamps are UTC ms; bar
`ts` is the bar open — same as the spec.

| Data | Table | Schema / units |
|---|---|---|
| HL taker flow (CVD source) | `bars` where `source='ws'`, `res='1m'` | `market` (`'BTC'` perp, `'HYPE/spot'` spot), `ts` (open, ms), OHLC, `volume` (coin), `n` (trades), `buy_sz`/`sell_sz` (coin), **`buy_ntl`/`sell_ntl` (USD/USDC notional — same unit as aggr `vbuy`/`vsell`)**, `quality` (`partial`, `inferred`, `low_significance`). `NULL` taker split = unknown. Older bars (`source='candle'`) have no taker split. |
| HL CVD itself | **not stored** | Computed at query time: `delta = buy_ntl − sell_ntl` summed per bar (`data.load_bars`), cumulated from the window start (`dashboard._cvd`). Coverage is tracked in `coverage`/`gaps` tables (`taker_cov` per bar). |
| HL OI + mark | `asset_ctx` | one row per coin per minute: `oi` (**coin units**), `mark_px`, `oracle_px`, `premium` (8h scale), `funding_1h` (current hour's predicted rate). USD OI = `oi × mark_px` at query time. |
| HL funding | `funding` | hourly realized: `rate_1h` (per hour), `premium`. `funding_8h = rate_1h × 8`. |
| Other venues' funding (from HL) | `predicted_funding` | HL's `predictedFundings` endpoint already gives `BinPerp`/`BybitPerp` predicted rates + `interval_h`, polled every 5 min. Useful as a cross-check for the poller; not a replacement (no OI). |
| HL liquidations | `liquidations` | `side` long/short, `ntl` USD, `quality='partial'` (watched wallets + HLP liquidator fills only). Could fill the "HL liquidations are absent" gap partially — see §4 Q7. |

### 1.3 Dashboard

- `hlflows dashboard` (`src/hlflows/dashboard.py`) gathers series in Python (polars, via
  the same query layer as `show`) and writes **one self-contained static HTML page** from
  `src/hlflows/dashboard_template.html` with the data inlined as JSON.
- Chart library: **Plotly 2.35.2** (CDN), stacked panels on one shared time axis, one scale
  per panel, no dual axes. Fixed colours: blue = buy/long/up, red = sell/short/down.
  Coin and timeframe (15m/1h/4h/1d) are picked in the page; there is a table view and a
  footprint overlay on 15m/1h.
- Rebuilt every 5 min by `hlflows-dashboard.timer` and served by Caddy (HTTPS + basic auth)
  from `/var/lib/hlflows-www/index.html`.
- Adding a panel = add series keys to `SERIES_KEYS` / `build_timeframe()` in `dashboard.py`
  and a trace + y-axis domain in `renderChart()` in the template. The aggflows panels will
  follow that pattern (no new framework).

### 1.4 Alerting

An alert channel exists: **ntfy push notifications** (`src/hlflows/alerts/`, config
`[alerts]`: `ntfy_server`, `ntfy_topic`, `ntfy_token`). `hlflows alerts` runs after every
dashboard build, applies rules with cooldowns, stores them in the `alerts` table, and can
also fire a Claude Code routine. There is **no Telegram** integration. Recommendation: reuse
ntfy (new rules: market silence, poller venue down, container restarts, disk, daily summary)
rather than add a second channel.

### 1.5 HL spot HYPE

**Yes, collected.** `[markets.spot_tokens] HYPE = "HYPE"` resolves to pair `@107`
(HYPE/USDC), stored as market `HYPE/spot` with significance `normal`
(`spot_primary = ["HYPE"]`); the recorder subscribes to its trades and writes 1m bars with
the taker split. So the `spot_hl` basket for HYPE can come from the existing collector.
(UBTC `@142`, UETH `@151`, USOL `@156` are also recorded, flagged `low_significance`.)

### 1.6 ZEC is not in the existing app

`markets.coins = ["BTC", "ETH", "SOL", "HYPE"]`. The HL perp `ZEC` exists (and spot UZEC
`@272`), but the existing collector records **no ZEC CVD, OI or funding**. For ZEC:
- perp_hl CVD can come from aggr-server's `HYPERLIQUID:ZEC` (fine, it's a trade collector);
- HL OI/funding for ZEC would need either adding ZEC to `markets.coins` in the VM's
  `hlflows.toml` (config change, no code change: the recorder then also tracks its trades,
  context, funding and wallets — more WebSocket subs and REST weight), or polling HL
  `metaAndAssetCtxs` in the new poller. See §4 Q6.

### 1.7 Venue symbols (checked live from the owner's Mac, BG IP — not the VM)

| Asset | Binance spot | Binance USDⓈ-M | Bybit spot | Bybit linear | OKX spot | OKX swap | Coinbase | HL perp |
|---|---|---|---|---|---|---|---|---|
| BTC | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ BTC-USD | ✓ |
| ETH | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ ETH-USD | ✓ |
| SOL | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ SOL-USD | ✓ |
| HYPE | ✓ | ✓ (**4h funding**) | ✓ | ✓ | ✓ | ✓ | ✓ HYPE-USD | ✓ |
| ZEC | ✓ | ✓ | **✗ "Not supported symbols"** | ✓ | ✓ | ✓ | ✓ ZEC-USD | ✓ |

So `BYBIT:ZECUSDT-SPOT` gets dropped; `COINBASE:ZEC-USD` exists (likely thin). aggr-server's
own product lists in Phase 1 are the final word for the aggr symbols. Field-level
differences from the spec are in [deviations.md](deviations.md).

## 2. VM preflight (spec §4.2) — owner to run

Not run yet: per standing instructions I don't ssh into the VM. Please run this from the repo
root on the Mac and paste the output back:

```sh
source deploy/gcp/gcp.env
gcloud compute ssh "$VM" --zone "$ZONE" --project "$PROJECT" -- bash -s <<'EOF'
curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/zone; echo
curl -s -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/machine-type; echo
for u in https://api.binance.com/api/v3/ping \
         https://fapi.binance.com/fapi/v1/ping \
         https://api.bybit.com/v5/market/time \
         https://stream.bybit.com \
         https://www.okx.com/api/v5/public/time \
         https://api.exchange.coinbase.com/time \
         https://api.hyperliquid.xyz/info ; do
  printf "%s " "$u"; curl -s -o /dev/null -w "%{http_code}\n" -m 10 "$u"; done
free -m; df -h / /var/lib/hlflows; nproc
docker --version 2>&1; docker compose version 2>&1
systemctl is-active hlflows-recorder; systemctl show hlflows-recorder -p MemoryCurrent
du -sh /var/lib/hlflows /var/lib/hlflows/hlflows.sqlite* 2>/dev/null
EOF
```

(`api.hyperliquid.xyz/info` answers 405/422 to a GET — any response means reachable.)

### What I expect, and why it matters

From the repo and memory: the VM is an **e2-micro (1 GB RAM, 2 shared vCPUs, 30 GB disk) in
us-central1-a**. Two decision rules in the spec will almost certainly fire:

1. **Geo-blocking.** Binance (`api.binance.com`, `fapi.binance.com`) returns 451 to US IPs,
   and Bybit blocks US IPs with 403. Both are likely blocked from us-central1. That is a
   stop-and-ask (Q1).
2. **RAM.** 1 GB total, with the recorder allowed up to 700 MB and a 1 GB swapfile. The spec
   needs ~2.5 GB free *after* the existing app (aggr + Influx get 1 GB each). The VM must be
   resized: e2-medium (4 GB) is the spec's recommendation (Q2). It leaves the free tier
   (~$25/month in us-central1 on-demand, a bit more in europe-west).

### Decision (2026-11-26) and geo-test (2026-12-04)

Owner chose: move to an **e2-medium in the cheapest European zone**. `deploy/gcp/geo-test.sh`
(throwaway e2-micros, REST endpoints only) found every venue reachable from both candidates:

| Zone | IP country | Binance | Binance Futures | Bybit | OKX | Coinbase | Hyperliquid |
|---|---|---|---|---|---|---|---|
| europe-west1-b | BE | 200 | 200 | 200 | 200 | 200 | 405 (reachable) |
| europe-north1-a | FI | 200 | 200 | 200 | 200 | 200 | 405 (reachable) |

Chosen: **europe-west1-b**. Move with `bash deploy/gcp/move-vm.sh europe-west1-b`.
WebSocket endpoints (used by aggr-server) get checked in Phase 1 via the `couldn't match` /
connection logs.

## 3. Smaller notes for later phases

- **Config format.** The app is TOML + msgspec, not YAML (no YAML dependency). I'll put the
  aggflows config in an `[aggflows]` section of `hlflows.toml` (same fields as spec §7.1),
  and record that in deviations.md.
- **Funding semantics already in the app**: HL `funding_1h` is per hour, so
  `funding_8h = rate × 8 / 1` matches the spec's formula with `funding_interval_h = 1`.
- **Deploys restart the recorder** (1–2 min permanent taker gap). The aggflows rollout should
  be batched into as few `push.sh` runs as possible. Docker/aggr will run independently of
  `push.sh` after its first setup, so later app deploys won't restart aggr-server.
- **Disk**: 30 GB, the existing app levels off at ~5–6 GB. InfluxDB at retention 50000 for
  ~22 markets should stay well under 2 GB; Docker images ~0.5 GB. Fine.
- **Backups**: the nightly SQLite backup will automatically include the new
  `cex_oi_funding` and `agg_flow_bars_1h` tables. The per-market 1m export (spec §7.3) can go
  to the existing bucket under `gs://hl-flows-storage/aggflows/` (Q4).

## 4. Open questions for the owner (spec §4.3 + findings)

1. **Binance / Bybit reachability** (only if the preflight shows 451/403): move the VM to a
   europe-west zone (new VM + disk snapshot; one recorder gap during the move), **or** drop
   BINANCE, BINANCE_FUTURES (and the Binance poller venue) and/or Bybit? Dropping both leaves
   OKX + Coinbase + HL, which removes most of the CEX perp volume.
2. **Resize the VM** to e2-medium (4 GB)? Required either way; it ends the free tier.
3. **Alert channel**: reuse the existing **ntfy** topic (my recommendation), or set up a
   Telegram bot?
4. **Nightly per-market export**: use the existing bucket (`gs://hl-flows-storage/aggflows/…`),
   a different bucket, or skip?
5. **First dashboard panels**: default BTC and HYPE — OK?
6. **ZEC on HL**: add `ZEC` to `markets.coins` in the VM's `hlflows.toml` (the recorder then
   collects ZEC like the other coins: trades, OI, funding, wallets), or have the new poller
   fetch HL ZEC OI/funding only (no change to the recorder)?
7. **HL liquidations**: the app already has partial HL liquidations (watched wallets + HLP
   liquidator). Include them in `liq_long_usd`/`liq_short_usd` as a separate, flagged
   `perp_hl` component, or keep v1 strictly to aggr data (HL = 0, as the spec says)?
