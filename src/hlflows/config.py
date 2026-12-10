"""Configuration loaded from a TOML file (see hlflows.example.toml)."""

from __future__ import annotations

import os
from pathlib import Path

import msgspec

from hlflows.timeutil import HOUR_MS, WEEKDAYS, parse_date

DEFAULT_CONFIG_PATHS = ("hlflows.toml",)


class StorageConfig(msgspec.Struct, forbid_unknown_fields=True):
    db_path: str = "data/hlflows.sqlite"
    data_dir: str = "data"
    # Positions older than this move from SQLite to data/positions/date=*.parquet
    # (`hlflows maintain`); at 300 wallets they grow ~80 MB/day in SQLite.
    positions_hot_days: int = 3
    # After that, SQLite keeps each archived day's hour-close rounds (~3% of the rows) for
    # this long, so 1h/4h/1d charts read their watchlist history without Parquet.
    positions_hourly_days: int = 35
    # `hlflows maintain --prune` deletes local Parquet (raw trades, archived positions)
    # older than this; run it only after those files are synced elsewhere. 0 = never.
    local_retention_days: int = 30


class ApiConfig(msgspec.Struct, forbid_unknown_fields=True):
    info_url: str = "https://api.hyperliquid.xyz/info"
    timeout_s: float = 20.0
    max_retries: int = 6


class RecorderConfig(msgspec.Struct, forbid_unknown_fields=True):
    ws_url: str = "wss://api.hyperliquid.xyz/ws"
    # Redundant connections, each subscribed to everything; trades are deduplicated. The
    # server closes a connection after ~3h ("Expired"), so each is replaced after
    # rotate_after_s while another one is live, and no data is lost. 0 = never rotate.
    ws_connections: int = 2
    rotate_after_s: float = 9000.0
    ping_interval_s: float = 30.0  # application-level ping; the server drops idle sockets
    dead_after_s: float = 60.0  # reconnect when nothing at all arrives for this long
    stale_trades_s: float = 300.0  # reconnect when a perp market has no trades for this long
    stale_ctx_s: float = 60.0  # reconnect when a coin's asset context stops updating
    subscribe_pause_s: float = 0.1  # between subscription messages
    reconnect_base_s: float = 1.0
    reconnect_cap_s: float = 60.0
    bar_grace_s: float = 5.0  # build a minute bar this long after the minute ends
    flush_grace_s: float = 120.0  # write an hour's raw trades to Parquet this long after it ends
    context_poll_s: float = 300.0  # REST metaAndAssetCtxs + predictedFundings
    funding_poll_offset_s: float = 90.0  # fetch fundingHistory this long after each hour
    candle_catchup_s: float = 21600.0  # refresh 1h/1d candles
    heartbeat_s: float = 10.0  # write stream health for `status`


HLP_VAULTS = [
    "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303",  # HLP (parent)
    "0x010461c14e146ac35fe42271bdc1134ee31c703a",
    "0x2e3d94f0562703b25c83308a05046ddaf9a8dd14",  # liquidator (verified from its fills)
    "0x2ed5c4484ea3ff8b57d5f2fb152a40d9f2b68308",
    "0x31ca8395cf837de08b24da3f660e77761dfb974b",
    "0x469f690213c467c39a23efacfd2816896009d7d8",
    "0x5e177e5e39c0f4e421f5865a6d8beed8d921cb70",
    "0xb0a55f13d22f66e6d495ac98113841b2326e9540",
]


class WalletsConfig(msgspec.Struct, forbid_unknown_fields=True):
    # Always watched, never pruned or auto-excluded. Optional labels in `labels`.
    manual: list[str] = msgspec.field(default_factory=list)
    labels: dict[str, str] = msgspec.field(default_factory=dict)
    max_active: int = 300
    poll_interval_s: float = 120.0
    poll_concurrency: int = 4
    # REST weight per minute for discovery: address probes (clearinghouseState = 2) and at
    # most one userRole check per minute (60) for newly watched wallets.
    probe_weight_per_min: int = 120
    # A trade at least this large (USD) moves its addresses to the front of the probe queue.
    large_trade_ntl: dict[str, float] = msgspec.field(
        default_factory=lambda: {"BTC": 1e6, "ETH": 5e5, "SOL": 2.5e5, "HYPE": 2.5e5, "ZEC": 2.5e5}
    )
    # A position at least this large (USD) in a coin qualifies a wallet for the watchlist.
    qualify_ntl: dict[str, float] = msgspec.field(
        default_factory=lambda: {"BTC": 5e5, "ETH": 2.5e5, "SOL": 1e5, "HYPE": 1e5, "ZEC": 1e5}
    )
    reprobe_days: float = 7.0
    dormant_after_h: float = 24.0
    exclude_vaults: bool = True
    exclude_mm: bool = True
    # Market-maker heuristic: many fills, mostly maker, small position vs volume traded.
    mm_min_fills: int = 1000
    mm_min_maker_share: float = 0.9
    mm_max_position_to_volume: float = 0.02
    known_vaults: list[str] = msgspec.field(default_factory=lambda: list(HLP_VAULTS))
    liquidators: list[str] = msgspec.field(
        default_factory=lambda: ["0x2e3d94f0562703b25c83308a05046ddaf9a8dd14"]
    )
    # Check a shrunk position's fills for liquidations when its previous liquidation price
    # was within this distance of the mark (percent), at most N checks per round.
    liq_check_distance_pct: float = 3.0
    max_fill_checks_per_round: int = 10
    liqmap_bucket_pct: float = 0.5
    liqmap_range_pct: float = 20.0


class AlertsConfig(msgspec.Struct, forbid_unknown_fields=True):
    """Rule-based alerts on the flows data (`hlflows alerts`), pushed via ntfy, with an
    optional Claude Code routine that writes a read of the situation (see README)."""

    enabled: bool = True
    flows_path: str = ""  # flows.json written by `dashboard --json`; "" = data_dir/flows.json
    timeframes: list[str] = msgspec.field(default_factory=lambda: ["1h", "4h", "1d"])
    disabled_rules: list[str] = msgspec.field(default_factory=list)
    # Divergence rules compare the last `window_bars` closed bars.
    window_bars: int = 6
    # Skip CVD-based rules when bars miss more of their taker split than this allows.
    min_taker_cov: float = 0.9
    # A rule doesn't repeat for the same coin/timeframe/direction within this many bars
    # (and never within min_cooldown_min); coin-level rules use coin_cooldown_min.
    cooldown_bars: int = 2
    min_cooldown_min: float = 60.0
    coin_cooldown_min: float = 240.0
    # premium_extreme: premium percentile vs its trailing window (funding.percentile_window_days)
    premium_pct_high: float = 95.0
    premium_pct_low: float = 5.0
    # cvd_divergence: price moved at least this much (%, per timeframe) while perp takers
    # leaned the other way by at least taker_share of volume.
    divergence_price_pct: dict[str, float] = msgspec.field(
        default_factory=lambda: {"15m": 0.5, "1h": 1.0, "4h": 2.0, "1d": 4.0, "1w": 8.0}
    )
    divergence_taker_share: float = 0.05
    # spot_perp_divergence: spot and perp takers lean opposite ways (primary spot markets)
    spot_perp_taker_share: float = 0.05
    # oi_change: open interest change over the last closed bar (%, per timeframe)
    oi_change_pct: dict[str, float] = msgspec.field(
        default_factory=lambda: {"15m": 1.5, "1h": 3.0, "4h": 5.0, "1d": 8.0, "1w": 15.0}
    )
    # liq_cluster: watched positions liquidating within this distance of the mark (USD)
    liq_cluster_distance_pct: float = 3.0
    liq_cluster_ntl: dict[str, float] = msgspec.field(
        default_factory=lambda: {"BTC": 25e6, "ETH": 15e6, "SOL": 5e6, "HYPE": 5e6, "ZEC": 5e6}
    )
    # liquidations: liquidations seen in the last closed 1h bar (USD)
    liquidations_ntl: dict[str, float] = msgspec.field(
        default_factory=lambda: {"BTC": 5e6, "ETH": 3e6, "SOL": 1e6, "HYPE": 1e6, "ZEC": 1e6}
    )
    # watch_flow: same-wallet watchlist net position change over the last closed bar (USD)
    watch_flow_ntl: dict[str, float] = msgspec.field(
        default_factory=lambda: {"BTC": 20e6, "ETH": 10e6, "SOL": 5e6, "HYPE": 5e6, "ZEC": 5e6}
    )
    watch_flow_timeframes: list[str] = msgspec.field(default_factory=lambda: ["4h", "1d"])
    # health: recorder or data older than this (minutes)
    stale_after_min: float = 15.0
    # Delivery: ntfy push (server + secret topic, optional access token).
    ntfy_server: str = "https://ntfy.sh"
    ntfy_topic: str = ""
    ntfy_token: str = ""
    max_pushes_per_run: int = 5  # more alerts than this in one run go out as one summary
    dashboard_url: str = ""  # e.g. https://yourname.duckdns.org (alerts link to the view)
    # Optional: fire a Claude Code routine (API trigger) with the alerts and a snapshot.
    routine_fire_url: str = ""
    routine_token: str = ""
    routine_min_interval_min: float = 15.0


class LiquidationProviderConfig(msgspec.Struct, forbid_unknown_fields=True):
    """Optional paid global liquidation stream. Off unless `name` and `api_key` are set."""

    name: str = ""  # adapter name registered in hlflows.liquidations.providers
    api_key: str = ""
    poll_s: float = 60.0


class MarketsConfig(msgspec.Struct, forbid_unknown_fields=True):
    coins: list[str] = msgspec.field(default_factory=lambda: ["BTC", "ETH", "SOL", "HYPE", "ZEC"])
    # Empty string = the canonical perp dex. HIP-3 builder dexes are ignored unless named here.
    dex: str = ""
    # Perp coin -> spot base token on Hyperliquid. Coins missing here get no spot market.
    spot_tokens: dict[str, str] = msgspec.field(
        default_factory=lambda: {"BTC": "UBTC", "ETH": "UETH", "SOL": "USOL", "HYPE": "HYPE"}
    )
    spot_quote: str = "USDC"
    # Spot markets that are a primary venue (not labelled low_significance).
    spot_primary: list[str] = msgspec.field(default_factory=lambda: ["HYPE"])


class TimeConfig(msgspec.Struct, forbid_unknown_fields=True):
    week_start: str = "monday"


class FundingConfig(msgspec.Struct, forbid_unknown_fields=True):
    percentile_window_days: int = 30


class RateLimitConfig(msgspec.Struct, forbid_unknown_fields=True):
    ip_weight_per_min: int = 1200
    # Share of the per-IP limit hlflows may use; the rest is headroom for manual use.
    ceiling_pct: float = 60.0


class ShowConfig(msgspec.Struct, forbid_unknown_fields=True):
    cvd_slope_bars: int = 20


class FootprintConfig(msgspec.Struct, forbid_unknown_fields=True):
    """Volume per price level within each bar (see footprint.py)."""

    # Price step (USD) the recorder stores footprint volume at, per coin; its spot market
    # uses the same. The dashboard merges levels into whole multiples of it, so finer only
    # costs rows. Coins missing here use the built-in step. After a change, run
    # `hlflows rebuild-footprint` so older bars use the new step too.
    tick: dict[str, float] = msgspec.field(
        default_factory=lambda: {"BTC": 5.0, "ETH": 0.25, "SOL": 0.02, "HYPE": 0.02, "ZEC": 0.1}
    )
    timeframes: list[str] = msgspec.field(default_factory=lambda: ["15m", "1h"])
    levels: int = 24  # price levels in a typical (median-range) bar on the dashboard
    keep_days: int = 35  # `hlflows maintain` deletes stored footprint older than this


AGG_POLL_VENUES = ("binance", "bybit", "okx", "bitget")  # polled by `hlflows aggpoller`
AGG_OI_VENUES = (*AGG_POLL_VENUES, "hl")  # hl comes from the recorder's own tables
# Seconds after the minute each venue is polled (defaults for aggflows.poll_offsets_s).
AGG_POLL_OFFSETS_S = {"binance": 2.0, "bybit": 5.0, "okx": 8.0, "bitget": 11.0}


class AggAssetConfig(msgspec.Struct, forbid_unknown_fields=True):
    """One asset's markets (spec §7.1). Market ids use aggr-server's EXCHANGE:symbol form;
    the final lists live in docs/aggflows/markets.md."""

    reference_market: str
    spot_cex: list[str]
    perp_cex: list[str]
    perp_hl: list[str]
    # venue -> venue-native symbol for OI/funding (binance, bybit, okx, bitget, hl)
    oi_venues: dict[str, str]
    spot_hl: str = ""  # an hlflows market id (e.g. "HYPE/spot") from the existing recorder
    thin_markets: list[str] = msgspec.field(default_factory=list)


def _agg_asset(coin: str, ref: str, coinbase: bool = True, bybit_spot: bool = True,
               spot_hl: str = "") -> AggAssetConfig:  # fmt: skip
    lo = coin.lower()
    spot = [f"BINANCE:{lo}usdt", f"OKEX:{coin}-USDT"]
    if coinbase:
        spot.insert(1, f"COINBASE:{coin}-USD")
    if bybit_spot:
        spot.append(f"BYBIT:{coin}USDT-SPOT")
    # Added 2026-12-06 (docs/aggflows/markets.md): Binance USDC, Bitget, Kraken (BTC is XBT).
    kraken = "XBT" if coin == "BTC" else coin
    spot += [f"BINANCE:{lo}usdc", f"BITGET:{coin}USDT-SPOT", f"KRAKEN:{kraken}/USD"]
    return AggAssetConfig(
        reference_market=ref,
        spot_cex=spot,
        perp_cex=[
            f"BINANCE_FUTURES:{lo}usdt",
            f"BYBIT:{coin}USDT",
            f"OKEX:{coin}-USDT-SWAP",
            f"BINANCE_FUTURES:{lo}usdc",
            f"BITGET:{coin}USDT",
        ],
        # From the recorder (it tracks its own gaps); aggr-server still collects
        # HYPERLIQUID:<coin> for the V3 cross-check.
        perp_hl=[f"HL:{coin}"],
        oi_venues={
            "binance": f"{coin}USDT",
            "bybit": f"{coin}USDT",
            "okx": f"{coin}-USDT-SWAP",
            "bitget": f"{coin}USDT",
            "hl": coin,
        },
        spot_hl=spot_hl,
    )


def _default_agg_assets() -> dict[str, AggAssetConfig]:
    return {
        "BTC": _agg_asset("BTC", "BINANCE_FUTURES:btcusdt"),
        "ETH": _agg_asset("ETH", "BINANCE_FUTURES:ethusdt"),
        "SOL": _agg_asset("SOL", "BINANCE_FUTURES:solusdt"),
        "HYPE": _agg_asset("HYPE", "HYPERLIQUID:HYPE", spot_hl="HYPE/spot"),
        # Bybit has no ZEC spot market (docs/aggflows/markets.md).
        "ZEC": _agg_asset("ZEC", "BINANCE_FUTURES:zecusdt", bybit_spot=False),
    }


class AggflowsConfig(msgspec.Struct, forbid_unknown_fields=True):
    """Cross-exchange flows (aggrflows/spec.md): aggr-server + the CEX OI/funding poller."""

    aggr_url: str = "http://127.0.0.1:3000"
    assets: dict[str, AggAssetConfig] = msgspec.field(default_factory=_default_agg_assets)
    # OI/funding poller (`hlflows aggpoller`): every poll_interval_s, aligned to the minute.
    poll_interval_s: float = 60.0
    poll_timeout_s: float = 10.0  # per HTTP call; each call is retried once
    # Seconds after the minute each venue is polled, so they don't all fire at once.
    poll_offsets_s: dict[str, float] = msgspec.field(
        default_factory=lambda: dict(AGG_POLL_OFFSETS_S)
    )
    # Binance lists non-8h funding intervals in /fapi/v1/fundingInfo; refreshed this often.
    binance_funding_info_s: float = 3600.0
    # Interface (`hlflows.aggflows.interface`): aggr-server /historical calls.
    aggr_timeout_s: float = 20.0
    cache_ttl_s: float = 30.0  # in-process cache of /historical responses (spec 7.3)
    # A market is silent after this long without a trade (spec 9); thin markets get longer.
    # In get_flow_bars a thin market with no trade in a bar still "reports" it if its last
    # trade was at most thin_silence_min before the bar's close.
    silence_min: int = 10
    thin_silence_min: int = 60
    # Assets that get the cross-exchange panels on the dashboard (when they are also
    # dashboard coins, markets.coins).
    dashboard_assets: list[str] = msgspec.field(
        default_factory=lambda: ["BTC", "ETH", "SOL", "HYPE", "ZEC"]
    )
    # UTC hour from which aggr-server bars carry taker volume in coin units (sbuy/ssell, our
    # patch 0007), e.g. "2026-12-10 09:00": the first full hour after that patch went live.
    # Bars before it (or with this empty) estimate coin volume from USD volume.
    coin_volume_since: str = ""


class Config(msgspec.Struct, forbid_unknown_fields=True):
    storage: StorageConfig = msgspec.field(default_factory=StorageConfig)
    api: ApiConfig = msgspec.field(default_factory=ApiConfig)
    markets: MarketsConfig = msgspec.field(default_factory=MarketsConfig)
    time: TimeConfig = msgspec.field(default_factory=TimeConfig)
    funding: FundingConfig = msgspec.field(default_factory=FundingConfig)
    rate_limit: RateLimitConfig = msgspec.field(default_factory=RateLimitConfig)
    show: ShowConfig = msgspec.field(default_factory=ShowConfig)
    recorder: RecorderConfig = msgspec.field(default_factory=RecorderConfig)
    wallets: WalletsConfig = msgspec.field(default_factory=WalletsConfig)
    liquidation_provider: LiquidationProviderConfig = msgspec.field(
        default_factory=LiquidationProviderConfig
    )
    alerts: AlertsConfig = msgspec.field(default_factory=AlertsConfig)
    footprint: FootprintConfig = msgspec.field(default_factory=FootprintConfig)
    aggflows: AggflowsConfig = msgspec.field(default_factory=AggflowsConfig)

    def validate(self) -> None:
        if self.time.week_start not in WEEKDAYS:
            raise ValueError(f"time.week_start must be one of {WEEKDAYS}")
        if not 1 <= self.recorder.ws_connections <= 5:
            raise ValueError("recorder.ws_connections must be 1-5 (Hyperliquid allows 10 per IP)")
        if not 0 < self.rate_limit.ceiling_pct <= 100:
            raise ValueError("rate_limit.ceiling_pct must be in (0, 100]")
        if self.funding.percentile_window_days < 1:
            raise ValueError("funding.percentile_window_days must be >= 1")
        if since := self.aggflows.coin_volume_since:
            try:
                since_ms = parse_date(since)
            except ValueError:
                raise ValueError(f"aggflows.coin_volume_since: not a date: {since!r}") from None
            if since_ms % HOUR_MS:
                raise ValueError("aggflows.coin_volume_since must be on the hour (UTC)")
        self.markets.coins = list(dict.fromkeys(self.markets.coins))  # a repeated coin: once
        # A per-coin table from a config written before a coin was added lacks it: use the
        # built-in value for the coins it leaves out.
        w0, a0, f0 = WalletsConfig(), AlertsConfig(), FootprintConfig()
        w, al = self.wallets, self.alerts
        w.qualify_ntl = {**w0.qualify_ntl, **w.qualify_ntl}
        w.large_trade_ntl = {**w0.large_trade_ntl, **w.large_trade_ntl}
        al.liq_cluster_ntl = {**a0.liq_cluster_ntl, **al.liq_cluster_ntl}
        al.liquidations_ntl = {**a0.liquidations_ntl, **al.liquidations_ntl}
        al.watch_flow_ntl = {**a0.watch_flow_ntl, **al.watch_flow_ntl}
        self.footprint.tick = {**f0.tick, **self.footprint.tick}
        for name, table in (("qualify_ntl", self.wallets.qualify_ntl),
                            ("large_trade_ntl", self.wallets.large_trade_ntl)):  # fmt: skip
            missing = set(self.markets.coins) - set(table)
            if missing:
                raise ValueError(f"wallets.{name} has no threshold for {sorted(missing)}")
        self.wallets.manual = [a.lower() for a in self.wallets.manual]
        from hlflows.timeutil import TIMEFRAMES

        bad_tfs = set(self.alerts.timeframes + self.alerts.watch_flow_timeframes) - set(TIMEFRAMES)
        if bad_tfs:
            raise ValueError(f"alerts timeframes not recognised: {sorted(bad_tfs)}")
        for name in self.footprint.timeframes:
            tf = TIMEFRAMES.get(name)
            if tf is None or tf.fixed_ms is None or not 15 * 60_000 <= tf.fixed_ms <= 86_400_000:
                raise ValueError(f"footprint.timeframes: {name!r} must be one of 15m-1d")
        if any(v <= 0 for v in self.footprint.tick.values()) or self.footprint.levels < 1:
            raise ValueError("footprint.tick values and footprint.levels must be positive")
        unknown = set(self.markets.spot_tokens) - set(self.markets.coins)
        if unknown:
            raise ValueError(f"markets.spot_tokens has coins not in markets.coins: {unknown}")
        agg = self.aggflows
        for coin, a in agg.assets.items():
            bad = set(a.oi_venues) - set(AGG_OI_VENUES)
            if bad:
                raise ValueError(f"aggflows.assets.{coin}.oi_venues: unknown venues {sorted(bad)}")
            extra = set(a.thin_markets) - set(a.spot_cex + a.perp_cex + a.perp_hl)
            if extra:
                raise ValueError(
                    f"aggflows.assets.{coin}.thin_markets: not its markets {sorted(extra)}"
                )
        unknown = set(agg.dashboard_assets) - set(agg.assets)
        if unknown:
            raise ValueError(f"aggflows.dashboard_assets: unknown assets {sorted(unknown)}")
        # A config written before a venue was added lacks its offset: use the default.
        agg.poll_offsets_s = {**AGG_POLL_OFFSETS_S, **agg.poll_offsets_s}
        bad = set(agg.poll_offsets_s) - set(AGG_POLL_VENUES)
        if bad or any(not 0 <= v < agg.poll_interval_s for v in agg.poll_offsets_s.values()):
            raise ValueError(f"aggflows.poll_offsets_s: venues {'/'.join(AGG_POLL_VENUES)}, "
                             "0 <= offset < poll_interval_s")  # fmt: skip
        if not 0 < 2 * agg.poll_timeout_s < agg.poll_interval_s:
            raise ValueError("aggflows.poll_timeout_s: two attempts must fit in poll_interval_s")

    def weight_budget_lines(self) -> tuple[float, list[str]]:
        """Estimated steady-state REST weight per minute, with the arithmetic."""
        w, r = self.wallets, self.recorder
        n_perps = len(self.markets.coins)
        n_markets = n_perps + len(self.markets.spot_tokens)
        items = [
            (f"wallet polling: {w.max_active} wallets x 2 x 60/{w.poll_interval_s:g}s",
             w.max_active * 2 * 60 / w.poll_interval_s),
            (f"liquidation fill checks: {w.max_fill_checks_per_round} x ~21 per round",
             w.max_fill_checks_per_round * 21 * 60 / w.poll_interval_s),
            ("address probing (configured sub-budget)", float(w.probe_weight_per_min)),
            (f"context + predicted funding: 40 per {r.context_poll_s:g}s",
             40 * 60 / r.context_poll_s),
            (f"funding history: {n_perps} x ~21 per hour", n_perps * 21 / 60),
            (f"liquidator fills: {len(w.liquidators)} x ~21 per hour",
             len(w.liquidators) * 21 / 60),
            (f"candles: {n_markets} x 2 x ~21 per {r.candle_catchup_s:g}s",
             n_markets * 2 * 21 * 60 / r.candle_catchup_s),
        ]  # fmt: skip
        total = sum(v for _, v in items)
        return total, [f"{v:7.1f}  {name}" for name, v in items]

    @property
    def weight_ceiling(self) -> int:
        return int(self.rate_limit.ip_weight_per_min * self.rate_limit.ceiling_pct / 100)


def load_config(path: str | Path | None = None) -> Config:
    """Load config from `path`, $HLFLOWS_CONFIG, or ./hlflows.toml; defaults if none exist."""
    candidates: list[Path] = []
    if path is not None:
        candidates = [Path(path)]
    elif env := os.environ.get("HLFLOWS_CONFIG"):
        candidates = [Path(env)]
    else:
        candidates = [Path(p) for p in DEFAULT_CONFIG_PATHS]

    for candidate in candidates:
        if candidate.exists():
            cfg = msgspec.toml.decode(candidate.read_bytes(), type=Config)
            cfg.validate()
            return cfg
    if path is not None:
        raise FileNotFoundError(path)
    cfg = Config()
    cfg.validate()
    return cfg
