"""The aggflows interface (spec 7.2): the only code that reads aggr-server and cex_oi_funding.

    flows = AggFlows.from_config(cfg, conn)
    flows.get_flow_bars("BTC", "perp_cex", "1h", start_ms, end_ms)   # polars DataFrame
    flows.get_cvd("BTC", "spot_cex", "1h", weekly_open_ms)
    flows.get_oi_funding("HYPE", "1h", start_ms)
    flows.get_event_snapshot("SOL", ts_ms)                           # dict

Rules (spec 3): UTC, ms epoch, a bar's ts is its open. Nothing is interpolated or
forward-filled: a market or venue without data in a bar is left out of that bar's sums and
the bar is flagged partial. get_event_snapshot(ts) only uses data known by ts.

Baskets: spot_cex, perp_cex (aggr-server markets), perp_hl and spot_hl (Hyperliquid, from
the existing recorder's 1m bars: "HL:BTC", "HL:HYPE/spot"), and the derived spot_all =
spot_cex + spot_hl and perp_all = perp_cex + perp_hl. A recorder market reports a bar only
if the recorder's taker coverage spans the whole bar (it knows its own gaps, which
aggr-server doesn't); an aggr-server market reports a bar it traded in.
"""

from __future__ import annotations

import bisect
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from typing import Any

import polars as pl

from hlflows.aggflows import normalize
from hlflows.aggflows.aggr import AGGR_TIMEFRAMES_MS, SETTLE_MS, AggrClient
from hlflows.config import AGG_OI_VENUES, AggAssetConfig, AggflowsConfig, Config
from hlflows.data import bucket_expr, bucket_starts, load_bars
from hlflows.timeutil import (
    DAY_MS,
    HOUR_MS,
    MINUTE_MS,
    TIMEFRAMES,
    bucket_start,
    floor_ms,
    next_bucket_start,
    now_ms,
    parse_date,
)

BASKETS = ("spot_cex", "spot_hl", "perp_cex", "perp_hl", "spot_all", "perp_all")
DERIVED_BASKETS = {"spot_all": ("spot_cex", "spot_hl"), "perp_all": ("perp_cex", "perp_hl")}
CALENDAR_TIMEFRAMES = ("1w", "1M")  # summed from 1d bars here (spec 7.2)
FLOW_TIMEFRAMES = (*AGGR_TIMEFRAMES_MS, *CALENDAR_TIMEFRAMES)
HL_PREFIX = "HL:"  # "HL:<market>": a market of the recorder's bars table (perp_hl, spot_hl)
SNAPSHOT_WINDOWS_MIN = {"1h": 60, "4h": 240, "24h": 1440}
# get_event_snapshot: OI "at" a moment is the latest ok poll in the minutes before it, at most
# this many minutes old (polls are per minute; one failed poll shouldn't blank a venue).
OI_TOLERANCE_MIN = 2
# Coin units of aggr-server markets: converted per bar up to this timeframe (base_flows).
BASE_TF_MS = HOUR_MS
PCTILE_DAYS = 30

MARKET_FLOW_SCHEMA: dict[str, Any] = {
    "market": pl.String,
    "ts": pl.Int64,
    "close": pl.Float64,
    "buy_usd": pl.Float64,
    "sell_usd": pl.Float64,
    # Taker volume in coin units: recorder markets exact; aggr-server markets recorded
    # (patch 0007) from [aggflows] coin_volume_since, before it estimated from quote volume
    # at the market's last trade price per hour (per bar for bars of 1h or less).
    "buy_base": pl.Float64,
    "sell_base": pl.Float64,
    "trades": pl.Int64,
    "liq_long_usd": pl.Float64,
    "liq_short_usd": pl.Float64,
    # Recorder markets: the taker split covers the whole bar. None for aggr-server markets.
    "covered": pl.Boolean,
}
FLOW_SCHEMA: dict[str, Any] = {
    "ts": pl.Int64,
    "close_ref": pl.Float64,
    "buy_usd": pl.Float64,
    "sell_usd": pl.Float64,
    "delta_usd": pl.Float64,
    "delta_ratio": pl.Float64,
    "delta_base": pl.Float64,  # buy - sell in coin units (MARKET_FLOW_SCHEMA buy_base)
    "liq_long_usd": pl.Float64,
    "liq_short_usd": pl.Float64,
    "trades": pl.Int64,
    "markets_expected": pl.Int64,
    "markets_reporting": pl.Int64,
    "complete": pl.Boolean,
    "partial": pl.Boolean,
    "missing_markets": pl.List(pl.String),
}
CVD_SCHEMA: dict[str, Any] = {
    "ts": pl.Int64,
    "close_ref": pl.Float64,
    "delta_usd": pl.Float64,
    "cvd_usd": pl.Float64,
    "complete": pl.Boolean,
    "partial": pl.Boolean,
    "partial_since_anchor": pl.Boolean,
}
OI_ROW_SCHEMA: dict[str, Any] = {
    "ts": pl.Int64,
    "venue": pl.String,
    "oi_base": pl.Float64,
    "oi_usd": pl.Float64,
    "funding_8h": pl.Float64,
    "ok": pl.Int64,
}


def to_market_flows(bars: pl.DataFrame, exact_since: int | None = None) -> pl.DataFrame:
    """aggr-server bar fields -> flow fields (MARKET_FLOW_SCHEMA).

    Liquidation side (spec 5.1): aggr records a liquidation on the side of the forced
    order, so lsell (forced sells) = longs liquidated and lbuy = shorts liquidated.

    Coin units: a bar opening at or after `exact_since` takes the recorded sbuy/ssell
    (patch 0007); earlier bars, and any without them, estimate quote volume / close."""

    def base(quote: str, size: str) -> pl.Expr:
        estimate = (pl.col(quote) / pl.col("close")).fill_null(0.0)
        if exact_since is None:
            return estimate
        exact = (pl.col("ts") >= exact_since) & pl.col(size).is_not_null()
        return pl.when(exact).then(pl.col(size)).otherwise(estimate)

    return bars.select(
        "market",
        "ts",
        "close",
        pl.col("vbuy").alias("buy_usd"),
        pl.col("vsell").alias("sell_usd"),
        base("vbuy", "sbuy").alias("buy_base"),
        base("vsell", "ssell").alias("sell_base"),
        (pl.col("cbuy") + pl.col("csell")).round().cast(pl.Int64).alias("trades"),
        pl.col("lsell").alias("liq_long_usd"),
        pl.col("lbuy").alias("liq_short_usd"),
        pl.lit(None, dtype=pl.Boolean).alias("covered"),
    )


def _ratio(delta: float, total: float) -> float | None:
    return delta / total if total else None


def _pct(new: float, old: float) -> float | None:
    return (new - old) / old * 100 if old else None


def _oiw(values: Iterable[tuple[float, float]]) -> float | None:
    """OI-weighted funding: sum(funding_8h * oi_usd) / sum(oi_usd) (spec 6.3)."""
    pairs = list(values)
    total = sum(oi for oi, _ in pairs)
    return sum(oi * f for oi, f in pairs) / total if total else None


class AggFlows:
    def __init__(
        self,
        cfg: AggflowsConfig,
        conn: sqlite3.Connection,
        aggr: AggrClient | None = None,
        week_start: str = "monday",
        now: Callable[[], int] = now_ms,
    ) -> None:
        self.cfg = cfg
        self.conn = conn
        self.aggr = aggr or AggrClient(cfg.aggr_url, cfg.aggr_timeout_s, cfg.cache_ttl_s)
        self.week_start = week_start
        self._now = now
        self.coin_volume_since = (
            parse_date(cfg.coin_volume_since) if cfg.coin_volume_since else None
        )

    @classmethod
    def from_config(cls, cfg: Config, conn: sqlite3.Connection) -> AggFlows:
        return cls(cfg.aggflows, conn, week_start=cfg.time.week_start)

    # ------------------------------------------------------------------ markets

    def asset(self, asset: str) -> AggAssetConfig:
        try:
            return self.cfg.assets[asset]
        except KeyError:
            raise ValueError(
                f"unknown asset {asset!r}; configured: {', '.join(self.cfg.assets)}"
            ) from None

    def basket_markets(self, asset: str, basket: str) -> list[str]:
        """Markets in `basket` for `asset`; recorder markets as "HL:<market>"."""
        a = self.asset(asset)
        if basket not in BASKETS:
            raise ValueError(f"unknown basket {basket!r}; choose from {', '.join(BASKETS)}")
        out: list[str] = []
        for part in DERIVED_BASKETS.get(basket, (basket,)):
            if part == "spot_hl":
                out += [HL_PREFIX + a.spot_hl] if a.spot_hl else []
            else:
                out += getattr(a, part)
        return list(dict.fromkeys(out))

    def _hl_flows(self, label: str, tf_ms: int, start: int, end: int) -> pl.DataFrame:
        """A recorder market's taker flow per `tf_ms` bar, from its 1m bars (data.load_bars).
        Bars without any taker split are left out; covered = the taker split spans the
        whole bar (up to now). The recorder has no liquidations here (see
        get_hl_liquidations)."""
        tf = TIMEFRAMES[next(n for n, ms in AGGR_TIMEFRAMES_MS.items() if ms == tf_ms)]
        bars = load_bars(
            self.conn, label.removeprefix(HL_PREFIX), tf, start, end, self.week_start,
            now=self._now(),
        ).filter(pl.col("buy_ntl").is_not_null())  # fmt: skip
        return bars.select(
            pl.lit(label).alias("market"),
            "ts",
            pl.col("c").alias("close"),
            pl.col("buy_ntl").alias("buy_usd"),
            pl.col("sell_ntl").alias("sell_usd"),
            pl.col("buy_sz").alias("buy_base"),
            pl.col("sell_sz").alias("sell_base"),
            pl.col("n").alias("trades"),
            pl.lit(0.0).alias("liq_long_usd"),
            pl.lit(0.0).alias("liq_short_usd"),
            pl.col("taker").alias("covered"),
        ).cast(MARKET_FLOW_SCHEMA)  # type: ignore[arg-type]

    def market_flows(self, markets: list[str], tf_ms: int, start: int, end: int) -> pl.DataFrame:
        """Per-market flow bars opening in [floor(start), end) (MARKET_FLOW_SCHEMA)."""
        aggr_markets = [m for m in markets if not m.startswith(HL_PREFIX)]
        frames = [pl.DataFrame(schema=MARKET_FLOW_SCHEMA)]
        if aggr_markets:
            bars = to_market_flows(
                self.aggr.bars(aggr_markets, tf_ms, start, end), self.coin_volume_since
            )
            if tf_ms > BASE_TF_MS:
                base = self.base_flows(aggr_markets, tf_ms, start, end)
                bars = (
                    bars.drop("buy_base", "sell_base")
                    .join(base, on=["market", "ts"], how="left")
                    .with_columns(pl.col("buy_base", "sell_base").fill_null(0.0))
                    .select(list(MARKET_FLOW_SCHEMA))
                )
            frames.append(bars)
        for m in markets:
            if m.startswith(HL_PREFIX):
                frames.append(self._hl_flows(m, tf_ms, floor_ms(start, tf_ms), end))
        return pl.concat(frames).filter(
            (pl.col("ts") >= floor_ms(start, tf_ms)) & (pl.col("ts") < end)
        )

    def base_flows(self, markets: list[str], tf_ms: int, start: int, end: int) -> pl.DataFrame:
        """Coin-unit taker volume of aggr-server markets per `tf_ms` bar, summed from
        BASE_TF_MS bars: recorded (from coin_volume_since) or each converted at its own last
        trade price; one price for a whole 4h or 1d bar would be further off."""
        bars = self.aggr.bars(markets, BASE_TF_MS, floor_ms(start, tf_ms), end)
        hourly = to_market_flows(bars, self.coin_volume_since)
        return hourly.group_by("market", (pl.col("ts") - pl.col("ts") % tf_ms).alias("ts")).agg(
            pl.col("buy_base").sum(), pl.col("sell_base").sum()
        )

    # ------------------------------------------------------------------ flow bars

    def get_flow_bars(
        self,
        asset: str,
        basket: str,
        timeframe: str,
        start_ms: int,
        end_ms: int | None = None,
    ) -> pl.DataFrame:
        """Basket flow per bar opening in [start, end) (FLOW_SCHEMA), oldest first.

        Basket values sum the basket's markets for the same bar. An aggr-server market
        reports a bar if it traded in it, or (thin markets) if its last trade was at most
        thin_silence_min before the bar's close; a recorder market ("HL:...") if its taker
        coverage spans the bar. Bars where no basket market has data are omitted.
        complete is False until aggr-server has settled the bar (close + 2 min)."""
        if timeframe in CALENDAR_TIMEFRAMES:
            return self._calendar_flow_bars(asset, basket, timeframe, start_ms, end_ms)
        return self.get_baskets_flow_bars(asset, [basket], timeframe, start_ms, end_ms)[basket]

    def get_baskets_flow_bars(
        self,
        asset: str,
        baskets: Iterable[str],
        timeframe: str,
        start_ms: int,
        end_ms: int | None = None,
    ) -> dict[str, pl.DataFrame]:
        """get_flow_bars for several baskets of one asset, from one aggr-server request
        (aggr-server timeframes only)."""
        members = {b: self.basket_markets(asset, b) for b in baskets}
        return self.get_groups_flow_bars(asset, members, timeframe, start_ms, end_ms)

    def get_groups_flow_bars(
        self,
        asset: str,
        groups: Mapping[str, list[str]],
        timeframe: str,
        start_ms: int,
        end_ms: int | None = None,
    ) -> dict[str, pl.DataFrame]:
        """Like get_baskets_flow_bars for any named groups of the asset's markets (e.g.
        one venue's), with the same reporting rules; one aggr-server request."""
        if timeframe not in AGGR_TIMEFRAMES_MS:
            choices = ", ".join(AGGR_TIMEFRAMES_MS)
            raise ValueError(f"timeframe {timeframe!r}: choose from {choices}")
        a = self.asset(asset)
        members = dict(groups)
        markets = list(dict.fromkeys(m for ms in members.values() for m in ms))
        now = self._now()
        end = now if end_ms is None else end_ms
        tf_ms = AGGR_TIMEFRAMES_MS[timeframe]
        start = floor_ms(start_ms, tf_ms)
        if not markets or start >= end:
            return {b: pl.DataFrame(schema=FLOW_SCHEMA) for b in members}
        thin = {m for m in markets if m in a.thin_markets}
        thin_ms = self.cfg.thin_silence_min * MINUTE_MS
        lookback = -(-thin_ms // tf_ms) * tf_ms if thin else 0
        mf = self.market_flows([*markets, a.reference_market], tf_ms, start - lookback, end)
        return {
            b: self._basket_rows(mf, ms, a.reference_market, thin & set(ms), tf_ms, start, now)
            if ms
            else pl.DataFrame(schema=FLOW_SCHEMA)
            for b, ms in members.items()
        }

    def _basket_rows(
        self,
        mf: pl.DataFrame,
        markets: list[str],
        ref: str,
        thin: set[str],
        tf_ms: int,
        start: int,
        now: int,
    ) -> pl.DataFrame:
        thin_ms = self.cfg.thin_silence_min * MINUTE_MS
        ref_close = {
            ts: c for ts, c in mf.filter(pl.col("market") == ref).select("ts", "close").iter_rows()
        }
        basket = mf.filter(pl.col("market").is_in(markets))
        traded: dict[str, list[int]] = {m: [] for m in thin}
        by_ts: dict[int, list[dict[str, Any]]] = {}
        for r in basket.sort("ts").iter_rows(named=True):
            if r["market"] in thin and r["trades"] > 0:
                traded[r["market"]].append(r["ts"])
            if r["ts"] >= start:
                by_ts.setdefault(r["ts"], []).append(r)
        rows = []
        for ts in sorted(by_ts):
            bars = by_ts[ts]
            reporting = {b["market"] for b in bars if b["trades"] > 0 and b["covered"] is not False}
            bar_ref = min(ts + tf_ms, now)
            for m in thin - reporting:
                i = bisect.bisect_right(traded[m], ts) - 1
                if i >= 0 and bar_ref - (traded[m][i] + tf_ms) <= thin_ms:
                    reporting.add(m)
            missing = [m for m in markets if m not in reporting]
            buy = sum(b["buy_usd"] for b in bars)
            sell = sum(b["sell_usd"] for b in bars)
            delta_base = sum(b["buy_base"] - b["sell_base"] for b in bars)
            rows.append(
                (
                    ts,
                    ref_close.get(ts),
                    buy,
                    sell,
                    buy - sell,
                    _ratio(buy - sell, buy + sell),
                    delta_base,
                    sum(b["liq_long_usd"] for b in bars),
                    sum(b["liq_short_usd"] for b in bars),
                    sum(b["trades"] for b in bars),
                    len(markets),
                    len(markets) - len(missing),
                    ts + tf_ms + SETTLE_MS <= now,
                    bool(missing),
                    missing,
                )
            )
        return pl.DataFrame(rows, schema=FLOW_SCHEMA, orient="row")

    def _calendar_flow_bars(
        self, asset: str, basket: str, timeframe: str, start_ms: int, end_ms: int | None
    ) -> pl.DataFrame:
        """1w / 1M bars summed from 1d bars. A bucket is partial if any of its days is,
        or if a day up to now has no data at all."""
        tf = TIMEFRAMES[timeframe]
        now = self._now()
        end = now if end_ms is None else end_ms
        daily = self.get_flow_bars(
            asset, basket, "1d", bucket_start(start_ms, tf, self.week_start), end
        )
        if daily.is_empty():
            return daily
        daily = daily.with_columns(bucket_expr(tf, self.week_start).alias("bucket"))
        rows = []
        for (bucket,), g in daily.sort("ts").group_by(["bucket"], maintain_order=True):
            assert isinstance(bucket, int)
            bucket_end = next_bucket_start(bucket, tf)
            days_due = -(-(min(bucket_end, now) - bucket) // DAY_MS)
            closes = g["close_ref"].drop_nulls()
            buy, sell = float(g["buy_usd"].sum()), float(g["sell_usd"].sum())
            missing = sorted({m for ms in g["missing_markets"].to_list() for m in ms})
            rows.append(
                (
                    bucket,
                    closes[-1] if len(closes) else None,
                    buy,
                    sell,
                    buy - sell,
                    _ratio(buy - sell, buy + sell),
                    float(g["delta_base"].sum()),
                    float(g["liq_long_usd"].sum()),
                    float(g["liq_short_usd"].sum()),
                    int(g["trades"].sum()),
                    int(g["markets_expected"].max()),  # type: ignore[arg-type]
                    int(g["markets_reporting"].min()),  # type: ignore[arg-type]
                    bool(g["complete"].all()) and bucket_end + SETTLE_MS <= now,
                    bool(g["partial"].any()) or g.height < days_due,
                    missing,
                )
            )
        return pl.DataFrame(rows, schema=FLOW_SCHEMA, orient="row")

    # ------------------------------------------------------------------ CVD

    def get_cvd(
        self,
        asset: str,
        basket: str,
        timeframe: str,
        anchor_ms: int,
        end_ms: int | None = None,
    ) -> pl.DataFrame:
        """Cumulative delta_usd from 0 at `anchor_ms` (a bar open of `timeframe`), oldest
        first (CVD_SCHEMA). There is no unanchored CVD.

        partial_since_anchor: some bar between the anchor and this one (inclusive) was
        partial, or had no data at all (e.g. before collection started)."""
        if timeframe not in FLOW_TIMEFRAMES:
            raise ValueError(f"timeframe {timeframe!r}: choose from {', '.join(FLOW_TIMEFRAMES)}")
        tf = TIMEFRAMES[timeframe]
        if bucket_start(anchor_ms, tf, self.week_start) != anchor_ms:
            raise ValueError(f"anchor {anchor_ms} is not a {timeframe} bar open")
        bars = self.get_flow_bars(asset, basket, timeframe, anchor_ms, end_ms)
        end = self._now() if end_ms is None else end_ms
        return self.cvd_from_bars(bars, timeframe, anchor_ms, end)

    def cvd_from_bars(
        self, bars: pl.DataFrame, timeframe: str, anchor_ms: int, end_ms: int
    ) -> pl.DataFrame:
        """get_cvd's line from flow bars already loaded (they must cover anchor..end)."""
        tf = TIMEFRAMES[timeframe]
        present = {r["ts"]: r for r in bars.filter(pl.col("ts") >= anchor_ms).iter_rows(named=True)}
        rows = []
        cvd, tainted = 0.0, False
        for ts in bucket_starts(tf, anchor_ms, end_ms, self.week_start):
            r = present.get(ts)
            if r is None:
                tainted = True  # a bar with no data: the CVD after it is missing flow
                continue
            cvd += r["delta_usd"]
            tainted = tainted or r["partial"]
            rows.append(
                (ts, r["close_ref"], r["delta_usd"], cvd, r["complete"], r["partial"], tainted)
            )
        return pl.DataFrame(rows, schema=CVD_SCHEMA, orient="row")

    # ------------------------------------------------------------------ OI and funding

    def oi_venues(self, asset: str) -> list[str]:
        a = self.asset(asset)
        return [v for v in AGG_OI_VENUES if v in a.oi_venues]

    def oi_rows(self, asset: str, start: int, end: int) -> pl.DataFrame:
        """Per-minute OI/funding rows in [start, end) for every venue (OI_ROW_SCHEMA).

        CEX rows come from the poller (keyed by poll minute, fetched a few seconds in);
        HL rows from the recorder's asset_ctx (keyed by minute, last sample in it), mapped
        to the same units: oi_usd = oi x mark, funding_8h = hourly rate x 8."""
        a = self.asset(asset)
        cex = [v for v in self.oi_venues(asset) if v != "hl"]
        rows: list[tuple[Any, ...]] = []
        if cex:
            rows += self.conn.execute(
                f"""SELECT ts_ms, venue, oi_base, oi_usd, funding_8h, ok FROM cex_oi_funding
                    WHERE asset = ? AND ts_ms >= ? AND ts_ms < ?
                      AND venue IN ({",".join("?" * len(cex))})""",
                (asset, start, end, *cex),
            ).fetchall()
        if "hl" in a.oi_venues:
            for ts, oi, mark, f1h in self.conn.execute(
                """SELECT ts, oi, mark_px, funding_1h FROM asset_ctx
                   WHERE coin = ? AND ts >= ? AND ts < ?""",
                (a.oi_venues["hl"], start, end),
            ):
                rows.append(
                    (ts, "hl", oi, normalize.oi_usd(oi, mark), normalize.funding_8h(f1h, 1), 1)
                )
        return pl.DataFrame([tuple(r) for r in rows], schema=OI_ROW_SCHEMA, orient="row").sort(
            "ts", "venue"
        )

    def oi_schema(self, asset: str) -> dict[str, Any]:
        schema: dict[str, Any] = {"ts": pl.Int64}
        for v in self.oi_venues(asset):
            schema |= {
                f"oi_base_{v}": pl.Float64,
                f"oi_usd_{v}": pl.Float64,
                f"funding_8h_{v}": pl.Float64,
                f"ok_{v}": pl.Boolean,
            }
        return schema | {
            "oi_base_total": pl.Float64,
            "oi_usd_total": pl.Float64,
            "oi_change_pct": pl.Float64,
            "funding_8h_oiw": pl.Float64,
            "venues_expected": pl.Int64,
            "venues_reporting": pl.Int64,
            "complete": pl.Boolean,
            "partial": pl.Boolean,
        }

    def get_oi_funding(
        self, asset: str, timeframe: str, start_ms: int, end_ms: int | None = None
    ) -> pl.DataFrame:
        """OI and funding per bar opening in [start, end), oldest first (see oi_schema).

        Per venue, the bar's values are its last ok poll in the bar; ok_<venue> is False when
        it had none (values null). Totals and the OI-weighted funding use ok venues only.
        oi_change_pct compares oi_usd_total with the previous bar over the venues ok in
        both. Bars where no venue has a row at all are omitted."""
        if timeframe not in FLOW_TIMEFRAMES:
            raise ValueError(f"timeframe {timeframe!r}: choose from {', '.join(FLOW_TIMEFRAMES)}")
        tf = TIMEFRAMES[timeframe]
        venues = self.oi_venues(asset)
        schema = self.oi_schema(asset)
        now = self._now()
        end = now if end_ms is None else end_ms
        first = bucket_start(start_ms, tf, self.week_start)
        df = self.oi_rows(asset, first, end)
        if df.is_empty():
            return pl.DataFrame(schema=schema)
        df = df.with_columns(bucket_expr(tf, self.week_start).alias("bucket"))
        last_ok = (
            df.filter(pl.col("ok") == 1)
            .group_by("bucket", "venue")
            .agg(pl.col("oi_base", "oi_usd", "funding_8h").sort_by("ts").last())
        )
        vals: dict[int, dict[str, tuple[float, float, float]]] = {}
        for bucket, venue, oi_base, oi_usd, f8 in last_ok.iter_rows():
            vals.setdefault(bucket, {})[venue] = (oi_base, oi_usd, f8)
        rows = []
        for bucket in sorted(df["bucket"].unique().to_list()):
            cur = vals.get(bucket, {})
            row: list[Any] = [bucket]
            for v in venues:
                row += [*cur[v], True] if v in cur else [None, None, None, False]
            prev = vals.get(bucket_start(bucket - 1, tf, self.week_start), {})
            both = [v for v in cur if v in prev]
            change = (
                _pct(sum(cur[v][1] for v in both), sum(prev[v][1] for v in both)) if both else None
            )
            row += [
                sum(x[0] for x in cur.values()) if cur else None,
                sum(x[1] for x in cur.values()) if cur else None,
                change,
                _oiw((x[1], x[2]) for x in cur.values()),
                len(venues),
                len(cur),
                next_bucket_start(bucket, tf) <= now,
                len(cur) < len(venues),
            ]
            rows.append(tuple(row))
        return pl.DataFrame(rows, schema=schema, orient="row")

    # ------------------------------------------------------------------ HL liquidations

    def get_hl_liquidations(
        self, asset: str, timeframe: str, start_ms: int, end_ms: int | None = None
    ) -> pl.DataFrame:
        """HL liquidations the recorder has seen, per bar opening in [start, end): ts,
        liq_long_usd, liq_short_usd, count. A PARTIAL lower bound (watched wallets and known
        liquidators only), so it is kept apart from the aggr-server liq_* fields, where HL
        is 0 (spec 10). Bars without any are omitted."""
        if timeframe not in FLOW_TIMEFRAMES:
            raise ValueError(f"timeframe {timeframe!r}: choose from {', '.join(FLOW_TIMEFRAMES)}")
        a = self.asset(asset)
        tf = TIMEFRAMES[timeframe]
        end = self._now() if end_ms is None else end_ms
        schema = {
            "ts": pl.Int64,
            "liq_long_usd": pl.Float64,
            "liq_short_usd": pl.Float64,
            "count": pl.Int64,
        }
        coin = a.oi_venues.get("hl")
        if coin is None:
            return pl.DataFrame(schema=schema)
        rows = self.conn.execute(
            "SELECT ts, side, ntl FROM liquidations WHERE coin = ? AND ts >= ? AND ts < ?",
            (coin, bucket_start(start_ms, tf, self.week_start), end),
        ).fetchall()
        df = pl.DataFrame(
            [tuple(r) for r in rows],
            schema={"ts": pl.Int64, "side": pl.String, "ntl": pl.Float64},
            orient="row",
        )
        return (
            df.with_columns(bucket_expr(tf, self.week_start).alias("bucket"))
            .group_by("bucket")
            .agg(
                pl.col("ntl").filter(pl.col("side") == "long").sum().alias("liq_long_usd"),
                pl.col("ntl").filter(pl.col("side") == "short").sum().alias("liq_short_usd"),
                pl.len().cast(pl.Int64).alias("count"),
            )
            .rename({"bucket": "ts"})
            .sort("ts")
            .cast(schema)  # type: ignore[arg-type]
        )

    # ------------------------------------------------------------------ event snapshot

    def _silent_markets(
        self, traded: dict[str, set[int]], markets: list[str], thin: set[str],
        start: int, end: int, history_from: int,
    ) -> list[str]:  # fmt: skip
        """Markets with a run of trade-less minutes longer than their silence threshold
        (spec 9: silence_min, thin_silence_min for thin markets) anywhere in [start, end).
        A run may begin before `start` (minutes from `history_from` count)."""
        out = []
        for m in markets:
            limit = self.cfg.thin_silence_min if m in thin else self.cfg.silence_min
            minutes = traded.get(m, set())
            run = 0
            for t in range(history_from, end, MINUTE_MS):
                run = 0 if t in minutes else run + 1
                if t >= start and run > limit:
                    out.append(m)
                    break
        return out

    def get_event_snapshot(self, asset: str, ts_ms: int) -> dict[str, Any]:
        """Flow, liquidations, OI and funding over the trailing 1h / 4h / 24h before
        `ts_ms`, for the level board (spec 7.2). Never uses data that wasn't known by ts_ms.

        The windows end at window_end_ms: ts_ms floored to the minute, or for a live call
        the newest minute aggr-server has settled (2 min ago), whichever is earlier, so the
        last minutes are never half-counted. Window quality: an aggr-server market is
        missing if it went silent (no trades for silence_min, thin_silence_min if thin)
        inside the window, a recorder market if its taker coverage misses any minute of it;
        an OI venue is missing if it has no ok poll at either end of the window."""
        a = self.asset(asset)
        now = self._now()
        end = floor_ms(min(ts_ms, now - SETTLE_MS), MINUTE_MS)
        groups = {
            "spot": self.basket_markets(asset, "spot_all"),
            "perp_cex": self.basket_markets(asset, "perp_cex"),
            "perp_hl": self.basket_markets(asset, "perp_hl"),
        }
        markets = [m for ms in groups.values() for m in ms]
        thin = set(a.thin_markets)
        history_from = (
            end
            - (
                max(SNAPSHOT_WINDOWS_MIN.values())
                + max(self.cfg.silence_min, self.cfg.thin_silence_min)
            )
            * MINUTE_MS
        )
        mf = self.market_flows(markets, MINUTE_MS, history_from, end)
        traded: dict[str, set[int]] = {}
        for m, t in mf.filter(pl.col("trades") > 0).select("market", "ts").iter_rows():
            traded.setdefault(m, set()).add(t)
        covered: dict[str, set[int]] = {}  # recorder markets: minutes their coverage spans
        for m, t in mf.filter(pl.col("covered")).select("market", "ts").iter_rows():
            covered.setdefault(m, set()).add(t)

        venues = self.oi_venues(asset)
        oi_from = end - (max(SNAPSHOT_WINDOWS_MIN.values()) + OI_TOLERANCE_MIN + 1) * MINUTE_MS
        oi = self.oi_rows(asset, oi_from, end).filter(pl.col("ok") == 1)

        def oi_at(point: int) -> dict[str, tuple[float, float]]:
            """venue -> (oi_usd, funding_8h): its latest ok poll for a minute that had
            ended by `point`, at most OI_TOLERANCE_MIN minutes old."""
            rows = oi.filter(
                (pl.col("ts") <= point - MINUTE_MS)
                & (pl.col("ts") >= point - (OI_TOLERANCE_MIN + 1) * MINUTE_MS)
            ).sort("ts")
            return {v: (u, f) for _, v, _, u, f, _ in rows.iter_rows()}

        hl_coin = a.oi_venues.get("hl")

        def hl_liq(start: int, side: str) -> float | None:
            if hl_coin is None:
                return None
            v = self.conn.execute(
                """SELECT COALESCE(SUM(ntl), 0) FROM liquidations
                   WHERE coin = ? AND side = ? AND ts >= ? AND ts < ?""",
                (hl_coin, side, start, end),
            ).fetchone()[0]
            return float(v)

        oi_end = oi_at(end)
        windows: dict[str, dict[str, Any]] = {}
        missing_markets: set[str] = set()
        missing_venues = {v for v in venues if v not in oi_end}
        for name, minutes in SNAPSHOT_WINDOWS_MIN.items():
            start = end - minutes * MINUTE_MS
            w = mf.filter(pl.col("ts") >= start)
            sums = {
                g: w.filter(pl.col("market").is_in(ms)).select(
                    pl.col("buy_usd").sum(), pl.col("sell_usd").sum()
                ).row(0)
                for g, ms in groups.items()
            }  # fmt: skip
            spot_buy, spot_sell = sums["spot"]
            perp_buy = sums["perp_cex"][0] + sums["perp_hl"][0]
            perp_sell = sums["perp_cex"][1] + sums["perp_hl"][1]
            oi_start = oi_at(start)
            both = [v for v in venues if v in oi_end and v in oi_start]
            missing_venues |= {v for v in venues if v not in oi_start}
            silent = self._silent_markets(traded, markets, thin, start, end, history_from)
            silent += [
                m for m in markets
                if m.startswith(HL_PREFIX) and m not in silent
                and any(t not in covered.get(m, ()) for t in range(start, end, MINUTE_MS))
            ]  # fmt: skip
            missing_markets |= set(silent)
            windows[name] = {
                "spot_delta_usd": spot_buy - spot_sell,
                "spot_delta_ratio": _ratio(spot_buy - spot_sell, spot_buy + spot_sell),
                "perp_cex_delta_usd": sums["perp_cex"][0] - sums["perp_cex"][1],
                "perp_hl_delta_usd": sums["perp_hl"][0] - sums["perp_hl"][1],
                "perp_delta_ratio": _ratio(perp_buy - perp_sell, perp_buy + perp_sell),
                "liq_long_usd": float(w["liq_long_usd"].sum()),
                "liq_short_usd": float(w["liq_short_usd"].sum()),
                # Recorder's HL liquidations: a partial lower bound, not part of liq_* above.
                "hl_liq_long_usd_partial": hl_liq(start, "long"),
                "hl_liq_short_usd_partial": hl_liq(start, "short"),
                "oi_change_pct_total": (
                    _pct(sum(oi_end[v][0] for v in both), sum(oi_start[v][0] for v in both))
                    if both
                    else None
                ),
                "oi_change_pct_by_venue": {
                    v: _pct(oi_end[v][0], oi_start[v][0]) if v in both else None for v in venues
                },
                "markets_expected": len(markets),
                "markets_reporting": len(markets) - len(silent),
                "partial": bool(silent) or len(both) < len(venues),
            }
        funding_now = _oiw(oi_end.values())
        return {
            "asset": asset,
            "ts_ms": ts_ms,
            "window_end_ms": end,
            "windows": windows,
            "funding_8h_oiw_now": funding_now,
            "funding_8h_oiw_pctile_30d": self._funding_pctile(asset, end, funding_now),
            "quality": {
                "missing_markets": sorted(missing_markets),
                "missing_oi_venues": [v for v in venues if v in missing_venues],
                "partial": bool(missing_markets or missing_venues),
            },
        }

    def _funding_pctile(self, asset: str, end: int, value: float | None) -> float | None:
        """Percentile (0-100) of `value` among the hourly OI-weighted funding of the 30
        days before `end`; None until the poller has 30 days of history."""
        if value is None:
            return None
        first = self.conn.execute(
            "SELECT MIN(ts_ms) FROM cex_oi_funding WHERE asset = ?", (asset,)
        ).fetchone()[0]
        span_start = end - PCTILE_DAYS * DAY_MS
        if first is None or first > span_start:
            return None
        hourly = self.get_oi_funding(asset, "1h", span_start, end)
        series: list[float] = (
            hourly.filter(pl.col("ts") + HOUR_MS <= end)["funding_8h_oiw"].drop_nulls().to_list()
        )
        if not series:
            return None
        return 100.0 * sum(1 for v in series if v <= value) / len(series)
