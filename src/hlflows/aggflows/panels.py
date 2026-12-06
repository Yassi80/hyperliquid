"""Cross-exchange panels for the dashboard (spec 8), built from the aggflows interface.

Per asset and dashboard timeframe, one series per bar of the window (the same bar opens as
`dashboard._window_start`), with None where there is no data (nothing filled in):

- price: the reference market's last trade in the bar
- delta_<basket>, partial_<basket>, missing_<basket>: per-bar flow of each basket
- cvd_<anchor>_<line>, cvdp_<anchor>_<line>: CVD from the weekly / monthly open, and
  whether it is missing flow from some bar since the anchor (partial_since_anchor), for
  the lines spot_all / perp_all (every spot / perp market, HL included) and
  spot_v_<venue> / perp_v_<venue> (one venue's markets, e.g. Binance USDT + USDC)
- liq_long, liq_short: liquidations over the perp baskets (aggr-server; HL is absent)
- oi_usd, oi_base, funding (OI-weighted, 8h %), and the same per venue
- markets_reporting / markets_expected, venues_reporting / venues_expected, complete

aggr-server being down leaves the flow series empty and sets `error`; OI and funding come
from the database and are still drawn.
"""

from __future__ import annotations

from typing import Any

from hlflows.aggflows.aggr import AggrError
from hlflows.aggflows.interface import AggFlows
from hlflows.data import bucket_starts
from hlflows.timeutil import TIMEFRAMES, Timeframe, bucket_start, fmt_ms

# Baskets drawn, in legend order (spot_hl only where the asset has one: HYPE).
PANEL_BASKETS = ("spot_cex", "spot_hl", "perp_cex", "perp_hl")
PERP_BASKETS = ("perp_cex", "perp_hl")
ANCHORS = ("week", "month")
# Venue of a market, by its prefix ("HL:" = the recorder). Order = legend and colour order.
VENUE_OF_PREFIX = {
    "BINANCE": "binance", "BINANCE_FUTURES": "binance", "BYBIT": "bybit", "OKEX": "okx",
    "BITGET": "bitget", "COINBASE": "coinbase", "KRAKEN": "kraken", "HL": "hl",
}  # fmt: skip
VENUE_ORDER = ("binance", "bybit", "okx", "bitget", "coinbase", "kraken", "hl")
KINDS = {"spot": ("spot_cex", "spot_hl"), "perp": PERP_BASKETS}


def venue_of(market: str) -> str:
    prefix = market.split(":", 1)[0]
    return VENUE_OF_PREFIX.get(prefix, prefix.lower())


def cvd_lines(flows: AggFlows, asset: str) -> dict[str, dict[str, list[str]]]:
    """Per kind (spot, perp): {"all": every market, venue: that venue's markets}."""
    out: dict[str, dict[str, list[str]]] = {}
    for kind, baskets in KINDS.items():
        markets = [m for b in baskets for m in flows.basket_markets(asset, b)]
        if not markets:
            continue
        by_venue: dict[str, list[str]] = {}
        for m in markets:
            by_venue.setdefault(venue_of(m), []).append(m)
        order = [v for v in VENUE_ORDER if v in by_venue] + sorted(set(by_venue) - set(VENUE_ORDER))
        out[kind] = {"all": markets, **{v: by_venue[v] for v in order}}
    return out


# Spec 10, for the quality badge's tooltip (docs/aggflows/README.md has the long form).
LIMITATIONS = [
    "Liquidations are a lower bound: Binance pushes at most one liquidation per symbol per "
    "second, HL liquidations are absent (no exchange-wide feed), spot has none. Use them for "
    "direction and relative size, not absolute totals.",
    "History starts at go-live (trade bars 2026-12-04 16:32 UTC, OI/funding 17:23 UTC); "
    "nothing before that can be recovered. Binance USDC, Bitget and Kraken markets and "
    "Bitget OI/funding were added later (docs/aggflows/markets.md): bars before that show "
    "them as missing.",
    "USDT, USD and USDC quotes are all treated as $1.",
    "Seven venues (Binance, Bybit, OKX, Coinbase, Bitget, Kraken, HL) cover less than "
    "Coinglass: read the shape (spot vs perp, direction, divergence), not absolute totals.",
    "After a reconnect, CEX trades are refilled from each venue's history (Bybit only its "
    "last 1000): a Bybit bar can then be short without being flagged partial. HL has no "
    "trade history: HL bars come from the recorder, which flags every minute it missed.",
]


def _utc(ms: int) -> str:
    return fmt_ms(ms) + ":00"


def _pct(v: float | None) -> float | None:
    return None if v is None else v * 100


def _line_key(kind: str, line: str) -> str:
    return f"{kind}_all" if line == "all" else f"{kind}_v_{line}"


def build_timeframe(
    flows: AggFlows,
    asset: str,
    baskets: list[str],
    tf: Timeframe,
    start: int,
    now: int,
    lines: dict[str, dict[str, list[str]]] | None = None,
) -> dict[str, Any]:
    ws = flows.week_start
    grid = bucket_starts(tf, start, now, ws)
    anchors = {
        "week": bucket_start(now, TIMEFRAMES["1w"], ws),
        "month": bucket_start(now, TIMEFRAMES["1M"], ws),
    }
    out: dict[str, Any] = {"ts": [_utc(t) for t in grid], "ts_ms": grid, "error": None}
    n = len(grid)

    lines = cvd_lines(flows, asset) if lines is None else lines
    line_keys = [_line_key(k, v) for k, vs in lines.items() for v in vs]
    groups = {b: flows.basket_markets(asset, b) for b in baskets}
    groups |= {_line_key(k, v): ms for k, vs in lines.items() for v, ms in vs.items()}
    rows: dict[str, dict[int, dict[str, Any]]] = {b: {} for b in baskets}
    cvds: dict[tuple[str, str], dict[int, dict[str, Any]]] = {}
    try:
        bars = flows.get_groups_flow_bars(
            asset, groups, tf.name, min(start, *anchors.values()), now
        )
    except AggrError as exc:
        out["error"] = str(exc)
    else:
        for b in baskets:
            rows[b] = {r["ts"]: r for r in bars[b].iter_rows(named=True)}
        for key in line_keys:
            for name, anchor in anchors.items():
                cvd = flows.cvd_from_bars(bars[key], tf.name, anchor, now)
                cvds[(name, key)] = {r["ts"]: r for r in cvd.iter_rows(named=True)}

    def col(b: str, field: str) -> list[Any]:
        return [rows[b][t][field] if t in rows[b] else None for t in grid]

    for b in baskets:
        out[f"delta_{b}"] = col(b, "delta_usd")
        out[f"partial_{b}"] = col(b, "partial")
        out[f"missing_{b}"] = [rows[b][t]["missing_markets"] or None if t in rows[b] else None
                               for t in grid]  # fmt: skip
    for key in line_keys:
        for name in ANCHORS:
            c = cvds.get((name, key), {})
            out[f"cvd_{name}_{key}"] = [c[t]["cvd_usd"] if t in c else None for t in grid]
            out[f"cvdp_{name}_{key}"] = [c[t]["partial_since_anchor"] if t in c else None
                                         for t in grid]  # fmt: skip

    def first(t: int, field: str) -> Any:
        return next((rows[b][t][field] for b in baskets if t in rows[b]), None)

    out["price"] = [first(t, "close_ref") for t in grid]
    out["complete"] = [first(t, "complete") for t in grid]
    perps = [b for b in PERP_BASKETS if b in baskets]
    for side in ("long", "short"):
        out[f"liq_{side}"] = [
            sum(rows[b][t][f"liq_{side}_usd"] for b in perps if t in rows[b])
            if any(t in rows[b] for b in perps)
            else None
            for t in grid
        ]
    expected = sum(len(flows.basket_markets(asset, b)) for b in baskets)
    out["markets_expected"] = expected
    out["markets_reporting"] = [
        sum(rows[b][t]["markets_reporting"] for b in baskets if t in rows[b])
        if any(t in rows[b] for b in baskets)
        else None
        for t in grid
    ]

    venues = flows.oi_venues(asset)
    oi_df = flows.get_oi_funding(asset, tf.name, start, now)
    oi = {r["ts"]: r for r in oi_df.iter_rows(named=True)}

    def oi_col(field: str, scale: float = 1.0) -> list[float | None]:
        return [None if t not in oi or oi[t][field] is None else oi[t][field] * scale for t in grid]

    out["oi_usd"] = oi_col("oi_usd_total")
    out["oi_base"] = oi_col("oi_base_total")
    out["oi_change_pct"] = oi_col("oi_change_pct")
    out["funding"] = oi_col("funding_8h_oiw", 100)
    for v in venues:
        out[f"oi_usd_{v}"] = oi_col(f"oi_usd_{v}")
        out[f"oi_base_{v}"] = oi_col(f"oi_base_{v}")
        out[f"funding_{v}"] = oi_col(f"funding_8h_{v}", 100)
    out["venues_expected"] = len(venues)
    out["venues_reporting"] = [oi[t]["venues_reporting"] if t in oi else None for t in grid]
    assert all(len(v) == n for v in out.values() if isinstance(v, list))
    return out


def build_asset(
    flows: AggFlows, asset: str, tfs: list[Timeframe], starts: dict[str, int], now: int
) -> dict[str, Any]:
    """Panels for one asset; starts[tf name] is the window's first bar open."""
    baskets = [b for b in PANEL_BASKETS if flows.basket_markets(asset, b)]
    lines = cvd_lines(flows, asset)
    return {
        "baskets": baskets,
        "markets": {b: flows.basket_markets(asset, b) for b in baskets},
        # CVD panels: one total line per kind, then one line per venue (in VENUE_ORDER)
        "cvd_venues": {k: [v for v in vs if v != "all"] for k, vs in lines.items()},
        "venues": flows.oi_venues(asset),
        "anchors": list(ANCHORS),
        "tfs": {
            tf.name: build_timeframe(flows, asset, baskets, tf, starts[tf.name], now, lines)
            for tf in tfs
        },
    }
