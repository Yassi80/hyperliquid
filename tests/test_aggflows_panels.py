"""Cross-exchange dashboard panels (spec 8): series from the aggflows interface."""

from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

import httpx
import pytest

from hlflows import dashboard as dash
from hlflows.aggflows import panels
from hlflows.aggflows.aggr import AggrClient
from hlflows.aggflows.interface import AggFlows
from hlflows.config import AggflowsConfig, Config, StorageConfig
from hlflows.timeutil import HOUR_MS, MINUTE_MS, TIMEFRAMES
from tests.test_aggflows_interface import (
    BTC,
    BTC_MARKETS,
    T0,
    Clock,
    FakeAggr,
    add_oi,
    fill,
    make_flows,
)

NOW = T0 + 3 * HOUR_MS + 5 * MINUTE_MS  # Friday 03:05 UTC
GAP = BTC.spot_cex[0]  # silent through 01:00-02:00


def _world(conn: sqlite3.Connection) -> AggFlows:
    fake = FakeAggr(conn)
    fill(fake, [m for m in BTC_MARKETS if m != GAP], T0, 180)
    fill(fake, [GAP], T0, 60)
    fill(fake, [GAP], T0 + 2 * HOUR_MS, 60)
    fake.add(BTC.perp_cex[0], T0 + 5 * MINUTE_MS, liq_long=500.0, liq_short=20.0)
    for i in range(3):
        add_oi(conn, "binance", "BTC", T0 + i * HOUR_MS + 10 * MINUTE_MS, 100.0 + i, mark=10.0)
    return make_flows(conn, fake, now=NOW)


def test_panel_series(conn: sqlite3.Connection) -> None:
    flows = _world(conn)
    baskets = [b for b in panels.PANEL_BASKETS if flows.basket_markets("BTC", b)]
    assert baskets == ["spot_cex", "perp_cex", "perp_hl"]  # BTC has no HL spot
    t = panels.build_timeframe(flows, "BTC", baskets, TIMEFRAMES["1h"], T0, NOW)

    assert t["ts_ms"] == [T0, T0 + HOUR_MS, T0 + 2 * HOUR_MS, T0 + 3 * HOUR_MS]
    assert t["error"] is None
    per_market = 60 * (100.0 - 60.0)
    n_spot = len(BTC.spot_cex)
    # Nothing in the current hour yet: None, never 0 or a carried value.
    assert t["delta_spot_cex"] == [n_spot * per_market, (n_spot - 1) * per_market,
                                   n_spot * per_market, None]  # fmt: skip
    assert t["partial_spot_cex"] == [False, True, False, None]
    assert t["missing_spot_cex"] == [None, [GAP], None, None]
    assert t["delta_perp_hl"] == [per_market] * 3 + [None]
    assert t["markets_expected"] == len(BTC_MARKETS)
    assert t["markets_reporting"] == [len(BTC_MARKETS), len(BTC_MARKETS) - 1,
                                      len(BTC_MARKETS), None]  # fmt: skip
    assert t["complete"] == [True, True, True, None]
    assert t["liq_long"][:2] == [500.0, 0.0] and t["liq_short"][0] == 20.0

    # CVD in coin units (every trade at 100 here) from 0 at the window's first bar (like
    # the HL panels), one line per exchange (Binance = its USDT + USDC markets); cvdp flags
    # a bar where a market of the line was silent, not every bar after it.
    coin = per_market / 100.0
    assert t["cvd_perp_v_hl"] == [coin, 2 * coin, 3 * coin, None]
    assert t["cvdp_perp_v_hl"] == [False, False, False, None]
    assert t["cvd_spot_v_coinbase"] == t["cvd_perp_v_hl"]
    assert t["cvd_spot_v_binance"][:3] == [2 * coin, 3 * coin, 5 * coin]
    assert t["cvdp_spot_v_binance"] == [False, True, False, None]
    # ... and one over all spot / all perp markets, HL included.
    for k, venues in (
        ("perp", ["binance", "bybit", "okx", "bitget", "hl"]),
        ("spot", ["binance", "bybit", "okx", "bitget", "coinbase", "kraken"]),
    ):
        for i in range(3):
            parts = sum(t[f"cvd_{k}_v_{v}"][i] for v in venues)
            assert t[f"cvd_{k}_all"][i] == pytest.approx(parts)
    assert t["cvd_spot_all"][2] == pytest.approx((3 * n_spot - 1) * coin)
    assert t["cvdp_spot_all"] == [False, True, False, None]
    assert "cvd_perp_cex" not in t and "cvd_week_perp_all" not in t  # no anchored CVD

    # OI: Binance only (the others never polled), USD = coin x mark, funding as 8h %.
    assert t["oi_base"] == [100.0, 101.0, 102.0, None]
    assert t["oi_usd"] == [1000.0, 1010.0, 1020.0, None]
    assert t["oi_usd_binance"][0] == 1000.0 and t["oi_usd_okx"] == [None] * 4
    assert t["funding"][0] == pytest.approx(0.01)
    assert t["venues_expected"] == 5 and t["venues_reporting"] == [1, 1, 1, None]


def test_cvd_starts_at_a_lines_first_bar_and_resumes_after_a_break(
    conn: sqlite3.Connection,
) -> None:
    kraken = "KRAKEN:XBT/USD"
    fake = FakeAggr(conn)
    fill(fake, [m for m in BTC_MARKETS if m != kraken], T0, 180)
    fill(fake, [kraken], T0 + HOUR_MS, 60)  # nothing before 01:00 or after 02:00
    fill(fake, [kraken], T0 + 3 * HOUR_MS, 5)
    flows = make_flows(conn, fake, now=NOW)
    t = panels.build_timeframe(flows, "BTC", [], TIMEFRAMES["1h"], T0 - HOUR_MS, NOW)
    coin = 60 * (100.0 - 60.0) / 100.0  # per market and hour, at a price of 100
    # Window opens an hour before any data: every line starts at its own first bar.
    assert t["cvd_spot_v_kraken"] == [None, None, coin, None, coin + 5 * 0.4]
    assert t["cvd_perp_v_hl"][:4] == [None, coin, 2 * coin, 3 * coin]
    assert t["cvdp_spot_v_kraken"] == [None, None, False, None, False]


def test_cvd_lines_per_exchange(conn: sqlite3.Connection) -> None:
    lines = panels.cvd_lines(_world(conn), "BTC")
    assert {k: list(v) for k, v in lines.items()} == {
        "spot": ["all", "binance", "bybit", "okx", "bitget", "coinbase", "kraken"],
        "perp": ["all", "binance", "bybit", "okx", "bitget", "hl"],
    }
    assert lines["spot"]["binance"] == ["BINANCE:btcusdt", "BINANCE:btcusdc"]
    assert lines["perp"]["binance"] == ["BINANCE_FUTURES:btcusdt", "BINANCE_FUTURES:btcusdc"]
    assert lines["perp"]["hl"] == ["HL:BTC"]
    assert sorted(lines["spot"]["all"]) == sorted(BTC.spot_cex)  # BTC has no HL spot


def test_aggr_server_down_keeps_oi(conn: sqlite3.Connection) -> None:
    _world(conn)
    down = AggrClient(
        "http://aggr",
        http=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(502))),
    )
    flows = AggFlows(AggflowsConfig(), conn, aggr=down, now=Clock(NOW))
    t = panels.build_timeframe(flows, "BTC", ["perp_cex"], TIMEFRAMES["1h"], T0, NOW)
    assert "502" in t["error"]
    assert t["delta_perp_cex"] == [None] * 4 and t["cvd_perp_all"] == [None] * 4
    assert t["oi_usd"][:3] == [1000.0, 1010.0, 1020.0]


def test_dashboard_page_has_agg_panels_for_dashboard_assets(
    conn: sqlite3.Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    flows = _world(conn)
    monkeypatch.setattr(AggFlows, "from_config", classmethod(lambda cls, cfg, conn: flows))
    assert Config().aggflows.dashboard_assets == ["BTC", "ETH", "SOL", "HYPE", "ZEC"]
    cfg = Config(
        storage=StorageConfig(db_path=":memory:", data_dir=str(tmp_path)),
        aggflows=AggflowsConfig(dashboard_assets=["BTC"], coin_volume_since="2026-12-10T09:00"),
    )
    payload = dash.build(cfg, conn, ["BTC", "ETH"], [TIMEFRAMES["15m"], TIMEFRAMES["1h"]], 8)
    assert payload["agg_coin_volume_since"] == "2026-12-10 09:00"
    btc = payload["coins"]["BTC"]["agg"]
    assert payload["coins"]["ETH"]["agg"] is None  # not a dashboard asset
    assert btc["venues"] == ["binance", "bybit", "okx", "bitget", "hl"]
    assert [len(btc["tfs"][tf]["ts_ms"]) for tf in ("15m", "1h")] == [8, 8]
    assert payload["agg_limitations"]
    html = dash.render_html(payload)
    assert 'id="aggcard"' in html
    blob = re.search(r"const DATA = (.*?);\n", html, re.S)
    assert blob is not None and json.loads(blob.group(1))["coins"]["BTC"]["agg"]["baskets"]
    assert json.loads(dash.render_json(payload))["coins"]["BTC"]["agg"]


def test_dashboard_assets_must_be_configured() -> None:
    with pytest.raises(ValueError, match="dashboard_assets"):
        Config(aggflows=AggflowsConfig(dashboard_assets=["DOGE"])).validate()
