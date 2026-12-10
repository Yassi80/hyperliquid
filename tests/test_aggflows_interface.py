"""aggflows interface (spec 7): /historical parsing and caching, flow bars, CVD, OI/funding,
event snapshots. V4 (liquidation side, interface half) and V8 (no look-ahead) live here."""

from __future__ import annotations

import json
import sqlite3
import urllib.parse
from collections.abc import Iterator
from typing import Any

import httpx
import polars as pl
import pytest

from hlflows import coverage as cov
from hlflows.aggflows.aggr import MAX_FETCH_LENGTH, AggrClient, AggrError, parse_historical
from hlflows.aggflows.interface import SNAPSHOT_WINDOWS_MIN, AggFlows, to_market_flows
from hlflows.config import AGG_POLL_VENUES, AggflowsConfig, Config
from hlflows.data import TAKER_STREAM, bars_stream
from hlflows.timeutil import DAY_MS, HOUR_MS, MINUTE_MS
from tests.conftest import fixture_json

T0 = 1_796_342_400_000  # 2026-12-04 00:00 UTC (a Friday)
COLUMNS = ["time", "market", "close", "vbuy", "vsell", "cbuy", "csell", "lbuy", "lsell"]
SIZES = ["sbuy", "ssell"]  # patch 0007: served only by FakeAggr(sizes=True)


# ------------------------------------------------------------------ a fake aggr-server


class FakeAggr:
    """Serves /historical from 1m bars like aggr-server: stored rows resampled to the
    requested timeframe as arrays (time in s), plus `pending` 10 s objects (time in ms).

    Recorder markets ("HL:BTC") given to add() go to the recorder's tables instead (needs
    `conn`): a 1m bar with its taker split, and coverage over `covered_ms` from its open."""

    def __init__(self, conn: sqlite3.Connection | None = None, sizes: bool = False) -> None:
        self.conn = conn
        self.sizes = sizes  # serve sbuy/ssell columns (null for bars added without them)
        self.bars: dict[tuple[str, int], dict[str, Any]] = {}
        self.pending: list[dict[str, Any]] = []
        self.requests: list[tuple[int, int, int, list[str]]] = []

    def add(
        self,
        market: str,
        ts: int,
        buy: float = 0.0,
        sell: float = 0.0,
        trades: int = 0,
        liq_long: float = 0.0,
        liq_short: float = 0.0,
        close: float | None = None,
        covered_ms: int = MINUTE_MS,
        sbuy: float | None = None,
        ssell: float | None = None,
    ) -> None:
        if market.startswith("HL:"):
            assert self.conn is not None, "FakeAggr(conn) for recorder markets"
            add_recorder_bar(self.conn, market[3:], ts, buy, sell, trades, close, covered_ms)
            return
        self.bars[(market, ts)] = {
            "close": close if close is not None else (100.0 if trades else None),
            "vbuy": buy,
            "vsell": sell,
            "cbuy": trades // 2,
            "csell": trades - trades // 2,
            "lbuy": liq_short,
            "lsell": liq_long,
            "sbuy": sbuy,
            "ssell": ssell,
        }

    def __call__(self, request: httpx.Request) -> httpx.Response:
        # Like aggr-server's route (/historical/:from/:to/:timeframe/:markets([^/]*)): match
        # the raw path, so a "/" inside a market id must arrive encoded.
        _, _, frm, to, tf, markets = request.url.raw_path.decode().split("/")
        frm_i, to_i, tf_i = int(frm), int(to), int(tf)
        names = [urllib.parse.unquote(n) for n in markets.split("+")]
        self.requests.append((frm_i, to_i, tf_i, names))
        out: dict[tuple[str, int], dict[str, Any]] = {}
        for (m, ts), b in sorted(self.bars.items()):
            if m not in names or not frm_i <= ts < to_i:
                continue
            o = out.setdefault((m, ts - ts % tf_i), {k: 0.0 for k in COLUMNS[3:]} | {"close": None})
            for k in COLUMNS[3:]:
                o[k] += b[k]
            for k in SIZES:  # Influx sum(): null only if no point has the field
                if b[k] is not None:
                    o[k] = (o.get(k) or 0.0) + b[k]
            if b["close"] is not None:
                o["close"] = b["close"]
        cols = COLUMNS + SIZES if self.sizes else COLUMNS
        results: list[Any] = [
            [ts // 1000, m, o["close"], *(o.get(k) for k in cols[3:])] for (m, ts), o in out.items()
        ]
        results += [p for p in self.pending if p["market"] in names and frm_i <= p["time"] < to_i]
        columns = {c: i for i, c in enumerate(cols)} if out else {}
        return httpx.Response(200, json={"format": "point", "columns": columns, "results": results})


def add_recorder_bar(
    conn: sqlite3.Connection, market: str, ts: int, buy: float, sell: float, trades: int,
    close: float | None = None, covered_ms: int = MINUTE_MS,
) -> None:  # fmt: skip
    """One recorded 1m bar with a taker split (notional buy/sell), as the recorder writes
    it, and taker/bar coverage over [ts, ts + covered_ms)."""
    c = close if close is not None else 100.0
    px = c or 1.0  # sizes only
    conn.execute(
        """INSERT OR REPLACE INTO bars (market, res, ts, o, h, l, c, volume, n, buy_sz,
             sell_sz, buy_ntl, sell_ntl, source) VALUES (?, '1m', ?, ?, ?, ?, ?, ?, ?, ?, ?,
             ?, ?, 'ws')""",
        (market, ts, c, c, c, c, (buy + sell) / px, trades, buy / px, sell / px, buy, sell),
    )
    for stream in (TAKER_STREAM, bars_stream("1m")):
        cov.add_coverage(conn, stream, market, ts, ts + covered_ms)


class Clock:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


def make_flows(conn: sqlite3.Connection, fake: FakeAggr, now: int, **cfg: Any) -> AggFlows:
    agg = AggflowsConfig(**cfg)
    client = AggrClient("http://aggr", http=httpx.Client(transport=httpx.MockTransport(fake)))
    return AggFlows(agg, conn, aggr=client, now=Clock(now))


BTC = AggflowsConfig().assets["BTC"]
BTC_MARKETS = [*BTC.spot_cex, *BTC.perp_cex, *BTC.perp_hl]


def fill(fake: FakeAggr, markets: list[str], start: int, minutes: int, **kw: Any) -> None:
    for m in markets:
        for i in range(minutes):
            fake.add(m, start + i * MINUTE_MS, **({"buy": 100.0, "sell": 60.0, "trades": 4} | kw))


# ------------------------------------------------------------------ /historical parsing


def test_parse_recorded_response_with_both_row_shapes() -> None:
    raw = fixture_json("aggr/historical_1m_btc.json")
    arrays = [r for r in raw["results"] if isinstance(r, list)]
    objects = [r for r in raw["results"] if isinstance(r, dict)]
    assert arrays and objects  # stored rows and pending 10 s bars
    df = parse_historical(raw, MINUTE_MS)
    cols = raw["columns"]
    for market in {r[cols["market"]] for r in arrays}:
        got = df.filter(pl.col("market") == market)
        want = sum(r[cols["vbuy"]] for r in arrays if r[cols["market"]] == market) + sum(
            o["vbuy"] for o in objects if o["market"] == market
        )
        assert got["vbuy"].sum() == pytest.approx(want)
        assert (got["ts"] % MINUTE_MS == 0).all()
    # Pending 10 s bars land in their minute; the close is the latest one's.
    last = max(objects, key=lambda o: o["time"])
    row = df.filter(
        (pl.col("market") == last["market"])
        & (pl.col("ts") == last["time"] // MINUTE_MS * MINUTE_MS)
    )
    assert row["close"][0] == last["close"]


def test_parse_pending_rebucketed_and_summed_with_stored() -> None:
    cols = {c: i for i, c in enumerate(COLUMNS)}
    data = {
        "columns": cols,
        "results": [
            [T0 // 1000, "X", 10.0, 5.0, 1.0, 2, 1, 0, 0],
            # liquidation-only stored bar: null volumes and close
            [T0 // 1000 + 60, "X", None, None, None, None, None, 7.0, 3.0],
            {
                "time": T0 + 30_000,
                "market": "X",
                "close": 11.0,
                "vbuy": 2.0,
                "vsell": 0.5,
                "cbuy": 1,
                "csell": 1,
                "lbuy": 0,
                "lsell": 0,
            },
            {
                "time": T0 + 10_000,
                "market": "X",
                "close": 9.0,
                "vbuy": 1.0,
                "vsell": 0.0,
                "cbuy": 1,
                "csell": 0,
                "lbuy": 0,
                "lsell": 0,
            },
        ],
    }
    df = parse_historical(data, MINUTE_MS).sort("ts")
    first, second = df.row(0, named=True), df.row(1, named=True)
    assert first["vbuy"] == 8.0 and first["cbuy"] == 4 and first["close"] == 11.0
    assert second["close"] is None and second["vbuy"] == 0 and second["lsell"] == 3.0


def test_parse_only_pending_rows_and_bad_payload() -> None:
    data = {
        "columns": {},
        "results": [
            {
                "time": T0 + 5 * MINUTE_MS + 20_000,
                "market": "X",
                "close": 1.0,
                "vbuy": 1.0,
                "vsell": 2.0,
                "cbuy": 1,
                "csell": 1,
                "lbuy": 0,
                "lsell": 0,
            }
        ],
    }
    df = parse_historical(data, 5 * MINUTE_MS)
    assert df["ts"].to_list() == [T0 + 5 * MINUTE_MS]
    with pytest.raises(AggrError):
        parse_historical({"error": "no compatible storage"}, MINUTE_MS)


def test_v4_liquidation_side_mapping() -> None:
    """aggr: a forced SELL (a long liquidated) is lsell; the interface calls it liq_long."""
    bars = parse_historical(
        {
            "columns": {c: i for i, c in enumerate(COLUMNS)},
            "results": [[T0 // 1000, "BINANCE_FUTURES:btcusdt", 1.0, 0, 0, 0, 0, 25.0, 1000.0]],
        },
        MINUTE_MS,
    )
    row = to_market_flows(bars).row(0, named=True)
    assert row["liq_long_usd"] == 1000.0 and row["liq_short_usd"] == 25.0


# ------------------------------------------------------------------ client: URL, cache, chunks


def test_client_rounds_caches_and_chunks() -> None:
    fake = FakeAggr()
    fill(fake, ["A:x"], T0, 3)
    clock = [0.0]
    client = AggrClient(
        "http://aggr/",
        cache_ttl_s=30,
        http=httpx.Client(transport=httpx.MockTransport(fake)),
        clock=lambda: clock[0],
    )
    df = client.bars(["A:x"], MINUTE_MS, T0 + 10_000, T0 + 2 * MINUTE_MS + 1)
    assert fake.requests[-1][:3] == (T0, T0 + 3 * MINUTE_MS, MINUTE_MS)  # rounded out
    assert df.height == 3
    client.bars(["A:x"], MINUTE_MS, T0 + 20_000, T0 + 2 * MINUTE_MS + 5)  # same rounded key
    assert client.requests == 1
    clock[0] = 31.0
    client.bars(["A:x"], MINUTE_MS, T0, T0 + 3 * MINUTE_MS)
    assert client.requests == 2
    # More than maxFetchLength bars per request -> split by time.
    client.bars(["A:x"], MINUTE_MS, T0, T0 + (MAX_FETCH_LENGTH + 10) * MINUTE_MS)
    assert client.requests == 4
    with pytest.raises(ValueError):
        client.bars(["A:x"], 2 * MINUTE_MS, T0, T0 + HOUR_MS)


def test_client_error_status() -> None:
    client = AggrClient(
        "http://aggr",
        http=httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(400, json={"error": "too many bars"})
            )
        ),
    )
    with pytest.raises(AggrError, match="400"):
        client.bars(["A:x"], MINUTE_MS, T0, T0 + MINUTE_MS)


# ------------------------------------------------------------------ flow bars


def test_flow_bars_sum_basket_and_flag_missing(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    perp = BTC.perp_cex
    silent = "OKEX:BTC-USDT-SWAP"
    fill(fake, [m for m in perp if m != silent], T0, 10)
    fill(fake, ["BINANCE_FUTURES:btcusdt"], T0, 10, close=50_000.0)
    fake.add(perp[0], T0, buy=100.0, sell=60.0, trades=4, liq_long=500.0, liq_short=7.0, close=1.0)
    f = make_flows(conn, fake, now=T0 + HOUR_MS)
    df = f.get_flow_bars("BTC", "perp_cex", "5m", T0, T0 + 10 * MINUTE_MS)
    assert df["ts"].to_list() == [T0, T0 + 5 * MINUTE_MS]
    r = df.row(0, named=True)
    n = len(perp) - 1  # markets reporting
    assert r["buy_usd"] == n * 5 * 100.0 and r["sell_usd"] == n * 5 * 60.0
    assert r["delta_usd"] == n * 200.0 and r["delta_ratio"] == pytest.approx(0.25)
    assert r["liq_long_usd"] == 500.0 and r["liq_short_usd"] == 7.0
    assert r["trades"] == n * 5 * 4
    assert r["markets_expected"] == len(perp) and r["markets_reporting"] == n and r["partial"]
    assert r["missing_markets"] == [silent] and r["complete"]
    assert r["close_ref"] == 50_000.0  # reference market: Binance futures, last minute


def test_reference_market_outside_basket_and_no_forward_fill(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    fill(fake, BTC.spot_cex, T0, 3)
    fake.add("BINANCE_FUTURES:btcusdt", T0, trades=2, close=1.0)  # minute 2,3: no ref trade
    df = make_flows(conn, fake, now=T0 + HOUR_MS).get_flow_bars(
        "BTC", "spot_cex", "1m", T0, T0 + 3 * MINUTE_MS
    )
    assert df["close_ref"].to_list() == [1.0, None, None]
    assert not df["partial"].any()


def test_bars_without_any_data_are_omitted(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    fill(fake, BTC.perp_hl, T0, 1)
    fill(fake, BTC.perp_hl, T0 + 3 * MINUTE_MS, 1)
    df = make_flows(conn, fake, now=T0 + HOUR_MS).get_flow_bars(
        "BTC", "perp_hl", "1m", T0, T0 + 5 * MINUTE_MS
    )
    assert df["ts"].to_list() == [T0, T0 + 3 * MINUTE_MS]


def test_complete_waits_for_aggr_to_settle(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    fill(fake, BTC.perp_hl, T0, 3)
    f = make_flows(conn, fake, now=T0 + 3 * MINUTE_MS + 30_000)
    df = f.get_flow_bars("BTC", "perp_hl", "1m", T0)
    # bar 0 closed 2.5 min ago (settled), bar 1 1.5 min ago, bar 2 just now
    assert df["complete"].to_list() == [True, False, False]


def test_thin_market_reports_within_its_silence(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    thin = "COINBASE:BTC-USD"
    others = [m for m in BTC.spot_cex if m != thin]
    fill(fake, others, T0, 90)
    fake.add(thin, T0, buy=1.0, trades=1)  # one trade at 00:00, then silence
    btc = AggflowsConfig().assets["BTC"]
    btc.thin_markets = [thin]
    f = make_flows(conn, fake, now=T0 + 3 * HOUR_MS, assets={"BTC": btc})
    df = f.get_flow_bars("BTC", "spot_cex", "1m", T0 + 30 * MINUTE_MS, T0 + 90 * MINUTE_MS)
    reporting = dict(zip(df["ts"].to_list(), df["partial"].to_list(), strict=True))
    # Last trade's bar closed at 00:01; thin silence 60 min -> reports up to the bar closing
    # at 01:01 (opens 01:00); the next bar is partial.
    assert reporting[T0 + 60 * MINUTE_MS] is False
    assert reporting[T0 + 61 * MINUTE_MS] is True
    # A non-thin market needs a trade in the bar itself.
    f2 = make_flows(conn, fake, now=T0 + 3 * HOUR_MS)
    df2 = f2.get_flow_bars("BTC", "spot_cex", "1m", T0 + 30 * MINUTE_MS, T0 + 31 * MINUTE_MS)
    assert df2["missing_markets"].to_list() == [[thin]]


def test_delta_in_coin_units_converted_per_hour(conn: sqlite3.Connection) -> None:
    """aggr-server stores only USD volume: each hour is converted at its own last price,
    so a 4h bar isn't converted at one price. Recorder markets have exact sizes."""
    fake = FakeAggr(conn)
    m = "BINANCE_FUTURES:btcusdt"
    fake.add(m, T0, buy=1000.0, trades=1, close=100.0)  # +10 coin
    fake.add(m, T0 + HOUR_MS, sell=1000.0, trades=1, close=50.0)  # -20 coin
    fake.add("HL:BTC", T0, buy=900.0, sell=0.0, trades=1, close=90.0)  # +10 coin, exact
    f = make_flows(conn, fake, now=T0 + 5 * HOUR_MS)
    groups = {"cex": [m], "hl": ["HL:BTC"]}
    for tf in ("1h", "4h"):
        bars = f.get_groups_flow_bars("BTC", groups, tf, T0, T0 + 4 * HOUR_MS)
        assert bars["cex"]["delta_base"].sum() == pytest.approx(-10.0)  # not 0 at close 50
        assert bars["cex"]["delta_usd"].sum() == 0.0
        assert bars["hl"]["delta_base"].to_list() == [pytest.approx(10.0)]
    assert f.get_flow_bars("BTC", "perp_cex", "1w", T0)["delta_base"][0] == pytest.approx(-10.0)


def test_parse_coin_volume_null_where_not_recorded() -> None:
    cols = {c: i for i, c in enumerate(COLUMNS + SIZES)}
    t = T0 // 1000
    bars = parse_historical(
        {
            "columns": cols,
            "results": [
                [t, "BYBIT:BTCUSDT", 100.0, 200.0, 0, 1, 0, 0, 0, None, None],  # before 0007
                [t, "OKEX:BTC-USDT-SWAP", 100.0, 200.0, 50.0, 1, 1, 0, 0, 2.0, 0.5],
                {"time": T0 + 10_000, "market": "OKEX:BTC-USDT-SWAP", "close": 101.0,
                 "vbuy": 101.0, "vsell": 0, "sbuy": 1.0, "ssell": 0},  # pending 10 s bar
            ],
        },
        MINUTE_MS,
    )  # fmt: skip
    by_market = {r["market"]: r for r in bars.iter_rows(named=True)}
    assert by_market["BYBIT:BTCUSDT"]["sbuy"] is None
    assert by_market["OKEX:BTC-USDT-SWAP"]["sbuy"] == 3.0
    assert by_market["OKEX:BTC-USDT-SWAP"]["ssell"] == 0.5


def test_coin_volume_recorded_from_the_cutover_hour(conn: sqlite3.Connection) -> None:
    """From coin_volume_since, bars use aggr-server's recorded sbuy/ssell (patch 0007);
    before it (and in a bar that lacks them) the per-hour estimate stays."""
    fake = FakeAggr(conn, sizes=True)
    m = "BINANCE_FUTURES:btcusdt"
    since = T0 + 2 * HOUR_MS
    fake.add(m, T0, buy=1000.0, trades=1, close=100.0, sbuy=99.0)  # before: estimate, 10
    fake.add(m, T0 + HOUR_MS, buy=1000.0, trades=1, close=100.0)  # before: estimate, 10
    fake.add(m, since, buy=1000.0, trades=2, close=50.0, sbuy=8.0)  # recorded, not 20
    fake.add(m, since + HOUR_MS, sell=600.0, trades=1, close=60.0)  # no sizes: estimate, -10
    f = make_flows(conn, fake, now=T0 + 5 * HOUR_MS, coin_volume_since="2026-12-04 02:00")
    assert f.coin_volume_since == since
    bars = f.get_groups_flow_bars("BTC", {"m": [m]}, "1h", T0, T0 + 4 * HOUR_MS)["m"]
    assert bars["delta_base"].to_list() == [10.0, 10.0, 8.0, -10.0]
    four = f.get_groups_flow_bars("BTC", {"m": [m]}, "4h", T0, T0 + 4 * HOUR_MS)["m"]
    assert four["delta_base"].to_list() == [pytest.approx(18.0)]
    unset = make_flows(conn, fake, now=T0 + 5 * HOUR_MS)  # no cutover: estimate everywhere
    one = unset.get_groups_flow_bars("BTC", {"m": [m]}, "1h", since, since + HOUR_MS)["m"]
    assert one["delta_base"].to_list() == [20.0]


def test_derived_baskets_and_hl_spot_from_recorder(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    hype = AggflowsConfig().assets["HYPE"]
    fill(fake, hype.spot_cex + hype.perp_cex + hype.perp_hl, T0, 2)
    for i in range(2):  # recorder's HYPE/spot 1m bars with taker split
        conn.execute(
            """INSERT INTO bars (market, res, ts, o, h, l, c, volume, n, buy_sz, sell_sz,
                 buy_ntl, sell_ntl, source) VALUES ('HYPE/spot', '1m', ?, 1, 1, 1, 30.0, 2, 3,
                 1, 1, 1000.0, 250.0, 'ws')""",
            (T0 + i * MINUTE_MS,),
        )
    f = make_flows(conn, fake, now=T0 + HOUR_MS)
    assert f.basket_markets("HYPE", "spot_hl") == ["HL:HYPE/spot"]
    assert f.basket_markets("BTC", "spot_hl") == []
    spot_hl = f.get_flow_bars("HYPE", "spot_hl", "1m", T0, T0 + 2 * MINUTE_MS)
    assert spot_hl["buy_usd"].to_list() == [1000.0, 1000.0] and spot_hl["trades"][0] == 3
    spot_all = f.get_flow_bars("HYPE", "spot_all", "1m", T0, T0 + 2 * MINUTE_MS)
    spot_cex = f.get_flow_bars("HYPE", "spot_cex", "1m", T0, T0 + 2 * MINUTE_MS)
    assert spot_all["buy_usd"][0] == spot_cex["buy_usd"][0] + 1000.0
    assert spot_all["markets_expected"][0] == len(hype.spot_cex) + 1
    perp_all = f.get_flow_bars("HYPE", "perp_all", "1m", T0, T0 + 2 * MINUTE_MS)
    assert perp_all["markets_expected"][0] == len(hype.perp_cex) + 1
    assert f.get_flow_bars("BTC", "spot_hl", "1m", T0, T0 + MINUTE_MS).is_empty()
    with pytest.raises(ValueError):
        f.get_flow_bars("BTC", "nope", "1m", T0)
    with pytest.raises(ValueError):
        f.get_flow_bars("DOGE", "perp_cex", "1m", T0)


def test_hl_perp_from_recorder_partial_where_its_coverage_has_a_gap(
    conn: sqlite3.Connection,
) -> None:
    # perp_hl comes from the recorder's 1m bars, not aggr-server's HYPERLIQUID:BTC.
    fake = FakeAggr(conn)
    assert BTC.perp_hl == ["HL:BTC"]
    for i in range(10):
        fake.add("HYPERLIQUID:BTC", T0 + i * MINUTE_MS, buy=1e9, sell=0.0, trades=1)  # unused
        if i != 7:  # the recorder missed minute 7 entirely
            fake.add("HL:BTC", T0 + i * MINUTE_MS, buy=100.0, sell=60.0, trades=4)
    # Minute 3 has a bar but the recorder was only connected for its first 30 s.
    conn.execute("DELETE FROM coverage WHERE market = 'BTC'")
    for a, b in ((T0, T0 + 3 * MINUTE_MS + 30_000), (T0 + 4 * MINUTE_MS, T0 + 7 * MINUTE_MS),
                 (T0 + 8 * MINUTE_MS, T0 + 10 * MINUTE_MS)):  # fmt: skip
        cov.add_coverage(conn, TAKER_STREAM, "BTC", a, b)
    f = make_flows(conn, fake, now=T0 + HOUR_MS)
    m1 = f.get_flow_bars("BTC", "perp_hl", "1m", T0, T0 + 10 * MINUTE_MS)
    assert m1["buy_usd"].to_list() == [100.0] * 9  # minute 7 absent, nothing filled in
    assert m1.filter(pl.col("partial"))["ts"].to_list() == [T0 + 3 * MINUTE_MS]
    m5 = f.get_flow_bars("BTC", "perp_hl", "5m", T0, T0 + 10 * MINUTE_MS)
    assert m5["partial"].to_list() == [True, True]  # 3 is short, 7 is missing
    assert m5["buy_usd"].to_list() == [500.0, 400.0]
    assert m5["missing_markets"].to_list() == [["HL:BTC"], ["HL:BTC"]]


def test_snapshot_flags_a_short_recorder_gap(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    n = 25 * 60
    fill(fake, BTC_MARKETS, T0, n)
    gap = T0 + (n - 30) * MINUTE_MS  # one minute the recorder wasn't connected
    conn.execute("DELETE FROM coverage WHERE market = 'BTC'")
    cov.add_coverage(conn, TAKER_STREAM, "BTC", T0, gap)
    cov.add_coverage(conn, TAKER_STREAM, "BTC", gap + MINUTE_MS, T0 + n * MINUTE_MS)
    ts = T0 + n * MINUTE_MS
    s = make_flows(conn, fake, now=ts + HOUR_MS).get_event_snapshot("BTC", ts)
    assert s["quality"]["missing_markets"] == ["HL:BTC"]
    assert s["windows"]["1h"]["partial"] and s["windows"]["4h"]["partial"]
    assert s["windows"]["1h"]["markets_reporting"] == len(BTC_MARKETS) - 1


def test_weekly_bars_from_daily(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    monday = T0 - 4 * DAY_MS  # 2026-11-30
    for d in (0, 1, 3):  # Wednesday has no data at all
        fake.add(
            "HL:BTC",
            monday + d * DAY_MS,
            buy=10.0,
            sell=4.0,
            trades=2,
            close=float(d),
            covered_ms=DAY_MS,
        )
    f = make_flows(conn, fake, now=monday + 4 * DAY_MS + HOUR_MS)
    df = f.get_flow_bars("BTC", "perp_hl", "1w", monday + DAY_MS)
    r = df.row(0, named=True)
    assert r["ts"] == monday and r["buy_usd"] == 30.0 and r["delta_usd"] == 18.0
    assert r["close_ref"] is None  # reference is Binance futures, which had nothing
    assert r["partial"] and not r["complete"]


# ------------------------------------------------------------------ CVD


def test_cvd_anchored_and_tainted_by_gaps(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    for i in (0, 1, 3):
        fake.add("HL:BTC", T0 + i * HOUR_MS, buy=10.0, sell=4.0, trades=2, covered_ms=HOUR_MS)
    f = make_flows(conn, fake, now=T0 + 5 * HOUR_MS)
    cvd = f.get_cvd("BTC", "perp_hl", "1h", T0)
    assert cvd["cvd_usd"].to_list() == [6.0, 12.0, 18.0]
    assert cvd["partial_since_anchor"].to_list() == [False, False, True]  # 02:00 missing
    with pytest.raises(ValueError, match="bar open"):
        f.get_cvd("BTC", "perp_hl", "1h", T0 + 1)


# ------------------------------------------------------------------ OI and funding


def add_oi(
    conn: sqlite3.Connection,
    venue: str,
    asset: str,
    ts: int,
    oi: float | None,
    mark: float = 10.0,
    f8: float = 0.0001,
    ok: int = 1,
) -> None:
    conn.execute(
        """INSERT INTO cex_oi_funding (ts_ms, venue, asset, symbol, mark_price, oi_base, oi_usd,
             funding_rate, funding_interval_h, funding_8h, next_funding_ms, ok)
           VALUES (?, ?, ?, 'x', ?, ?, ?, ?, 8, ?, 0, ?)""",
        (
            ts,
            venue,
            asset,
            mark if ok else None,
            oi,
            oi * mark if ok and oi else None,
            f8 if ok else None,
            f8 if ok else None,
            ok,
        ),
    )


def add_ctx(
    conn: sqlite3.Connection, coin: str, ts: int, oi: float, mark: float, f1h: float
) -> None:
    conn.execute(
        """INSERT INTO asset_ctx (coin, ts, oi, mark_px, oracle_px, funding_1h, source)
           VALUES (?, ?, ?, ?, ?, ?, 'ws')""",
        (coin, ts, oi, mark, mark, f1h),
    )


def test_oi_funding_last_ok_value_per_bar(conn: sqlite3.Connection) -> None:
    for i in range(10):
        t = T0 + i * MINUTE_MS
        add_oi(conn, "binance", "BTC", t, 100.0 + i)
        add_oi(conn, "bybit", "BTC", t, 50.0, f8=0.0003, ok=0 if i >= 5 else 1)
        add_ctx(conn, "BTC", t, 20.0, 10.0, 0.00001)
    f = make_flows(conn, FakeAggr(), now=T0 + HOUR_MS)
    df = f.get_oi_funding("BTC", "5m", T0, T0 + 10 * MINUTE_MS)
    a, b = df.row(0, named=True), df.row(1, named=True)
    assert a["oi_base_binance"] == 104.0 and a["oi_usd_binance"] == 1040.0
    assert a["ok_bybit"] and not b["ok_bybit"] and b["oi_usd_bybit"] is None
    assert not a["ok_okx"] and not a["ok_bitget"]
    assert a["venues_expected"] == 5 and a["venues_reporting"] == 3
    assert a["funding_8h_hl"] == pytest.approx(0.00008)  # hourly x 8
    assert a["oi_usd_hl"] == 200.0
    assert a["oi_usd_total"] == 1040.0 + 500.0 + 200.0
    assert a["funding_8h_oiw"] == pytest.approx(
        (1040 * 0.0001 + 500 * 0.0003 + 200 * 0.00008) / 1740
    )
    # Change vs the previous bar uses venues ok in both (binance, hl): bybit dropped out.
    assert b["oi_change_pct"] == pytest.approx((1090 + 200 - 1240) / 1240 * 100)
    assert a["oi_change_pct"] is None and a["partial"] and a["complete"]


def test_oi_funding_shape_for_every_asset(conn: sqlite3.Connection) -> None:
    f = make_flows(conn, FakeAggr(), now=T0 + HOUR_MS)
    for asset in ("BTC", "ETH", "SOL", "HYPE", "ZEC"):
        add_oi(conn, "okx", asset, T0, 1.0)
        df = f.get_oi_funding(asset, "1h", T0)
        assert df.height == 1 and set(f.oi_schema(asset)) == set(df.columns)
        assert {"oi_usd_okx", "funding_8h_hl", "ok_binance"} <= set(df.columns)


# ------------------------------------------------------------------ event snapshot


@pytest.fixture
def snapshot_world(conn: sqlite3.Connection) -> Iterator[tuple[AggFlows, FakeAggr, int]]:
    """26 h of BTC flow and OI; ts = T0 + 26h + 30 s, everything settled."""
    fake = FakeAggr(conn)
    start = T0
    minutes = 26 * 60
    fill(fake, BTC_MARKETS, start, minutes)
    for i in range(minutes):
        t = start + i * MINUTE_MS
        for v in AGG_POLL_VENUES:
            add_oi(conn, v, "BTC", t, 1000.0 + i)
        add_ctx(conn, "BTC", t, 100.0 + i, 10.0, 0.00001)
    ts = start + minutes * MINUTE_MS + 30_000
    yield make_flows(conn, fake, now=ts + HOUR_MS), fake, ts


def test_snapshot_values(snapshot_world: tuple[AggFlows, FakeAggr, int]) -> None:
    f, _, ts = snapshot_world
    s = f.get_event_snapshot("BTC", ts)
    end = ts - 30_000
    assert s["window_end_ms"] == end and set(s["windows"]) == set(SNAPSHOT_WINDOWS_MIN)
    w = s["windows"]["1h"]
    n_spot, n_perp = len(BTC.spot_cex), len(BTC.perp_cex)
    assert w["spot_delta_usd"] == n_spot * 60 * 40.0  # markets x 60 min x (100 - 60)
    assert w["perp_cex_delta_usd"] == n_perp * 60 * 40.0 and w["perp_hl_delta_usd"] == 60 * 40.0
    assert w["spot_delta_ratio"] == pytest.approx(0.25)
    assert w["markets_reporting"] == len(BTC_MARKETS) and not w["partial"]
    # OI at the end is the poll of the last closed minute (i = 1559); 1h earlier i = 1499.
    assert w["oi_change_pct_by_venue"]["binance"] == pytest.approx((2559 - 2499) / 2499 * 100)
    assert s["quality"] == {"missing_markets": [], "missing_oi_venues": [], "partial": False}
    assert s["funding_8h_oiw_now"] == pytest.approx(
        (4 * 25590 * 0.0001 + 16590 * 0.00008) / (4 * 25590 + 16590)
    )
    assert s["funding_8h_oiw_pctile_30d"] is None  # under 30 days of poller history


def test_v8_snapshot_never_looks_ahead(snapshot_world: tuple[AggFlows, FakeAggr, int]) -> None:
    f, fake, ts = snapshot_world
    before = f.get_event_snapshot("BTC", ts)
    # Poison everything after ts, including the minute that contains ts.
    end = ts - 30_000
    for m in BTC_MARKETS:
        for i in range(0, 90):
            fake.add(m, end + i * MINUTE_MS, buy=1e12, sell=0.0, trades=9, liq_long=1e12)
    fake.pending.append(
        {
            "time": end + 5_000,
            "market": BTC_MARKETS[0],
            "close": 1.0,
            "vbuy": 1e12,
            "vsell": 0,
            "cbuy": 1,
            "csell": 0,
            "lbuy": 0,
            "lsell": 0,
        }
    )
    for i in range(0, 90):
        for v in AGG_POLL_VENUES:
            f.conn.execute(
                "DELETE FROM cex_oi_funding WHERE venue = ? AND ts_ms = ?", (v, end + i * MINUTE_MS)
            )
            add_oi(f.conn, v, "BTC", end + i * MINUTE_MS, 1e12, f8=1.0)
        f.conn.execute(
            "DELETE FROM asset_ctx WHERE coin = 'BTC' AND ts = ?", (end + i * MINUTE_MS,)
        )
        add_ctx(f.conn, "BTC", end + i * MINUTE_MS, 1e12, 10.0, 1.0)
    f.aggr._cache.clear()
    after = f.get_event_snapshot("BTC", ts)
    assert after == before
    assert all(to <= end for _, to, _, _ in fake.requests)


def test_live_snapshot_stops_at_settled_minute(
    snapshot_world: tuple[AggFlows, FakeAggr, int],
) -> None:
    f, _, ts = snapshot_world
    f._now = Clock(ts)  # a live call: ts is now
    s = f.get_event_snapshot("BTC", ts)
    assert s["window_end_ms"] == (ts - 120_000) // MINUTE_MS * MINUTE_MS


def test_snapshot_flags_silent_markets_and_missing_venues(conn: sqlite3.Connection) -> None:
    fake = FakeAggr(conn)
    silent = "OKEX:BTC-USDT"
    n = 25 * 60  # enough history for the 24h window (+ silence lookback)
    fill(fake, [m for m in BTC_MARKETS if m != silent], T0, n)
    fill(fake, [silent], T0, n - 20)  # silent for the last 20 minutes
    for i in range(n):
        add_oi(conn, "binance", "BTC", T0 + i * MINUTE_MS, 10.0)
    ts = T0 + n * MINUTE_MS
    s = make_flows(conn, fake, now=ts + HOUR_MS).get_event_snapshot("BTC", ts)
    w = s["windows"]["1h"]
    assert w["markets_reporting"] == len(BTC_MARKETS) - 1 and w["partial"]
    assert s["quality"]["missing_markets"] == [silent]
    assert s["quality"]["missing_oi_venues"] == ["bybit", "okx", "bitget", "hl"]
    assert s["windows"]["1h"]["oi_change_pct_by_venue"]["binance"] == 0.0


def test_snapshot_shape_for_every_asset(conn: sqlite3.Connection) -> None:
    f = make_flows(conn, FakeAggr(), now=T0 + DAY_MS)
    for asset in ("BTC", "ETH", "SOL", "HYPE", "ZEC"):
        s = f.get_event_snapshot(asset, T0 + DAY_MS)
        assert set(s) == {
            "asset",
            "ts_ms",
            "window_end_ms",
            "windows",
            "funding_8h_oiw_now",
            "funding_8h_oiw_pctile_30d",
            "quality",
        }
        assert set(s["windows"]["4h"]) >= {
            "spot_delta_usd",
            "perp_delta_ratio",
            "liq_long_usd",
            "oi_change_pct_total",
            "oi_change_pct_by_venue",
        }
        assert s["quality"]["partial"]  # no data at all
        json.dumps(s)  # plain JSON-able values


def test_funding_percentile_after_30_days(conn: sqlite3.Connection) -> None:
    end = T0 + 31 * DAY_MS
    for h in range(31 * 24 - 1):  # hourly polls; funding rises over time
        add_oi(conn, "binance", "BTC", T0 + h * HOUR_MS + 59 * MINUTE_MS, 10.0, f8=h * 1e-6)
    add_oi(conn, "binance", "BTC", end - MINUTE_MS, 10.0, f8=360 * 1e-6)
    f = make_flows(conn, FakeAggr(), now=end + HOUR_MS)
    s = f.get_event_snapshot("BTC", end)
    # Trailing 30 days hold hours 24..743 -> 720 values (hour 743's is the latest poll, 360e-6);
    # 360e-6 is >= hours 24..360 (337 values) and itself.
    assert s["funding_8h_oiw_pctile_30d"] == pytest.approx(100 * 338 / 720)


# ------------------------------------------------------------------ config


def test_thin_markets_must_belong_to_the_asset() -> None:
    cfg = Config()
    cfg.aggflows.assets["BTC"].thin_markets = ["COINBASE:ETH-USD"]
    with pytest.raises(ValueError, match="thin_markets"):
        cfg.validate()


# ------------------------------------------------------------------ V3 (check logic)


def test_v3_compares_covered_settled_hours(conn: sqlite3.Connection) -> None:
    from hlflows import coverage as cov
    from hlflows.aggflows.checks import v3

    fake = FakeAggr(conn)
    hours = 6
    for i in range(hours * 60):
        t = T0 + i * MINUTE_MS
        buy, sell = 1000.0 + (i % 60) * 10 * (1 + i // 60), 900.0 + i % 7
        fake.add("HYPERLIQUID:BTC", t, buy=buy, sell=sell, trades=3)
        if i // 60 != 2:  # the recorder missed hour 2 entirely
            conn.execute(
                """INSERT INTO bars (market, res, ts, o, h, l, c, volume, n, buy_sz, sell_sz,
                     buy_ntl, sell_ntl, source) VALUES ('BTC', '1m', ?, 1, 1, 1, 1, 1, 3, 1, 1,
                     ?, ?, 'ws')""",
                (t, buy * 1.05, sell),  # recorder sees 5% more buying
            )
    cov.add_coverage(conn, "taker_1m", "BTC", T0, T0 + 2 * HOUR_MS)
    cov.add_coverage(conn, "taker_1m", "BTC", T0 + 3 * HOUR_MS, T0 + hours * HOUR_MS)
    f = make_flows(conn, fake, now=T0 + hours * HOUR_MS + 5 * MINUTE_MS)
    res = v3(f, "BTC", hours=hours)
    assert [h.ts for h in res.hours] == [T0 + i * HOUR_MS for i in (0, 1, 3, 4, 5)]
    assert res.skipped == 1
    assert res.corr is not None and res.corr > 0.99
    assert res.volume_diff is not None and -0.05 < res.volume_diff < 0
    assert not res.passed  # correlated, but the summed delta is well over 3% off
    assert res.sum_diff is not None and res.sum_diff < -0.03


def test_v3_pass_when_identical(conn: sqlite3.Connection) -> None:
    from hlflows import coverage as cov
    from hlflows.aggflows.checks import v3

    fake = FakeAggr(conn)
    for i in range(4 * 60):
        t = T0 + i * MINUTE_MS
        buy, sell = 500.0 + (i * 37) % 400, 450.0 + (i * 11) % 300
        fake.add("HYPERLIQUID:HYPE", t, buy=buy, sell=sell, trades=2)
        conn.execute(
            """INSERT INTO bars (market, res, ts, o, h, l, c, volume, n, buy_sz, sell_sz,
                 buy_ntl, sell_ntl, source) VALUES ('HYPE', '1m', ?, 1, 1, 1, 1, 1, 2, 1, 1,
                 ?, ?, 'ws')""",
            (t, buy, sell),
        )
    cov.add_coverage(conn, "taker_1m", "HYPE", T0, T0 + 4 * HOUR_MS)
    res = v3(make_flows(conn, fake, now=T0 + 5 * HOUR_MS), "HYPE", hours=4)
    assert len(res.hours) == 4 and res.passed and res.sum_diff == pytest.approx(0)


def test_hl_liquidations_kept_apart_and_in_snapshot(
    snapshot_world: tuple[AggFlows, FakeAggr, int],
) -> None:
    f, _, ts = snapshot_world
    end = ts - 30_000
    for i, (side, ntl, t) in enumerate(
        [
            ("long", 1000.0, end - 30 * MINUTE_MS),
            ("short", 250.0, end - 2 * HOUR_MS),
            ("long", 5.0, end + 10_000),
        ]  # after ts: must not count
    ):
        f.conn.execute(
            """INSERT INTO liquidations (id, coin, ts, address, side, sz, px, ntl, method, source)
               VALUES (?, 'BTC', ?, '0x0', ?, 1, 1, ?, 'market', 'watched_fills')""",
            (f"t:{i}", t, side, ntl),
        )
    s = f.get_event_snapshot("BTC", ts)
    assert s["windows"]["1h"]["hl_liq_long_usd_partial"] == 1000.0
    assert s["windows"]["1h"]["hl_liq_short_usd_partial"] == 0.0
    assert s["windows"]["4h"]["hl_liq_short_usd_partial"] == 250.0
    assert s["windows"]["1h"]["liq_long_usd"] == 0.0  # aggr-only field: HL not mixed in
    bars = f.get_hl_liquidations("BTC", "1h", end - 3 * HOUR_MS, end)
    assert bars["liq_long_usd"].sum() == 1000.0 and bars["liq_short_usd"].sum() == 250.0
