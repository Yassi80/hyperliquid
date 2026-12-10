"""aggflows OI/funding poller: normalisation (spec V5), venue parsers on recorded live
responses (tests/fixtures/cex), failure handling and the poll loop's timing."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from hlflows.aggflows import normalize, venues
from hlflows.aggflows.poller import AggPoller, make_client
from hlflows.aggflows.venues import VenueError
from hlflows.config import AGG_POLL_VENUES, AggflowsConfig, Config
from tests.conftest import fixture_json

# ------------------------------------------------------------------ V5: normalisation


@pytest.mark.parametrize(
    ("rate", "interval_h", "expected_8h"),
    [(0.0001, 8, 0.0001), (0.0001, 4, 0.0002), (0.0001, 1, 0.0008), (-0.0003, 8, -0.0003)],
)
def test_v5_funding_8h(rate: float, interval_h: float, expected_8h: float) -> None:
    assert normalize.funding_8h(rate, interval_h) == pytest.approx(expected_8h)


def test_funding_apr_and_oi_usd() -> None:
    assert normalize.funding_apr(0.0001, 8) == pytest.approx(0.0001 * 3 * 365)
    assert normalize.funding_apr(0.0001, 1) == pytest.approx(0.0001 * 24 * 365)
    assert normalize.oi_usd(2.5, 40_000.0) == 100_000.0
    with pytest.raises(ValueError):
        normalize.funding_apr(0.0001, 0)


# ------------------------------------------------------------------ parsers (live fixtures)


def cex(name: str) -> Any:
    return fixture_json(f"cex/{name}.json")


def test_binance_funding_info_lists_only_adjusted_symbols() -> None:
    intervals = venues.parse_binance_funding_info(cex("binance_fundingInfo"))
    assert intervals["HYPEUSDT"] == 4  # adjusted interval (recorded 2026-12-04)
    assert intervals["BTCUSDT"] == 8


def test_parse_binance() -> None:
    q = venues.parse_binance(cex("binance_premiumIndex_HYPEUSDT"),
                             cex("binance_openInterest_HYPEUSDT"), "HYPEUSDT",
                             {"HYPEUSDT": 4.0})  # fmt: skip
    pi = cex("binance_premiumIndex_HYPEUSDT")
    assert q.mark_price == float(pi["markPrice"])
    assert q.funding_rate == float(pi["lastFundingRate"])
    assert q.next_funding_ms == pi["nextFundingTime"]
    assert q.oi_base == float(cex("binance_openInterest_HYPEUSDT")["openInterest"])
    assert q.funding_interval_h == 4
    # A symbol fundingInfo doesn't list is 8h.
    btc = venues.parse_binance(cex("binance_premiumIndex_BTCUSDT"),
                               cex("binance_openInterest_BTCUSDT"), "BTCUSDT", {})  # fmt: skip
    assert btc.funding_interval_h == 8


def test_parse_binance_rejects_wrong_symbol() -> None:
    with pytest.raises(VenueError):
        venues.parse_binance(cex("binance_premiumIndex_BTCUSDT"),
                             cex("binance_openInterest_HYPEUSDT"), "BTCUSDT", {})  # fmt: skip


def test_parse_bybit() -> None:
    raw = cex("bybit_tickers_BTCUSDT")
    t = raw["result"]["list"][0]
    q = venues.parse_bybit(raw, "BTCUSDT")
    assert q.oi_base == float(t["openInterest"])
    assert q.mark_price == float(t["markPrice"])
    assert q.funding_rate == float(t["fundingRate"])
    assert q.funding_interval_h == float(t["fundingIntervalHour"])
    assert q.next_funding_ms == int(t["nextFundingTime"])
    # The venue's own USD OI agrees with oi_base x mark to within mark/last drift.
    assert normalize.oi_usd(q.oi_base, q.mark_price) == pytest.approx(
        float(t["openInterestValue"]), rel=0.002
    )


def test_parse_bybit_errors() -> None:
    with pytest.raises(VenueError, match="retCode"):
        venues.parse_bybit({"retCode": 10001, "retMsg": "Not supported symbols"}, "ZECUSDT")
    with pytest.raises(VenueError, match="not in tickers"):
        venues.parse_bybit(cex("bybit_tickers_BTCUSDT"), "ETHUSDT")
    bad = cex("bybit_tickers_BTCUSDT")
    bad["result"]["list"][0]["fundingIntervalHour"] = "0"
    with pytest.raises(VenueError, match="positive"):
        venues.parse_bybit(bad, "BTCUSDT")


def test_parse_okx() -> None:
    oi, fr = cex("okx_open-interest_BTC-USDT-SWAP"), cex("okx_funding-rate_BTC-USDT-SWAP")
    q = venues.parse_okx(oi, fr, cex("okx_mark-price_BTC-USDT-SWAP"), "BTC-USDT-SWAP")
    f = fr["data"][0]
    assert q.oi_base == float(oi["data"][0]["oiCcy"])  # coin, not contracts
    assert q.funding_rate == float(f["fundingRate"])
    # fundingTime is the upcoming settlement; the interval is the step to nextFundingTime.
    assert q.next_funding_ms == int(f["fundingTime"])
    assert q.funding_interval_h == 8
    assert normalize.oi_usd(q.oi_base, q.mark_price) == pytest.approx(
        float(oi["data"][0]["oiUsd"]), rel=0.002
    )


def test_parse_okx_error_code() -> None:
    err = {"code": "51001", "msg": "Instrument ID does not exist", "data": []}
    with pytest.raises(VenueError, match="51001"):
        venues.parse_okx(err, cex("okx_funding-rate_BTC-USDT-SWAP"),
                         cex("okx_mark-price_BTC-USDT-SWAP"), "BTC-USDT-SWAP")  # fmt: skip


def test_parse_bitget() -> None:
    t, f = cex("bitget_ticker_BTCUSDT"), cex("bitget_current-fund-rate_BTCUSDT")
    q = venues.parse_bitget(t, f, "BTCUSDT")
    assert q.oi_base == float(t["data"][0]["holdingAmount"])  # coin units
    assert q.mark_price == float(t["data"][0]["markPrice"])
    assert q.funding_rate == float(f["data"][0]["fundingRate"])
    assert q.funding_interval_h == 8 and q.next_funding_ms == int(f["data"][0]["nextUpdate"])
    # HYPE settles every 4h on Bitget (recorded 2026-12-06).
    hype = _for_symbol(t, "BTCUSDT", "HYPEUSDT")
    q = venues.parse_bitget(hype, cex("bitget_current-fund-rate_HYPEUSDT"), "HYPEUSDT")
    assert q.funding_interval_h == 4
    assert normalize.funding_8h(q.funding_rate, 4) == pytest.approx(2 * q.funding_rate)


def test_parse_bitget_errors() -> None:
    err = {"code": "40034", "msg": "Parameter NOPEUSDT does not exist", "data": None}
    with pytest.raises(VenueError, match="40034"):
        venues.parse_bitget(err, cex("bitget_current-fund-rate_BTCUSDT"), "NOPEUSDT")
    with pytest.raises(VenueError, match="not in response"):
        venues.parse_bitget(cex("bitget_ticker_BTCUSDT"),
                            cex("bitget_current-fund-rate_BTCUSDT"), "ETHUSDT")  # fmt: skip
    bad = cex("bitget_current-fund-rate_BTCUSDT")
    bad["data"][0]["fundingRateInterval"] = "0"
    with pytest.raises(VenueError, match="positive"):
        venues.parse_bitget(cex("bitget_ticker_BTCUSDT"), bad, "BTCUSDT")


# ------------------------------------------------------------------ fake venues


def _for_symbol(data: Any, old: str, new: str) -> Any:
    return json.loads(json.dumps(data).replace(old, new))


class FakeVenues:
    """Serves the recorded responses for every configured symbol; tests override routes."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.fail: dict[str, Callable[[httpx.Request], httpx.Response]] = {}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path, q = request.url.path, dict(request.url.params)
        self.calls.append(path)
        for prefix, handler in self.fail.items():
            if request.url.host.startswith(prefix) or path.endswith(prefix):
                return handler(request)
        if path == "/fapi/v1/fundingInfo":
            return httpx.Response(200, json=cex("binance_fundingInfo"))
        if path in ("/fapi/v1/premiumIndex", "/fapi/v1/openInterest"):
            name = "premiumIndex" if path.endswith("premiumIndex") else "openInterest"
            return httpx.Response(200, json=_for_symbol(
                cex(f"binance_{name}_BTCUSDT"), "BTCUSDT", q["symbol"]))  # fmt: skip
        if path == "/v5/market/tickers":
            return httpx.Response(200, json=_for_symbol(
                cex("bybit_tickers_BTCUSDT"), "BTCUSDT", q["symbol"]))  # fmt: skip
        if path.startswith("/api/v2/mix/market/"):
            name = path.rsplit("/", 1)[1]
            return httpx.Response(200, json=_for_symbol(
                cex(f"bitget_{name}_BTCUSDT"), "BTCUSDT", q["symbol"]))  # fmt: skip
        if path.startswith("/api/v5/public/"):
            name = path.rsplit("/", 1)[1]
            return httpx.Response(200, json=_for_symbol(
                cex(f"okx_{name}_BTC-USDT-SWAP"), "BTC-USDT-SWAP", q["instId"]))  # fmt: skip
        return httpx.Response(404, text=f"no fake for {request.url}")


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    slept: list[float] = []

    async def fake_sleep(s: float) -> None:
        slept.append(s)

    monkeypatch.setattr(venues, "_sleep", fake_sleep)
    return slept


def _poller(conn: sqlite3.Connection, fake: FakeVenues) -> AggPoller:
    client = httpx.AsyncClient(transport=httpx.MockTransport(fake))
    return AggPoller(AggflowsConfig(), conn, client)


def _rows(conn: sqlite3.Connection, venue: str) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM cex_oi_funding WHERE venue = ? ORDER BY asset", (venue,)
    ).fetchall()


TS = 1_796_400_000_000  # a minute boundary


async def test_one_round_all_venues(conn: sqlite3.Connection, no_sleep: list[float]) -> None:
    p = _poller(conn, FakeVenues())
    for v in AGG_POLL_VENUES:
        await p.poll_once(v, TS)
    rows = conn.execute("SELECT * FROM cex_oi_funding").fetchall()
    assert len(rows) == 20 and all(r["ok"] == 1 and r["ts_ms"] == TS for r in rows)
    for r in rows:
        assert r["oi_usd"] == pytest.approx(r["oi_base"] * r["mark_price"])
        assert r["funding_8h"] == pytest.approx(r["funding_rate"] * 8 / r["funding_interval_h"])
    hype = {r["asset"]: r for r in _rows(conn, "binance")}["HYPE"]
    assert hype["funding_interval_h"] == 4  # from fundingInfo
    assert {r["symbol"] for r in _rows(conn, "okx")} >= {"ZEC-USDT-SWAP", "HYPE-USDT-SWAP"}
    assert {r["symbol"] for r in _rows(conn, "bitget")} >= {"ZECUSDT", "HYPEUSDT"}
    st = conn.execute("SELECT * FROM stream_state WHERE stream = 'cex:okx'").fetchone()
    assert st["count"] == 5 and st["last_ok_ts"] == TS and st["detail"] == "5/5 ok"
    assert no_sleep == []


async def test_failing_venue_writes_null_rows_and_spares_the_others(
    conn: sqlite3.Connection, no_sleep: list[float]
) -> None:
    fake = FakeVenues()
    fake.fail["www.okx.com"] = lambda r: httpx.Response(503, text="maintenance")
    p = _poller(conn, fake)
    for v in AGG_POLL_VENUES:
        await p.poll_once(v, TS)
    okx = _rows(conn, "okx")
    assert len(okx) == 5 and all(r["ok"] == 0 for r in okx)
    for col in ("mark_price", "oi_base", "oi_usd", "funding_rate", "funding_8h",
                "funding_interval_h", "next_funding_ms"):  # fmt: skip
        assert all(r[col] is None for r in okx), col
    others = _rows(conn, "binance") + _rows(conn, "bybit") + _rows(conn, "bitget")
    assert len(others) == 15 and all(r["ok"] == 1 for r in others)
    st = conn.execute("SELECT * FROM stream_state WHERE stream = 'cex:okx'").fetchone()
    assert st["count"] == 0 and st["last_ok_ts"] is None and "503" in st["detail"]
    # Exactly one retry per call: 3 calls x 5 assets x 2 attempts.
    assert sum(c.startswith("/api/v5/") for c in fake.calls) == 30


async def test_no_carry_forward(conn: sqlite3.Connection, no_sleep: list[float]) -> None:
    fake = FakeVenues()
    p = _poller(conn, fake)
    await p.poll_once("bybit", TS)
    fake.fail["/v5/market/tickers"] = lambda r: httpx.Response(500)
    await p.poll_once("bybit", TS + 60_000)
    later = conn.execute(
        "SELECT * FROM cex_oi_funding WHERE venue = 'bybit' AND ts_ms = ?", (TS + 60_000,)
    ).fetchall()
    assert len(later) == 5 and all(r["ok"] == 0 and r["oi_base"] is None for r in later)


async def test_429_waits_for_retry_after_then_retries(
    conn: sqlite3.Connection, no_sleep: list[float]
) -> None:
    fake, hits = FakeVenues(), {"n": 0}
    ok = FakeVenues()

    def once_429(request: httpx.Request) -> httpx.Response:
        hits["n"] += 1
        if hits["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return ok(request)

    fake.fail["/v5/market/tickers"] = once_429
    p = _poller(conn, fake)
    await p.poll_once("bybit", TS)
    assert 7.0 in no_sleep
    assert all(r["ok"] == 1 for r in _rows(conn, "bybit"))


async def test_binance_without_funding_info_is_not_ok(
    conn: sqlite3.Connection, no_sleep: list[float]
) -> None:
    fake = FakeVenues()
    fake.fail["/fapi/v1/fundingInfo"] = lambda r: httpx.Response(500)
    p = _poller(conn, fake)
    await p.poll_once("binance", TS)
    rows = _rows(conn, "binance")
    assert len(rows) == 5 and all(r["ok"] == 0 for r in rows)  # interval would be a guess
    # Once fundingInfo answers, rows are ok again.
    del fake.fail["/fapi/v1/fundingInfo"]
    p._binance_intervals_ts = 0
    await p.poll_once("binance", TS + 60_000)
    assert (
        conn.execute(
            "SELECT MIN(ok) FROM cex_oi_funding WHERE venue = 'binance' AND ts_ms = ?",
            (TS + 60_000,),
        ).fetchone()[0]
        == 1
    )


def test_next_run_aligns_to_minute_plus_offset(conn: sqlite3.Connection) -> None:
    p = AggPoller(AggflowsConfig(), conn, make_client())
    assert p._next_run("bybit", TS) == TS + 5_000
    assert p._next_run("bybit", TS + 5_000) == TS + 65_000
    assert p._next_run("okx", TS + 7_999) == TS + 8_000
    assert p._next_run("bitget", TS + 9_000) == TS + 11_000


def test_older_config_gets_new_coin_thresholds_and_no_duplicate_coins() -> None:
    cfg = Config()
    cfg.markets.coins = ["BTC", "ETH", "SOL", "HYPE", "ZEC", "ZEC"]  # e.g. an edit run twice
    cfg.wallets.qualify_ntl = {"BTC": 1.0, "ETH": 1.0, "SOL": 1.0, "HYPE": 1.0}  # no ZEC
    cfg.validate()
    assert cfg.markets.coins == ["BTC", "ETH", "SOL", "HYPE", "ZEC"]
    assert cfg.wallets.qualify_ntl["ZEC"] == 1e5 and cfg.wallets.qualify_ntl["BTC"] == 1.0
    assert cfg.footprint.tick["ZEC"] == 0.1


@pytest.mark.parametrize(
    ("since", "error"),
    [("", None), ("2026-12-10 09:00", None), ("2026-12-10T09:00:00", None),
     ("2026-12-10 09:30", "on the hour"), ("soon", "not a date")],
)  # fmt: skip
def test_coin_volume_since_must_be_an_hour(since: str, error: str | None) -> None:
    cfg = Config()
    cfg.aggflows.coin_volume_since = since
    if error is None:
        cfg.validate()
    else:
        with pytest.raises(ValueError, match=error):
            cfg.validate()


def test_poll_offsets_default_for_a_venue_the_config_lacks() -> None:
    # An hlflows.toml written before Bitget was added lists only the first three venues.
    cfg = Config()
    cfg.aggflows.poll_offsets_s = {"binance": 1.0, "bybit": 5.0, "okx": 8.0}
    cfg.validate()
    assert cfg.aggflows.poll_offsets_s == {"binance": 1.0, "bybit": 5.0, "okx": 8.0,
                                           "bitget": 11.0}  # fmt: skip


def test_ok_constraint(conn: sqlite3.Connection) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO cex_oi_funding (ts_ms, venue, asset, symbol, ok) "
                     "VALUES (1, 'okx', 'BTC', 'x', 2)")  # fmt: skip


def test_default_config_covers_the_five_assets() -> None:
    cfg = Config()
    cfg.validate()
    a = cfg.aggflows.assets
    assert set(a) == {"BTC", "ETH", "SOL", "HYPE", "ZEC"}
    assert a["HYPE"].reference_market == "HYPERLIQUID:HYPE" and a["HYPE"].spot_hl == "HYPE/spot"
    assert "BYBIT:ZECUSDT-SPOT" not in a["ZEC"].spot_cex
    assert a["BTC"].oi_venues == {"binance": "BTCUSDT", "bybit": "BTCUSDT", "okx": "BTC-USDT-SWAP",
                                  "bitget": "BTCUSDT", "hl": "BTC"}  # fmt: skip
    assert "KRAKEN:XBT/USD" in a["BTC"].spot_cex and "KRAKEN:ETH/USD" in a["ETH"].spot_cex
    n = sum(len(x.spot_cex) + len(x.perp_cex) + len(x.perp_hl) for x in a.values())
    assert n == 64  # = deploy/aggflows/aggr.config.json


def test_default_markets_match_the_aggr_server_config() -> None:
    from pathlib import Path

    conf = Path(__file__).parents[1] / "deploy" / "aggflows" / "aggr.config.json"
    pairs = set(json.loads(conf.read_text())["pairs"])
    assets = Config().aggflows.assets
    ours = {m for x in assets.values() for m in (*x.spot_cex, *x.perp_cex)}
    # perp_hl comes from the recorder ("HL:<coin>"); aggr-server still collects
    # HYPERLIQUID:<coin> for the V3 cross-check.
    assert all(x.perp_hl == [f"HL:{c}"] for c, x in assets.items())
    ours |= {f"HYPERLIQUID:{c}" for c in assets}
    assert ours == pairs
    assert all(x.reference_market in pairs for x in Config().aggflows.assets.values())
