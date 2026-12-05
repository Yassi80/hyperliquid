"""Public OI/funding endpoints of Binance USDⓈ-M, Bybit linear, OKX swaps (spec §6.1) and
Bitget USDT-M futures (added 2026-12-06).

Parsers are pure functions over the decoded JSON and raise VenueError on anything
unexpected, so a changed response shows up as an ok = 0 row, never as a wrong number.
Field notes from live responses are in docs/aggflows/deviations.md.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any

import httpx

log = logging.getLogger(__name__)

BINANCE = "https://fapi.binance.com"
BYBIT = "https://api.bybit.com"
OKX = "https://www.okx.com"
BITGET = "https://api.bitget.com"
HOUR_MS = 3_600_000
RETRY_AFTER_CAP_S = 20.0  # never wait longer than this on a 429 within one poll
_sleep = asyncio.sleep  # retry waits; tests replace it


class VenueError(RuntimeError):
    pass


@dataclass(frozen=True)
class VenueQuote:
    """One venue's OI and funding for one symbol, in the venue's own units."""

    mark_price: float
    oi_base: float  # coin units
    funding_rate: float  # per funding interval
    funding_interval_h: float
    next_funding_ms: int


def _num(d: dict[str, Any], key: str) -> float:
    try:
        v = float(d[key])
    except (KeyError, TypeError, ValueError) as exc:
        raise VenueError(f"field {key!r} missing or not a number: {d.get(key)!r}") from exc
    if v != v:  # NaN
        raise VenueError(f"field {key!r} is NaN")
    return v


def _positive(v: float, what: str) -> float:
    if v <= 0:
        raise VenueError(f"{what} must be positive, got {v}")
    return v


# ---------------------------------------------------------------- Binance USDⓈ-M


def parse_binance_funding_info(data: Any) -> dict[str, float]:
    """fundingInfo lists only symbols with an adjusted cap/floor/interval; others are 8h."""
    if not isinstance(data, list):
        raise VenueError(f"fundingInfo: expected a list, got {type(data).__name__}")
    return {
        str(x["symbol"]): _positive(_num(x, "fundingIntervalHours"), "fundingIntervalHours")
        for x in data
        if "symbol" in x
    }


def parse_binance(
    premium_index: Any, open_interest: Any, symbol: str, intervals: dict[str, float]
) -> VenueQuote:
    if premium_index.get("symbol") != symbol or open_interest.get("symbol") != symbol:
        raise VenueError(f"binance: response is not for {symbol}")
    return VenueQuote(
        mark_price=_positive(_num(premium_index, "markPrice"), "markPrice"),
        oi_base=_num(open_interest, "openInterest"),
        funding_rate=_num(premium_index, "lastFundingRate"),
        funding_interval_h=intervals.get(symbol, 8.0),
        next_funding_ms=int(_num(premium_index, "nextFundingTime")),
    )


# ---------------------------------------------------------------- Bybit linear


def parse_bybit(tickers: Any, symbol: str) -> VenueQuote:
    if tickers.get("retCode") != 0:
        raise VenueError(f"bybit: retCode {tickers.get('retCode')} {tickers.get('retMsg')!r}")
    rows = [x for x in tickers.get("result", {}).get("list", []) if x.get("symbol") == symbol]
    if len(rows) != 1:
        raise VenueError(f"bybit: {symbol} not in tickers response")
    t = rows[0]
    return VenueQuote(
        mark_price=_positive(_num(t, "markPrice"), "markPrice"),
        oi_base=_num(t, "openInterest"),
        funding_rate=_num(t, "fundingRate"),
        funding_interval_h=_positive(_num(t, "fundingIntervalHour"), "fundingIntervalHour"),
        next_funding_ms=int(_num(t, "nextFundingTime")),
    )


# ---------------------------------------------------------------- OKX swap


def _okx_one(resp: Any, inst_id: str, what: str) -> dict[str, Any]:
    if resp.get("code") != "0":
        raise VenueError(f"okx {what}: code {resp.get('code')} {resp.get('msg')!r}")
    rows = [x for x in resp.get("data", []) if x.get("instId") == inst_id]
    if len(rows) != 1:
        raise VenueError(f"okx {what}: {inst_id} not in response")
    row: dict[str, Any] = rows[0]
    return row


def parse_okx(open_interest: Any, funding_rate: Any, mark_price: Any, inst_id: str) -> VenueQuote:
    oi = _okx_one(open_interest, inst_id, "open-interest")
    fr = _okx_one(funding_rate, inst_id, "funding-rate")
    mp = _okx_one(mark_price, inst_id, "mark-price")
    # fundingTime is the UPCOMING settlement and nextFundingTime the one after it
    # (deviations.md), so their difference is the interval.
    upcoming, after = int(_num(fr, "fundingTime")), int(_num(fr, "nextFundingTime"))
    return VenueQuote(
        mark_price=_positive(_num(mp, "markPx"), "markPx"),
        oi_base=_num(oi, "oiCcy"),  # `oi` is in contracts
        funding_rate=_num(fr, "fundingRate"),
        funding_interval_h=_positive((after - upcoming) / HOUR_MS, "OKX funding interval"),
        next_funding_ms=upcoming,
    )


# ---------------------------------------------------------------- Bitget USDT-M


def _bitget_one(resp: Any, symbol: str, what: str) -> dict[str, Any]:
    if resp.get("code") != "00000":
        raise VenueError(f"bitget {what}: code {resp.get('code')} {resp.get('msg')!r}")
    rows = [x for x in resp.get("data") or [] if x.get("symbol") == symbol]
    if len(rows) != 1:
        raise VenueError(f"bitget {what}: {symbol} not in response")
    row: dict[str, Any] = rows[0]
    return row


def parse_bitget(ticker: Any, funding: Any, symbol: str) -> VenueQuote:
    t = _bitget_one(ticker, symbol, "ticker")
    f = _bitget_one(funding, symbol, "current-fund-rate")
    return VenueQuote(
        mark_price=_positive(_num(t, "markPrice"), "markPrice"),
        oi_base=_num(t, "holdingAmount"),  # coin units (= /open-interest `size`)
        funding_rate=_num(f, "fundingRate"),  # the rate of the period now running
        funding_interval_h=_positive(_num(f, "fundingRateInterval"), "fundingRateInterval"),
        next_funding_ms=int(_num(f, "nextUpdate")),
    )


# ---------------------------------------------------------------- HTTP


class VenueHttp:
    """GET JSON with a per-call timeout and exactly one retry (spec §6.2). A 429/418 waits
    for Retry-After (capped) before the retry."""

    def __init__(self, client: httpx.AsyncClient, timeout_s: float = 10.0) -> None:
        self.client = client
        self.timeout_s = timeout_s

    async def get(self, url: str, params: dict[str, str] | None = None) -> Any:
        last = ""
        for attempt in (1, 2):
            try:
                resp = await self.client.get(url, params=params, timeout=self.timeout_s)
            except httpx.TransportError as exc:
                last = f"{type(exc).__name__}: {exc}"
                if attempt == 1:
                    await _sleep(1.0)
                continue
            if resp.status_code in (418, 429):
                last = f"HTTP {resp.status_code}"
                if attempt == 1:
                    await _sleep(_retry_after(resp))
                continue
            if resp.status_code >= 500:
                last = f"HTTP {resp.status_code}"
                if attempt == 1:
                    await _sleep(1.0)
                continue
            if resp.status_code != 200:
                raise VenueError(f"{url}: HTTP {resp.status_code}: {resp.text[:200]}")
            try:
                return resp.json()
            except ValueError as exc:
                raise VenueError(f"{url}: not JSON: {resp.text[:200]}") from exc
        raise VenueError(f"{url}: {last} (after retry)")


def _retry_after(resp: httpx.Response) -> float:
    try:
        wait = float(resp.headers.get("Retry-After", "5"))
    except ValueError:
        wait = 5.0
    return max(0.0, min(wait, RETRY_AFTER_CAP_S))


async def fetch_binance(http: VenueHttp, symbol: str, intervals: dict[str, float]) -> VenueQuote:
    p = {"symbol": symbol}
    pi, oi = await asyncio.gather(
        http.get(f"{BINANCE}/fapi/v1/premiumIndex", p),
        http.get(f"{BINANCE}/fapi/v1/openInterest", p),
    )
    return parse_binance(pi, oi, symbol, intervals)


async def fetch_binance_funding_info(http: VenueHttp) -> dict[str, float]:
    return parse_binance_funding_info(await http.get(f"{BINANCE}/fapi/v1/fundingInfo"))


async def fetch_bybit(http: VenueHttp, symbol: str) -> VenueQuote:
    data = await http.get(f"{BYBIT}/v5/market/tickers", {"category": "linear", "symbol": symbol})
    return parse_bybit(data, symbol)


async def fetch_okx(http: VenueHttp, inst_id: str) -> VenueQuote:
    oi, fr, mp = await asyncio.gather(
        http.get(f"{OKX}/api/v5/public/open-interest", {"instType": "SWAP", "instId": inst_id}),
        http.get(f"{OKX}/api/v5/public/funding-rate", {"instId": inst_id}),
        http.get(f"{OKX}/api/v5/public/mark-price", {"instType": "SWAP", "instId": inst_id}),
    )
    return parse_okx(oi, fr, mp, inst_id)


async def fetch_bitget(http: VenueHttp, symbol: str) -> VenueQuote:
    p = {"symbol": symbol, "productType": "USDT-FUTURES"}
    ticker, funding = await asyncio.gather(
        http.get(f"{BITGET}/api/v2/mix/market/ticker", p),
        http.get(f"{BITGET}/api/v2/mix/market/current-fund-rate", p),
    )
    return parse_bitget(ticker, funding, symbol)
