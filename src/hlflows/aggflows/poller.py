"""`hlflows aggpoller`: OI and funding from Binance, Bybit, OKX and Bitget perps, once a
minute (spec §6). Hyperliquid is not polled here: its OI and funding come from the recorder.

Each venue runs its own loop at its offset within the minute, so a slow or failing venue
never delays or blocks the others. Every (venue, asset) pair gets a row per poll minute:
ok = 1 when all of its calls succeeded, otherwise ok = 0 with every value NULL. Nothing is
carried forward from an earlier poll. Rows are keyed by the poll minute (UTC, ms).
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx

from hlflows import store
from hlflows.aggflows import normalize, venues
from hlflows.aggflows.venues import VenueError, VenueHttp, VenueQuote
from hlflows.config import AGG_POLL_VENUES, AggflowsConfig
from hlflows.timeutil import floor_ms, now_ms

log = logging.getLogger(__name__)
USER_AGENT = "hlflows-aggpoller/1.0"
# Binance's fundingInfo is config-like: keep using a stale copy for this many refresh
# periods; beyond that, Binance rows are ok = 0 (the interval would be a guess).
FUNDING_INFO_STALE_PERIODS = 3


@dataclass(frozen=True)
class Row:
    ts_ms: int
    venue: str
    asset: str
    symbol: str
    quote: VenueQuote | None  # None = a call failed: written as ok = 0, all values NULL

    def values(self) -> tuple[object, ...]:
        q = self.quote
        if q is None:
            return (self.ts_ms, self.venue, self.asset, self.symbol,
                    None, None, None, None, None, None, None, 0)  # fmt: skip
        return (
            self.ts_ms, self.venue, self.asset, self.symbol, q.mark_price, q.oi_base,
            normalize.oi_usd(q.oi_base, q.mark_price), q.funding_rate, q.funding_interval_h,
            normalize.funding_8h(q.funding_rate, q.funding_interval_h), q.next_funding_ms, 1,
        )  # fmt: skip


def write_rows(conn: sqlite3.Connection, rows: list[Row]) -> None:
    with store.transaction(conn):
        conn.executemany(
            """INSERT OR REPLACE INTO cex_oi_funding (ts_ms, venue, asset, symbol, mark_price,
                 oi_base, oi_usd, funding_rate, funding_interval_h, funding_8h,
                 next_funding_ms, ok)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [r.values() for r in rows],
        )


def write_stream_state(
    conn: sqlite3.Connection, venue: str, ts: int, rows: list[Row], errors: list[str]
) -> None:
    """Health for `hlflows status` (stream `cex:<venue>`); count = ok rows in the last poll."""
    n_ok = sum(r.quote is not None for r in rows)
    detail = f"{n_ok}/{len(rows)} ok" + (f"; {errors[0][:120]}" if errors else "")
    now = now_ms()
    with store.transaction(conn):
        conn.execute(
            """INSERT INTO stream_state (stream, last_msg_ts, last_ok_ts, count, detail,
                                         updated_ts)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT (stream) DO UPDATE SET last_msg_ts = excluded.last_msg_ts,
                 last_ok_ts = COALESCE(excluded.last_ok_ts, stream_state.last_ok_ts),
                 count = excluded.count, detail = excluded.detail,
                 updated_ts = excluded.updated_ts""",
            (f"cex:{venue}", ts, ts if n_ok == len(rows) else None, n_ok, detail, now),
        )


class AggPoller:
    def __init__(
        self, cfg: AggflowsConfig, conn: sqlite3.Connection, client: httpx.AsyncClient
    ) -> None:
        self.cfg = cfg
        self.conn = conn
        self.http = VenueHttp(client, cfg.poll_timeout_s)
        self._stop = asyncio.Event()
        self._binance_intervals: dict[str, float] | None = None
        self._binance_intervals_ts = 0  # ms; when the cached copy was fetched

    def request_stop(self) -> None:
        self._stop.set()

    def targets(self, venue: str) -> list[tuple[str, str]]:
        """(asset, venue symbol) pairs polled on `venue`."""
        return [(asset, a.oi_venues[venue]) for asset, a in self.cfg.assets.items()
                if venue in a.oi_venues]  # fmt: skip

    async def _binance_intervals_now(self, now: int) -> dict[str, float] | None:
        period_ms = int(self.cfg.binance_funding_info_s * 1000)
        if self._binance_intervals is None or now - self._binance_intervals_ts >= period_ms:
            try:
                self._binance_intervals = await venues.fetch_binance_funding_info(self.http)
                self._binance_intervals_ts = now
            except VenueError as exc:
                log.warning("binance fundingInfo: %s", exc)
        if (
            self._binance_intervals is None
            or now - self._binance_intervals_ts > FUNDING_INFO_STALE_PERIODS * period_ms
        ):
            return None  # fmt: skip
        return self._binance_intervals

    async def poll_venue(self, venue: str, ts: int) -> tuple[list[Row], list[str]]:
        """Poll every asset on `venue` concurrently; one row per asset, never raises."""
        targets = self.targets(venue)
        fetch: Callable[[str], Awaitable[VenueQuote]]
        errors: list[str] = []
        if venue == "binance":
            intervals = await self._binance_intervals_now(now_ms())
            if intervals is None:
                errors.append("binance fundingInfo unavailable: funding intervals unknown")
                return [Row(ts, venue, a, s, None) for a, s in targets], errors

            def fetch(s: str) -> Awaitable[VenueQuote]:
                return venues.fetch_binance(self.http, s, intervals)
        elif venue == "bybit":

            def fetch(s: str) -> Awaitable[VenueQuote]:
                return venues.fetch_bybit(self.http, s)
        elif venue == "okx":

            def fetch(s: str) -> Awaitable[VenueQuote]:
                return venues.fetch_okx(self.http, s)
        elif venue == "bitget":

            def fetch(s: str) -> Awaitable[VenueQuote]:
                return venues.fetch_bitget(self.http, s)
        else:
            raise ValueError(f"unknown venue {venue!r}")

        results = await asyncio.gather(*(fetch(s) for _, s in targets), return_exceptions=True)
        rows: list[Row] = []
        for (asset, symbol), res in zip(targets, results, strict=True):
            if isinstance(res, BaseException):
                if not isinstance(res, (VenueError, httpx.HTTPError)):
                    log.exception("%s %s: unexpected error", venue, symbol, exc_info=res)
                errors.append(f"{asset}: {res}")
                rows.append(Row(ts, venue, asset, symbol, None))
            else:
                rows.append(Row(ts, venue, asset, symbol, res))
        return rows, errors

    async def poll_once(self, venue: str, ts: int) -> list[Row]:
        rows, errors = await self.poll_venue(venue, ts)
        write_rows(self.conn, rows)
        write_stream_state(self.conn, venue, ts, rows, errors)
        for e in errors:
            log.warning("%s %s: %s", venue, time.strftime("%H:%M", time.gmtime(ts / 1000)), e)
        return rows

    def _next_run(self, venue: str, now: int) -> int:
        interval = int(self.cfg.poll_interval_s * 1000)
        offset = int(self.cfg.poll_offsets_s.get(venue, 0.0) * 1000)
        t = floor_ms(now, interval) + offset
        return t if t > now else t + interval

    async def _venue_loop(self, venue: str, until: int | None) -> None:
        interval = int(self.cfg.poll_interval_s * 1000)
        while not self._stop.is_set():
            t = self._next_run(venue, now_ms())
            if until is not None and t > until:
                return
            try:
                await asyncio.wait_for(self._stop.wait(), (t - now_ms()) / 1000)
                return  # stop requested
            except TimeoutError:
                pass
            ts = floor_ms(t, interval)
            try:
                await self.poll_once(venue, ts)
            except Exception:  # a DB error must not end the loop for good
                log.exception("%s: poll at %d failed", venue, ts)

    async def run(self, duration_s: float | None = None) -> None:
        until = None if duration_s is None else now_ms() + int(duration_s * 1000)
        log.info("aggpoller: %s every %gs", ", ".join(AGG_POLL_VENUES), self.cfg.poll_interval_s)
        await asyncio.gather(*(self._venue_loop(v, until) for v in AGG_POLL_VENUES))
        log.info("aggpoller: stopped")


def make_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(headers={"User-Agent": USER_AGENT}, follow_redirects=False)
