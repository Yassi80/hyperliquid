"""aggr-server `/historical` client: per-market bars with an in-process TTL cache (spec 7.3).

Only `hlflows.aggflows` talks to aggr-server. Responses mix two row shapes
(docs/aggflows/deviations.md, "`/historical` mixes two row formats"):

* stored bars: arrays at the requested timeframe, read through the `columns` map, `time`
  in epoch **seconds**;
* pending bars (only when `to` is within 60 s of now): objects at aggr's 10 s base
  timeframe, `time` in **ms**. They are re-bucketed into the requested timeframe and summed
  with the stored bar of the same bucket.

A bar with liquidations but no trades has null volume/count fields; those count as 0.
The bar's `close` is the last trade price in it, or null when it had no trade.
`sbuy`/`ssell` (taker volume in coin units, our patch 0007) are null in bars stored before
that patch: they stay null unless some row of the bar has them.
"""

from __future__ import annotations

import time
import urllib.parse
from collections.abc import Callable, Sequence
from typing import Any

import httpx
import polars as pl

from hlflows.timeutil import DAY_MS, HOUR_MS, MINUTE_MS, floor_ms

# aggr-server resamples these from its 10 s base bars (spec 5.1), aligned to the epoch (UTC).
AGGR_TIMEFRAMES_MS = {
    "1m": MINUTE_MS,
    "5m": 5 * MINUTE_MS,
    "15m": 15 * MINUTE_MS,
    "1h": HOUR_MS,
    "4h": 4 * HOUR_MS,
    "1d": DAY_MS,
}
MAX_FETCH_LENGTH = 100_000  # aggr-server maxFetchLength: bars per request (per market)
RESAMPLE_INTERVAL_MS = 60_000  # aggr-server influxResampleInterval
# A bar is final once aggr-server has resampled past it twice (deviations.md).
SETTLE_MS = 2 * RESAMPLE_INTERVAL_MS
SUM_FIELDS = ("vbuy", "vsell", "cbuy", "csell", "lbuy", "lsell")
SIZE_FIELDS = ("sbuy", "ssell")  # coin units (patch 0007); null where not recorded
BAR_SCHEMA: dict[str, Any] = {
    "market": pl.String,
    "ts": pl.Int64,
    "close": pl.Float64,
    **{f: pl.Float64 for f in (*SUM_FIELDS, *SIZE_FIELDS)},
}
USER_AGENT = "hlflows-aggflows/1.0"


class AggrError(Exception):
    """aggr-server unreachable, or an error / malformed response."""


def empty_bars() -> pl.DataFrame:
    return pl.DataFrame(schema=BAR_SCHEMA)


def _field(row: Any, columns: dict[str, int], name: str) -> Any:
    if isinstance(row, dict):
        return row.get(name)
    i = columns.get(name)
    return None if i is None or i >= len(row) else row[i]


def parse_historical(data: Any, tf_ms: int) -> pl.DataFrame:
    """One row per (market, bar open) at `tf_ms`; columns as BAR_SCHEMA."""
    if not isinstance(data, dict) or not isinstance(data.get("results"), list):
        raise AggrError(f"unexpected /historical response: {str(data)[:200]}")
    columns: dict[str, int] = data.get("columns") or {}
    # (market, bar open) -> [time of close, close, *SUM_FIELDS, *SIZE_FIELDS]
    acc: dict[tuple[str, int], list[Any]] = {}
    n_sum = len(SUM_FIELDS)
    for row in data["results"]:
        if isinstance(row, dict):  # pending 10 s bar, time in ms
            t = int(row["time"])
        else:  # stored bar at tf_ms, time in s
            if "time" not in columns or "market" not in columns:
                raise AggrError(f"/historical columns lack time/market: {columns}")
            t = int(_field(row, columns, "time")) * 1000
        market = _field(row, columns, "market")
        if not isinstance(market, str):
            raise AggrError(f"/historical row without market: {str(row)[:200]}")
        bucket = floor_ms(t, tf_ms)
        a = acc.setdefault((market, bucket), [-1, None, *[0.0] * n_sum, *[None] * len(SIZE_FIELDS)])
        close = _field(row, columns, "close")
        if close is not None and t >= a[0]:
            a[0], a[1] = t, float(close)
        for i, name in enumerate(SUM_FIELDS):
            v = _field(row, columns, name)
            if v:
                a[2 + i] += float(v)
        for i, name in enumerate(SIZE_FIELDS):
            v = _field(row, columns, name)
            if v is not None:
                a[2 + n_sum + i] = (a[2 + n_sum + i] or 0.0) + float(v)
    rows = [(m, ts, a[1], *a[2:]) for (m, ts), a in acc.items()]
    return pl.DataFrame(rows, schema=BAR_SCHEMA, orient="row").sort("market", "ts")


class AggrClient:
    """Fetches per-market bars from aggr-server. Responses are cached for `cache_ttl_s`,
    keyed by (markets, timeframe, from, to) with from/to rounded out to the timeframe."""

    def __init__(
        self,
        base_url: str,
        timeout_s: float = 20.0,
        cache_ttl_s: float = 30.0,
        http: httpx.Client | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.cache_ttl_s = cache_ttl_s
        self._own_http = http is None
        self._http = http or httpx.Client(timeout=timeout_s, headers={"User-Agent": USER_AGENT})
        self._clock = clock
        self._cache: dict[tuple[tuple[str, ...], int, int, int], tuple[float, pl.DataFrame]] = {}
        self.requests = 0  # HTTP requests made (tests, logging)

    def close(self) -> None:
        if self._own_http:
            self._http.close()

    def __enter__(self) -> AggrClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _get(self, markets: Sequence[str], tf_ms: int, frm: int, to: int) -> Any:
        # Market ids can hold "/" (KRAKEN:XBT/USD): encode it; aggr-server decodes the path
        # segment and splits it on the literal "+".
        names = "+".join(urllib.parse.quote(m, safe=":") for m in markets)
        url = f"{self.base_url}/historical/{frm}/{to}/{tf_ms}/{names}"
        self.requests += 1
        try:
            resp = self._http.get(url)
        except httpx.HTTPError as exc:
            raise AggrError(f"aggr-server unreachable at {self.base_url}: {exc}") from exc
        if resp.status_code != 200:
            raise AggrError(f"aggr-server /historical {resp.status_code}: {resp.text[:200]}")
        try:
            return resp.json()
        except ValueError as exc:
            raise AggrError(
                f"aggr-server /historical returned non-JSON: {resp.text[:200]}"
            ) from exc

    def bars(self, markets: Sequence[str], tf_ms: int, start_ms: int, end_ms: int) -> pl.DataFrame:
        """Bars of `markets` at `tf_ms` opening in [floor(start), ceil(end)) (BAR_SCHEMA).

        Markets with no data in a bar have no row for it (nothing is filled in)."""
        if tf_ms not in AGGR_TIMEFRAMES_MS.values():
            raise ValueError(f"aggr-server has no {tf_ms} ms timeframe")
        names = tuple(sorted(set(markets)))
        frm = floor_ms(start_ms, tf_ms)
        to = -(-end_ms // tf_ms) * tf_ms
        if not names or to <= frm:
            return empty_bars()
        key = (names, tf_ms, frm, to)
        now = self._clock()
        hit = self._cache.get(key)
        if hit is not None and now - hit[0] < self.cache_ttl_s:
            return hit[1]
        step = MAX_FETCH_LENGTH * tf_ms
        frames = [
            parse_historical(self._get(names, tf_ms, a, min(a + step, to)), tf_ms)
            for a in range(frm, to, step)
        ]
        df = pl.concat(frames) if len(frames) > 1 else frames[0]
        df = df.filter((pl.col("ts") >= frm) & (pl.col("ts") < to))
        self._cache = {k: v for k, v in self._cache.items() if now - v[0] < self.cache_ttl_s}
        self._cache[key] = (now, df)
        return df
