"""Validation checks that need both aggr-server and the recorder's database (spec 11).

V3: aggr-server's HYPERLIQUID:<coin> 1h delta_usd vs the existing recorder's taker split
(1m bars, buy_ntl - sell_ntl) over the same closed hours. Pass: correlation > 0.98 and the
summed delta within +-3%. Only hours the recorder covers completely (coverage stream
taker_1m) and aggr-server has settled are compared. If it fails, find the bug; don't
adjust the threshold.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from hlflows import coverage as cov
from hlflows.aggflows.aggr import SETTLE_MS
from hlflows.aggflows.interface import AggFlows
from hlflows.timeutil import HOUR_MS, floor_ms

V3_MIN_CORR = 0.98
V3_MAX_SUM_DIFF = 0.03


@dataclass(frozen=True)
class V3Hour:
    ts: int
    aggr_delta: float
    rec_delta: float
    aggr_volume: float
    rec_volume: float


@dataclass(frozen=True)
class V3Result:
    coin: str
    hours: list[V3Hour]
    skipped: int  # closed hours in range not compared (no aggr data or recorder gap)

    @property
    def corr(self) -> float | None:
        return pearson([h.aggr_delta for h in self.hours], [h.rec_delta for h in self.hours])

    @property
    def sum_diff(self) -> float | None:
        """(aggr - recorder) / |recorder| for the summed delta."""
        rec = sum(h.rec_delta for h in self.hours)
        return (sum(h.aggr_delta for h in self.hours) - rec) / abs(rec) if rec else None

    @property
    def volume_diff(self) -> float | None:
        rec = sum(h.rec_volume for h in self.hours)
        return (sum(h.aggr_volume for h in self.hours) - rec) / rec if rec else None

    @property
    def passed(self) -> bool:
        c, d = self.corr, self.sum_diff
        return c is not None and d is not None and c > V3_MIN_CORR and abs(d) <= V3_MAX_SUM_DIFF


def pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 3:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    return sxy / math.sqrt(sxx * syy) if sxx and syy else None


def v3(flows: AggFlows, coin: str, hours: int = 24, end_ms: int | None = None) -> V3Result:
    """Compare the `hours` closed hours before end_ms (default: the newest settled hour)."""
    now = flows._now()
    end = floor_ms(min(end_ms if end_ms is not None else now, now - SETTLE_MS), HOUR_MS)
    start = end - hours * HOUR_MS
    market = f"HYPERLIQUID:{coin}"
    aggr = {
        r["ts"]: r for r in flows.market_flows([market], HOUR_MS, start, end).iter_rows(named=True)
    }
    rec = {
        ts: (delta, volume)
        for ts, delta, volume in flows.conn.execute(
            """SELECT ts / ? * ?, SUM(buy_ntl - sell_ntl), SUM(buy_ntl + sell_ntl) FROM bars
               WHERE market = ? AND res = '1m' AND ts >= ? AND ts < ? AND buy_ntl IS NOT NULL
               GROUP BY ts / ?""",
            (HOUR_MS, HOUR_MS, coin, start, end, HOUR_MS),
        )
    }
    covered = cov.get_coverage(flows.conn, "taker_1m", coin, start, end)
    out, skipped = [], 0
    for ts in range(start, end, HOUR_MS):
        a, r = aggr.get(ts), rec.get(ts)
        if a is None or r is None or not cov.contains(covered, (ts, ts + HOUR_MS)):
            skipped += 1
            continue
        out.append(
            V3Hour(ts, a["buy_usd"] - a["sell_usd"], r[0], a["buy_usd"] + a["sell_usd"], r[1])
        )
    return V3Result(coin, out, skipped)
