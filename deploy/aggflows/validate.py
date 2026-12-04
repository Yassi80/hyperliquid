#!/usr/bin/env python3
"""Spec checks V1/V2 on the VM: aggr-server quote volume (vbuy + vsell) per closed bar
vs each venue's own klines. Standard library only (runs with the system python3).

  python3 /opt/aggflows/validate.py                 # V1+V2: last 3 closed 1h bars, +-3%
  python3 /opt/aggflows/validate.py --tf 1m --bars 20   # per minute, e.g. around a restart (V7)
  python3 /opt/aggflows/validate.py --tf 1m --bars 60 --end 2026-12-04T19:00  # a past window

V1: BINANCE_FUTURES:btcusdt vs /fapi/v1/klines quote volume (index 7),
    BYBIT:BTCUSDT vs /v5/market/kline turnover (index 6).
V2: OKEX:BTC-USDT-SWAP vs /api/v5/market/candles volCcyQuote (index 7): checks ctVal conversion.
Extra rows (ETH, ZEC, spot) are informational. A bar that ends less than 2 minutes ago is
skipped: aggr-server resamples every 60s, so it may still be missing its tail.
"""

from __future__ import annotations

import argparse
import calendar
import json
import time
import urllib.parse
import urllib.request

AGGR = "http://127.0.0.1:3000"
TOL = 3.0  # percent
TF_MS = {"1m": 60_000, "1h": 3_600_000}
# market -> (check, venue, venue symbol); check None = informational
MARKETS = {
    "BINANCE_FUTURES:btcusdt": ("V1", "binF", "BTCUSDT"),
    "BYBIT:BTCUSDT": ("V1", "bybit", "BTCUSDT"),
    "OKEX:BTC-USDT-SWAP": ("V2", "okx", "BTC-USDT-SWAP"),
    "BINANCE_FUTURES:ethusdt": (None, "binF", "ETHUSDT"),
    "BYBIT:ZECUSDT": (None, "bybit", "ZECUSDT"),
    "OKEX:ETH-USDT-SWAP": (None, "okx", "ETH-USDT-SWAP"),
    "BINANCE:btcusdt": (None, "binS", "BTCUSDT"),
}


def get(url: str, params: dict[str, object] | None = None) -> object:
    if params:
        url += "?" + urllib.parse.urlencode(params)
    # OKX answers 403 to urllib's default "Python-urllib/x.y" User-Agent.
    req = urllib.request.Request(url, headers={"User-Agent": "aggflows-validate/1.0"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def aggr_volumes(frm: int, to: int, tf: int) -> dict[tuple[str, int], float]:
    markets = urllib.parse.quote("+".join(MARKETS), safe=":+-")
    data = get(f"{AGGR}/historical/{frm}/{to}/{tf}/{markets}")
    assert isinstance(data, dict)
    cols = data.get("columns") or {}
    out: dict[tuple[str, int], float] = {}
    for r in data.get("results", []):
        if isinstance(r, dict):  # pending 10s bar: only appears for a recent `to`
            continue
        v = (r[cols["vbuy"]] or 0) + (r[cols["vsell"]] or 0)
        out[(r[cols["market"]], r[cols["time"]] * 1000)] = v
    return out


def venue_volumes(venue: str, sym: str, frm: int, to: int, tf: str) -> dict[int, float]:
    if venue in ("binF", "binS"):
        base = "https://fapi.binance.com/fapi/v1" if venue == "binF" else "https://api.binance.com/api/v3"
        k = get(f"{base}/klines", dict(symbol=sym, interval=tf, startTime=frm, endTime=to - 1))
        return {int(x[0]): float(x[7]) for x in k}  # type: ignore[union-attr]
    if venue == "bybit":
        interval = "60" if tf == "1h" else "1"
        k = get("https://api.bybit.com/v5/market/kline",
                dict(category="linear", symbol=sym, interval=interval, start=frm, end=to - 1))
        return {int(x[0]): float(x[6]) for x in k["result"]["list"]}  # type: ignore[index]
    bar = "1H" if tf == "1h" else "1m"
    k = get("https://www.okx.com/api/v5/market/history-candles",
            dict(instId=sym, bar=bar, after=to, before=frm - 1, limit=100))
    return {int(x[0]): float(x[7]) for x in k["data"]}  # type: ignore[index]


def fmt_t(ms: int, fmt: str) -> str:
    return time.strftime(fmt, time.gmtime(ms / 1000))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tf", choices=list(TF_MS), default="1h")
    ap.add_argument("--bars", type=int, default=3)
    ap.add_argument("--end", help="UTC end of the window, e.g. 2026-12-04T19:00 (default: now)")
    a = ap.parse_args()
    tf = TF_MS[a.tf]
    now = int(time.time() * 1000)
    if a.end:
        end = calendar.timegm(time.strptime(a.end, "%Y-%m-%dT%H:%M")) * 1000
        now = min(now, end + 120_000)
    to = (now - 120_000) // tf * tf  # last bar that closed >= 2 minutes ago
    frm = to - a.bars * tf
    agg = aggr_volumes(frm, to, tf)
    fmt = "%H:%M" if a.tf == "1m" else "%m-%d %H:%M"
    print(f"{a.tf} bars {time.strftime(fmt, time.gmtime(frm / 1000))} -> "
          f"{time.strftime(fmt, time.gmtime(to / 1000))} UTC, aggr vs venue quote volume (%)")
    failed = False
    long = a.bars > 12  # many bars: one line per bar (time, then each market) after the summary
    grid: dict[str, list[str]] = {}
    for market, (check, venue, sym) in MARKETS.items():
        ref = venue_volumes(venue, sym, frm, to, a.tf)
        cells, ta, tr, bad = [], 0.0, 0.0, False
        for t in range(frm, to, tf):
            v, r = agg.get((market, t)), ref.get(t)
            if v is None or not r:
                cells.append("   -- ")
                bad = True
                continue
            d = (v / r - 1) * 100
            ta, tr = ta + v, tr + r
            bad |= abs(d) > TOL
            cells.append(f"{d:+6.2f}")
        verdict = "info" if check is None else ("FAIL" if bad else "PASS")
        if check and bad:
            failed = True
        total = f"{(ta / tr - 1) * 100:+.2f}" if tr else "n/a"
        grid[market] = cells
        shown = "" if long else " ".join(cells) + " |"
        print(f"  {check or '  '} {verdict:4} {market:26} {shown} total {total}")
    if long:
        names = [f"{venue}:{sym[:9]}" for _, venue, sym in MARKETS.values()]
        print("\n  " + " " * len(fmt_t(frm, fmt)) + "".join(f"{n:>16}" for n in names))
        for i, t in enumerate(range(frm, to, tf)):
            print(f"  {fmt_t(t, fmt)}" + "".join(f"{grid[m][i]:>16}" for m in MARKETS))
    return 1 if failed and a.tf == "1h" else 0


if __name__ == "__main__":
    raise SystemExit(main())
