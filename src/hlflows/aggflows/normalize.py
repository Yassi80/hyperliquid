"""OI and funding normalisation (spec §6.3). Positive funding = longs pay shorts."""

from __future__ import annotations

from hlflows.funding import venue_rate_to_8h


def funding_8h(rate: float, interval_h: float) -> float:
    """A rate paid every `interval_h` hours, as its 8-hour equivalent."""
    return venue_rate_to_8h(rate, interval_h)


def funding_apr(rate: float, interval_h: float) -> float:
    """Simple (non-compounded) annual rate: rate x settlements per day x 365."""
    if interval_h <= 0:
        raise ValueError(f"funding interval must be positive, got {interval_h}")
    return rate * (24 / interval_h) * 365


def oi_usd(oi_base: float, mark_price: float) -> float:
    """USD open interest. Store the coin amount too: this moves with price alone."""
    return oi_base * mark_price
