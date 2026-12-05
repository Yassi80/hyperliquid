"""Cross-exchange flows (aggrflows/spec.md).

- poller: OI and funding from Binance, Bybit, OKX and Bitget perps into `cex_oi_funding`.
- (Phase 3) interface: the only code that reads aggr-server and the poller table.
"""
