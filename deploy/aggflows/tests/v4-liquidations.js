// V4 (aggrflows/spec.md 11): liquidation side, checked against aggr-server's own code.
//
// Feeds recorded liquidation messages (v4-fixtures/, captured live 2026-12-04; Bitget
// 2026-12-05) through the pinned connectors (binance_futures.js, bybit.js, bitget.js) and
// the InfluxDB storage's bar builder,
// then checks which bar field each one lands in:
//   Binance forceOrder  o.S = SELL (a long force-sold)      -> lsell -> liq_long_usd
//   Binance forceOrder  o.S = BUY  (a short force-bought)   -> lbuy  -> liq_short_usd
//   Bybit allLiquidation  S = Buy  (long position liquidated) -> lsell -> liq_long_usd
//   Bybit allLiquidation  S = Sell (short position liquidated) -> lbuy -> liq_short_usd
//   Bitget liquidation side = buy  (long position: price below the market) -> lsell
//   Bitget liquidation side = sell (short position: price above the market) -> lbuy
// (Bitget's side is the position's: every recorded "sell" was priced above that minute's
// candle high and every "buy" below its low, i.e. at the position's bankruptcy price.)
// The interface maps lsell -> liq_long_usd (tests/test_aggflows_interface.py).
//
// Run inside the aggr image (no network, no InfluxDB needed):
//   docker run --rm -v "$PWD/deploy/aggflows/tests:/t:ro" \
//     -v "$PWD/deploy/aggflows/aggr.config.json:/app/config.json:ro" \
//     aggflows-aggr:aed6102 node /t/v4-liquidations.js

const fs = require('fs')
const path = require('path')

process.chdir('/app')
const BinanceFutures = require('/app/src/exchanges/binance_futures.js')
const Bybit = require('/app/src/exchanges/bybit.js')
const Bitget = require('/app/src/exchanges/bitget.js')
const InfluxStorage = require('/app/src/storage/influx.js')

const FIXTURES = path.join(__dirname, 'v4-fixtures')
const cases = [
  // [connector, file prefix, venue side value, expected bar field]
  ['binance', 'binance_SELL', 'SELL', 'lsell'],
  ['binance', 'binance_BUY', 'BUY', 'lbuy'],
  ['bybit', 'bybit_Buy', 'Buy', 'lsell'],
  ['bybit', 'bybit_Sell', 'Sell', 'lbuy'],
  ['bitget', 'bitget_buy', 'buy', 'lsell'],
  ['bitget', 'bitget_sell', 'sell', 'lbuy']
]

function connector(kind) {
  const ex = kind === 'binance' ? new BinanceFutures() : kind === 'bybit' ? new Bybit() : new Bitget()
  ex.specs = ex.specs || {} // linear USDT contracts: size already in coin
  ex.types = new Proxy({}, { get: () => 'linear' })
  return ex
}

function liquidationsOf(kind, raw) {
  const ex = connector(kind)
  const out = []
  ex.on('liquidations', trades => out.push(...trades))
  ex.on('trades', () => {
    throw new Error('a liquidation message was emitted as a trade')
  })
  // Bitget only emits liquidations of pairs the websocket is subscribed to.
  const pairs = kind === 'bitget' ? JSON.parse(raw).data.map(d => d.symbol) : []
  ex.onMessage({ data: raw }, { id: 'v4', url: 'wss://test', _connected: pairs })
  return out
}

async function main() {
  let failures = 0
  let checked = 0
  for (const [kind, prefix, venueSide, field] of cases) {
    const files = fs.readdirSync(FIXTURES).filter(f => f.startsWith(prefix + '_'))
    if (!files.length) throw new Error(`no fixtures for ${prefix}`)
    for (const file of files) {
      const raw = fs.readFileSync(path.join(FIXTURES, file), 'utf8')
      const msg = JSON.parse(raw)
      const got = msg.o ? msg.o.S : kind === 'bitget' ? msg.data[0].side : msg.data[0].S
      if (got !== venueSide) throw new Error(`${file}: side ${got}, expected ${venueSide}`)

      const liqs = liquidationsOf(kind, raw)
      if (liqs.length !== 1 || !liqs[0].liquidation) {
        throw new Error(`${file}: expected one liquidation, got ${JSON.stringify(liqs)}`)
      }
      const liq = liqs[0]
      const storage = new InfluxStorage()
      // processTrades fills pendingBars synchronously, then updates price indexes, which
      // need a running server; that part's failure doesn't matter here.
      await storage.processTrades(liqs).catch(() => {})
      const market = `${liq.exchange}:${liq.pair}`
      const bars = Object.values(storage.pendingBars[market] || {})
      const notional = liq.price * liq.size
      const bar = bars[0] || {}
      const other = field === 'lsell' ? 'lbuy' : 'lsell'
      const ok =
        bars.length === 1 &&
        Math.abs(bar[field] - notional) < 1e-9 * Math.max(1, notional) &&
        bar[other] === 0 &&
        bar.vbuy === 0 &&
        bar.vsell === 0
      checked++
      if (!ok) failures++
      console.log(
        `${ok ? 'PASS' : 'FAIL'}  ${file.padEnd(20)} ${kind} side=${venueSide.padEnd(4)} ` +
          `-> ${market} ${field}=${(bar[field] || 0).toFixed(2)} ${other}=${bar[other]} ` +
          `(expected ${field} = ${notional.toFixed(2)})`
      )
    }
  }
  console.log(`V4: ${checked - failures}/${checked} passed`)
  process.exit(failures ? 1 : 0)
}

main().catch(err => {
  console.error('V4 ERROR', err)
  process.exit(2)
})
