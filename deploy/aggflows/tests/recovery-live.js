// Trade recovery after a reconnect, checked against the venues' own candles (live network).
//
// aggr-server refills a websocket blackout from each venue's REST trade history. Patches
// 0003/0004 (deploy/aggflows/patches/) make OKX and Binance page that history by trade id:
// paging by timestamp skipped every fill of a page's last millisecond beyond the page limit
// (measured 2026-12-04: OKX BTC-USDT-SWAP -14..-22%, ETH -24%, Binance futures BTC -1..-3%
// of a recovered minute's volume). This runs each connector's getMissingTrades over closed
// minutes and compares the recovered quote volume with the 1m candles; it also forces one
// HTTP 429 on Binance futures and on Bitget to check the recovery waits and resumes. Kraken
// spot (added 2026-12-06) is checked unpatched; Bitget recovery is patch 0006.
//
// Run inside the aggr image (needs network; ~2 minutes):
//   docker run --rm -v "$PWD/deploy/aggflows/tests:/t:ro" \
//     -v "$PWD/deploy/aggflows/aggr.config.json:/app/config.json:ro" \
//     aggflows-aggr:aed6102 node /t/recovery-live.js
// On the VM: sudo docker run --rm -v /opt/aggflows/tests:/t:ro ... (same image name).

process.chdir('/app')
const axios = require(require.resolve('axios', { paths: ['/app/src/exchanges'] }))
const config = require('/app/src/config')
config.recoveryRequestDelay = 100

const TOL = 1e-6 // recovered volume must equal the candles (relative)
const MINUTE = 60000

async function okxCandles(inst, from, to) {
  const url = `https://www.okx.com/api/v5/market/history-candles?instId=${inst}&bar=1m&after=${to}&before=${from - 1}`
  const rows = (await axios.get(url)).data.data
  return rows.filter(c => +c[0] >= from && +c[0] < to).reduce((a, c) => a + +c[7], 0)
}

async function binanceCandles(kind, sym, from, to) {
  const base = kind === 'spot' ? 'https://api.binance.com/api/v3' : 'https://fapi.binance.com/fapi/v1'
  const rows = (await axios.get(`${base}/klines?symbol=${sym}&interval=1m&startTime=${from}&endTime=${to - 1}`)).data
  return rows.reduce((a, k) => a + +k[7], 0)
}

async function krakenCandles(pair, from, to) {
  const url = `https://api.kraken.com/0/public/OHLC?pair=${pair}&interval=1&since=${from / 1000 - 1}`
  const res = (await axios.get(url)).data.result
  const rows = Object.entries(res).find(([k]) => k !== 'last')[1]
  // quote volume = vwap x volume; Kraken rounds vwap to the price tick (~1e-6 relative)
  return rows.filter(c => c[0] * 1000 >= from && c[0] * 1000 < to).reduce((a, c) => a + c[5] * c[6], 0)
}

async function kraken(pair, minutes) {
  const Kraken = require('/app/src/exchanges/kraken.js')
  const ex = new Kraken()
  ex.specs = {}
  const to = Math.floor(Date.now() / MINUTE - 2) * MINUTE
  const from = to - minutes * MINUTE
  return [await recover(ex, pair, from, to), await krakenCandles(pair.replace('/', ''), from, to)]
}

async function bitgetCandles(kind, sym, from, to) {
  const url =
    kind === 'spot'
      ? `https://api.bitget.com/api/v2/spot/market/candles?symbol=${sym}&granularity=1min&startTime=${from}&endTime=${to - 1}`
      : `https://api.bitget.com/api/v2/mix/market/candles?symbol=${sym}&productType=USDT-FUTURES&granularity=1m&startTime=${from}&endTime=${to - 1}`
  const rows = (await axios.get(url)).data.data
  return rows.filter(c => +c[0] >= from && +c[0] < to).reduce((a, c) => a + +c[6], 0)
}

async function bitget(kind, sym, minutes, force429 = false) {
  const Bitget = require('/app/src/exchanges/bitget.js')
  const ex = new Bitget()
  const pair = kind === 'spot' ? `${sym}-SPOT` : sym
  ex.types = { [pair]: kind === 'spot' ? 'spot' : 'usdt-futures' }
  const real = axios.get
  let served = 0
  if (force429) {
    axios.get = (url, ...a) => {
      if (url.includes('fills-history') && !served++) {
        const err = new Error('Request failed with status code 429')
        err.response = { status: 429, headers: {} }
        return Promise.reject(err)
      }
      return real.call(axios, url, ...a)
    }
  }
  const to = Math.floor(Date.now() / MINUTE - 2) * MINUTE
  const from = to - minutes * MINUTE
  try {
    return [await recover(ex, pair, from, to), await bitgetCandles(kind, sym, from, to)]
  } finally {
    axios.get = real
  }
}

async function recover(ex, pair, from, to) {
  let vol = 0
  ex.on('trades', trades => {
    for (const t of trades) vol += t.price * t.size
  })
  const log = console.log
  console.log = () => {}
  try {
    // from - 1: the recovery keeps trades with from < ts < to
    await ex.getMissingTrades({ pair, from: from - 1, to })
  } finally {
    console.log = log
  }
  return vol
}

async function okx(inst, minutes) {
  const Okex = require('/app/src/exchanges/okex.js')
  const ex = new Okex()
  const spec = (await axios.get(`https://www.okx.com/api/v5/public/instruments?instType=SWAP&instId=${inst}`)).data.data[0]
  ex.specs = { [inst]: +spec.ctVal }
  ex.inversed = {}
  ex.types = { [inst]: 'SWAP' }
  ex.fetchAllLiquidationOrders = async () => []
  const to = Math.floor(Date.now() / MINUTE - 2) * MINUTE
  const from = to - minutes * MINUTE
  return [await recover(ex, inst, from, to), await okxCandles(inst, from, to)]
}

async function binance(kind, sym, minutes, force429 = false) {
  const Ex = require(kind === 'spot' ? '/app/src/exchanges/binance.js' : '/app/src/exchanges/binance_futures.js')
  const ex = new Ex()
  ex.specs = {}
  ex.dapi = {}
  ex.types = new Proxy({}, { get: () => 'linear' })
  const real = axios.get
  let served = 0
  if (force429) {
    axios.get = (url, ...a) => {
      if (url.includes('aggTrades') && !served++) {
        const err = new Error('Request failed with status code 429')
        err.response = { status: 429, headers: { 'retry-after': '1' } }
        return Promise.reject(err)
      }
      return real.call(axios, url, ...a)
    }
  }
  const to = Math.floor(Date.now() / MINUTE - 2) * MINUTE
  const from = to - minutes * MINUTE
  try {
    return [await recover(ex, sym.toLowerCase(), from, to), await binanceCandles(kind, sym, from, to)]
  } finally {
    axios.get = real
  }
}

async function main() {
  const cases = [
    ['OKX BTC-USDT-SWAP, 1 min', () => okx('BTC-USDT-SWAP', 1)],
    ['OKX ETH-USDT-SWAP, 1 min', () => okx('ETH-USDT-SWAP', 1)],
    ['Binance futures BTCUSDT, 3 min', () => binance('futures', 'BTCUSDT', 3)],
    ['Binance spot BTCUSDT, 3 min', () => binance('spot', 'BTCUSDT', 3)],
    ['Binance futures BTCUSDT, 1 min, one 429', () => binance('futures', 'BTCUSDT', 1, true)],
    ['Binance futures BTCUSDC, 1 min', () => binance('futures', 'BTCUSDC', 1)],
    ['Kraken spot XBT/USD, 3 min', () => kraken('XBT/USD', 3), 1e-4],
    ['Bitget perp BTCUSDT, 3 min', () => bitget('perp', 'BTCUSDT', 3)],
    ['Bitget spot BTCUSDT, 5 min', () => bitget('spot', 'BTCUSDT', 5)],
    ['Bitget perp HYPEUSDT, 1 min, one 429', () => bitget('perp', 'HYPEUSDT', 1, true)],
  ]
  let failures = 0
  for (const [name, run, tol = TOL] of cases) {
    const [got, ref] = await run()
    const d = ref ? got / ref - 1 : NaN
    const ok = Math.abs(d) < tol
    failures += ok ? 0 : 1
    console.log(`${ok ? 'PASS' : 'FAIL'}  ${name.padEnd(40)} recovered vs candles ${(d * 100).toFixed(4)}%`)
  }
  console.log(`recovery: ${cases.length - failures}/${cases.length} passed`)
  process.exit(failures ? 1 : 0)
}

main().catch(err => {
  console.error('RECOVERY CHECK ERROR', err)
  process.exit(2)
})
