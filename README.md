# rxjs-crypto-market-streams

[![npm version](https://img.shields.io/npm/v/rxjs-crypto-market-streams.svg)](https://www.npmjs.com/package/rxjs-crypto-market-streams)
[![TypeScript strict](https://img.shields.io/badge/TypeScript-strict-3178c6)](https://www.typescriptlang.org/)
[![RxJS 7](https://img.shields.io/badge/RxJS-7-b7178c)](https://rxjs.dev/)
[![Node >=20](https://img.shields.io/badge/node-%3E%3D20-339933)](https://nodejs.org/)
[![Exchanges](https://img.shields.io/badge/exchanges-10-orange)](#supported-exchanges-all-10-active-siebly-sdks)
[![API keys](https://img.shields.io/badge/API%20keys-not%20required-brightgreen)](#security)
[![Licence: MIT](https://img.shields.io/badge/licence-MIT-green)](./LICENSE)

Composable [RxJS](https://rxjs.dev/) v7 Observables and custom pipeable operators for real-time Hyperliquid WebSocket streams and 10 crypto exchanges in strict TypeScript, with zero API keys required for public market data.

Powered by the typed Node.js / TypeScript exchange SDKs from [Siebly](https://siebly.io/) ([siebly.com](https://siebly.com/) | [docs.siebly.com](https://docs.siebly.com/)).

## Features

- **Live Hyperliquid WebSocket Observables**: `createHyperliquidMids$` (`allMids`) and `createHyperliquidL2Book$` (`l2Book`) backed by `@siebly/hyperliquid-api` `WebsocketClient`, multicasted with `share()` and automatically closed when the last subscriber unsubscribes.
- **10-exchange concurrent fan-out**: `createCrossExchangeSpread$` fans out across all 10 active Siebly exchange SDKs with `forkJoin`, per-exchange `timeout`, `retry`, and graceful `catchError` isolation so one slow venue never blocks the snapshot.
- **Polling Observables with backpressure**: `createOrderBook$`, `createHyperliquidPerps$`, and `createHyperliquidCandles$` use `timer` + `exhaustMap` so slow HTTP calls never overlap.
- **Custom RxJS pipeable operators**:
  - `distinctPrice(minDeltaBps)`: filters out noisy mid ticks unless price moved by at least `minDeltaBps`.
  - `rollingMidStats(windowSize)`: maintains a per-coin sliding window (`scan`) emitting latest price, mean, min, max, and window change in basis points.
  - `spreadAlerts(thresholdBps)`: emits typed `SpreadAlert` events whenever cross-exchange spread crosses your threshold.
- **Zero-network analytics subpath**: `rxjs-crypto-market-streams/analytics` adds pure market analytics helpers (`computeOrderBookImbalance`, `summariseCrossExchangeSpread`, `rankHyperliquidFundingExtremes`) and composable RxJS pipeable operators (`mapOrderBookImbalance`, `mapCrossExchangeSpread`, `filterSpreadAboveBps`, `mapHyperliquidFundingExtremes`), also re-exported from the package root.
- **Offline unit checks included**: a `node:test` suite covers every analytics helper and operator without any network access, and runs in CI on Node 20 and 22.
- **Lazy Siebly client cache**: one public REST client per exchange, created on first use and reused by every request and polling stream (`getPublicClient`, `getHyperliquidClient`, `clearClientCache`, `publicClientCacheSize`).
- **Strict input validation**: every library function, Observable factory and CLI command validates symbols, coin lists, exchange lists, depth, intervals, limits and timings up front and throws a typed `ValidationError`. Lists are deduplicated with order preserved.
- **Hardened CLI**: `--flag value` and `--flag=value`, `--json`, `--exchanges`, `--timeout`, `-v`, `-h`, and exit code `2` for invalid input.
- **Strict TypeScript**: `strict: true`, `noUncheckedIndexedAccess: true`, zero `as unknown as` casts, zero hardcoded exchange URLs or raw `fetch` calls.

## Architecture

```text
                 rxjs-crypto-market-streams
 ┌────────────────────────────────────────────────────────────┐
 │ CLI (cli.ts)            Your app (import from package)     │
 │      │                          │                          │
 │      └────────── validation.ts (ValidationError) ──────────┤
 │                          │                                 │
 │  streams.ts  Observable factories                          │
 │   createOrderBook$  createCrossExchangeSpread$  ...        │
 │   defer -> timeout -> retry -> catchError                  │
 │   timer(0, ms) -> exhaustMap  (polling, no overlap)        │
 │   new Observable(WebsocketClient) -> share()  (live WS)    │
 │                          │                                 │
 │  operators.ts  distinctPrice  rollingMidStats  spreadAlerts│
 │  analytics.ts  pure helpers + operators (zero network)    │
 │                          │                                 │
 │  exchanges.ts  normalised books, perps, candles            │
 │                          │                                 │
 │  clients.ts  lazy cache: one public client per exchange    │
 └──────────────────────────┬─────────────────────────────────┘
                            │ transport, URLs, parsing handled by SDKs
   @siebly/hyperliquid-api  binance  bybit-api  okx-api  bitget-api
   kucoin-api  gateio-api  coinbase-api  @siebly/kraken-api  @siebly/htx-api
```

Stream pipeline for a live cross-exchange monitor:

```text
timer(0, 5000) ─► exhaustMap ─► forkJoin(10 x fetchOrderBook) ─► map(snapshot) ─► spreadAlerts(5) ─► subscriber
                                   │ per venue: timeout ─► retry ─► catchError (isolated failure)
```

## Supported Exchanges (All 10 Active Siebly SDKs)

- [x] Hyperliquid: `@siebly/hyperliquid-api`
- [x] Binance: `binance`
- [x] Bybit: `bybit-api`
- [x] OKX: `okx-api`
- [x] Bitget: `bitget-api`
- [x] KuCoin: `kucoin-api`
- [x] Gate.io: `gateio-api`
- [x] Coinbase: `coinbase-api`
- [x] Kraken: `@siebly/kraken-api`
- [x] HTX: `@siebly/htx-api`

| Exchange | SDK Package | GitHub Repo | Docs |
| --- | --- | --- | --- |
| Hyperliquid | `@siebly/hyperliquid-api` | [sieblyio/hyperliquid-api](https://github.com/sieblyio/hyperliquid-api) | [docs.siebly.com/hyperliquid/](https://docs.siebly.com/hyperliquid/) |
| Binance | `binance` | [sieblyio/binance](https://github.com/sieblyio/binance) | [docs.siebly.com/binance/](https://docs.siebly.com/binance/) |
| Bybit | `bybit-api` | [sieblyio/bybit-api](https://github.com/sieblyio/bybit-api) | [docs.siebly.com/bybit/](https://docs.siebly.com/bybit/) |
| OKX | `okx-api` | [sieblyio/okx-api](https://github.com/sieblyio/okx-api) | [docs.siebly.com/okx/](https://docs.siebly.com/okx/) |
| Bitget | `bitget-api` | [sieblyio/bitget-api](https://github.com/sieblyio/bitget-api) | [docs.siebly.com/bitget/](https://docs.siebly.com/bitget/) |
| KuCoin | `kucoin-api` | [sieblyio/kucoin-api](https://github.com/sieblyio/kucoin-api) | [docs.siebly.com/kucoin/](https://docs.siebly.com/kucoin/) |
| Gate.io | `gateio-api` | [sieblyio/gateio-api](https://github.com/sieblyio/gateio-api) | [docs.siebly.com/gateio/](https://docs.siebly.com/gateio/) |
| Coinbase | `coinbase-api` | [sieblyio/coinbase-api](https://github.com/sieblyio/coinbase-api) | [docs.siebly.com/coinbase/](https://docs.siebly.com/coinbase/) |
| Kraken | `@siebly/kraken-api` | [sieblyio/kraken-api](https://github.com/sieblyio/kraken-api) | [docs.siebly.com/kraken/](https://docs.siebly.com/kraken/) |
| HTX | `@siebly/htx-api` | [sieblyio/htx-api](https://github.com/sieblyio/htx-api) | [docs.siebly.com/htx/](https://docs.siebly.com/htx/) |

## Quick Start

Install from npm:

```bash
npm install rxjs-crypto-market-streams
```

```bash
git clone https://github.com/harbourlark/rxjs-crypto-market-streams.git
cd rxjs-crypto-market-streams
npm install
npm run build
```

Run the live mainnet smoke test (zero API keys required):

```bash
npm run smoke
```

Run the offline unit test suite (no network access):

```bash
npm test
```

## Usage Examples

### 1. Live Hyperliquid WebSocket mid prices with rolling stats

```ts
import { take } from 'rxjs';
import {
  createHyperliquidMids$,
  distinctPrice,
  rollingMidStats,
} from 'rxjs-crypto-market-streams';

const sub = createHyperliquidMids$(['BTC', 'ETH', 'SOL', 'HYPE'])
  .pipe(
    distinctPrice(0.5),
    rollingMidStats(10),
    take(20),
  )
  .subscribe({
    next: (stat) => {
      console.log(
        `${stat.coin} latest=${stat.latest} mean=${stat.mean} change=${stat.changeBps}bps`,
      );
    },
    complete: () => console.log('Stream closed cleanly'),
  });
```

### 2. Cross-exchange spread monitor with alerts across all 10 exchanges

```ts
import {
  createCrossExchangeSpread$,
  spreadAlerts,
} from 'rxjs-crypto-market-streams';

const sub = createCrossExchangeSpread$('BTC', { intervalMs: 5_000 })
  .pipe(spreadAlerts(5))
  .subscribe((alert) => {
    console.log(
      `[ALERT] ${alert.symbol} spread ${alert.spreadBps} bps: ${alert.lowExchange} (${alert.lowMid}) -> ${alert.highExchange} (${alert.highMid})`,
    );
  });

// Call sub.unsubscribe() to stop polling.
```

### 3. Live Hyperliquid L2 order book stream

```ts
import { take } from 'rxjs';
import { createHyperliquidL2Book$ } from 'rxjs-crypto-market-streams';

createHyperliquidL2Book$('ETH', 5)
  .pipe(take(5))
  .subscribe((book) => {
    console.log(book.market, book.bids[0], book.asks[0], book.spreadBps);
  });
```

### 4. Reusing the cached Siebly SDK clients

```ts
import { getHyperliquidClient, getPublicClient, publicClientCacheSize } from 'rxjs-crypto-market-streams';

const binance = getPublicClient('binance'); // typed as the binance MainClient
const ticker = await binance.get24hrChangeStatistics({ symbol: 'BTCUSDT' });

const hl = getHyperliquidClient(); // same instance the streams use
const mids = await hl.getAllMids();

console.log(ticker.lastPrice, mids.BTC, publicClientCacheSize());
```

### 5. Validation

```ts
import { ValidationError, createOrderBook$, validateExchanges } from 'rxjs-crypto-market-streams';

validateExchanges('binance,okx,BINANCE'); // ['binance', 'okx']

try {
  createOrderBook$('hyperliquid', 'BTC', 500);
} catch (err) {
  if (err instanceof ValidationError) console.error(err.message); // Invalid depth: 500 (expected an integer from 1 to 50)
}
```

### 6. Analytics subpath and RxJS analytics operators (v0.2.0)

The `rxjs-crypto-market-streams/analytics` entry point is zero-network: it only transforms the normalised objects the streams emit, so it is safe to use in tests, workers and browser bundles.

```ts
import { createCrossExchangeSpread$, createHyperliquidL2Book$, createHyperliquidPerps$ } from 'rxjs-crypto-market-streams';
import {
  computeOrderBookImbalance,
  filterSpreadAboveBps,
  mapCrossExchangeSpread,
  mapHyperliquidFundingExtremes,
  mapOrderBookImbalance,
} from 'rxjs-crypto-market-streams/analytics';

// Live Hyperliquid L2 book -> notional-weighted imbalance over the top 5 levels
createHyperliquidL2Book$('BTC', 10)
  .pipe(mapOrderBookImbalance({ levels: 5 }))
  .subscribe((imb) => {
    console.log(imb.market, 'imbalance', imb.imbalance, imb.dominantSide);
  });

// Cross-exchange snapshots -> keep spreads >= 5 bps -> summary
createCrossExchangeSpread$('ETH', { intervalMs: 5_000 })
  .pipe(filterSpreadAboveBps(5), mapCrossExchangeSpread())
  .subscribe((summary) => {
    console.log(summary.lowestMidExchange, '->', summary.highestMidExchange, summary.midSpreadBps, 'bps');
  });

// Hyperliquid perpetuals -> top 5 funding extremes by absolute funding rate
createHyperliquidPerps$(['BTC', 'ETH', 'SOL', 'HYPE'])
  .pipe(mapHyperliquidFundingExtremes({ limit: 5 }))
  .subscribe((ranked) => console.table(ranked));

// Pure helper, no Observable required
const imbalance = computeOrderBookImbalance({
  exchange: 'binance',
  market: 'BTCUSDT',
  symbol: 'BTC',
  bids: [{ price: 100, size: 3 }],
  asks: [{ price: 101, size: 1 }],
  spreadBps: null,
  topBidDepthUsd: 0,
  topAskDepthUsd: 0,
  latencyMs: 0,
  timestampMs: Date.now(),
});
console.log(imbalance.imbalance);
```

| Export | Kind | Input | Output |
| --- | --- | --- | --- |
| `computeOrderBookImbalance(book, options?)` | Pure helper | `NormalizedOrderBook` | `OrderBookImbalance` (notional-weighted, -1 to 1) |
| `summariseCrossExchangeSpread(snapshot)` | Pure helper | `CrossExchangeSpreadSnapshot` | `CrossExchangeSpreadSummary` |
| `rankHyperliquidFundingExtremes(perps, options?)` | Pure helper | `ReadonlyArray<HyperliquidPerp>` | `ReadonlyArray<HyperliquidFundingExtreme>` |
| `mapOrderBookImbalance(options?)` | Operator | `NormalizedOrderBook` | `OrderBookImbalance` |
| `mapCrossExchangeSpread()` | Operator | `CrossExchangeSpreadSnapshot` | `CrossExchangeSpreadSummary` |
| `filterSpreadAboveBps(minSpreadBps)` | Operator | `CrossExchangeSpreadSnapshot` | same, filtered |
| `mapHyperliquidFundingExtremes(options?)` | Operator | `ReadonlyArray<HyperliquidPerp>` | `ReadonlyArray<HyperliquidFundingExtreme>` |

Invalid analytics options throw the same typed `ValidationError` used elsewhere in the library.

### 7. CLI

Installed globally or via `npx`, the binary is `rxjs-crypto-market-streams`. From a clone:

```bash
npm start -- exchanges
npm start -- spread BTC
npm start -- book hyperliquid ETH 5
npm start -- perps BTC,ETH,SOL,HYPE
npm start -- candles BTC 1h 12
npm start -- stream-mids BTC,ETH 8
npm start -- stream-book BTC 3
npm start -- spread ETH --exchanges=hyperliquid,binance,okx --json
npm start -- stream-mids BTC,ETH 20 --timeout 15000
```

| Flag | Value | Description |
| --- | --- | --- |
| `--exchanges` | comma-separated list | Exchanges for `spread`; validated and deduplicated in order |
| `--timeout` | 100 to 300000 ms | Per-request timeout, or maximum duration for `stream-*` commands |
| `--json` | none | Machine-readable JSON output |
| `-v`, `--version` | none | Print the package version |
| `-h`, `--help` | none | Show usage |

Both `--flag value` and `--flag=value` work. Exit codes: `0` success, `1` runtime or network error, `2` invalid command, flag or value.

<a id="security"></a>

## API Key & Security Guidance

All streams in this repository use public, unauthenticated market-data endpoints and require no API keys. If you extend these streams with authenticated account or order endpoints from the underlying Siebly SDKs:

- Keep exchange API keys strictly server-side (never expose secrets in browser bundles or client apps).
- Always enable **strict IP whitelists** on every exchange API key.
- Grant **only the minimum permissions** required for your workload (for example, read-only for portfolio monitors, never withdrawal permissions for bots).
- On Hyperliquid, use a dedicated **API / agent wallet** rather than your main signing key.

## Links

- Hyperliquid TypeScript SDK docs: [https://docs.siebly.com/hyperliquid/](https://docs.siebly.com/hyperliquid/)
- Siebly SDK docs: [https://docs.siebly.com/](https://docs.siebly.com/)
- This repository: [github.com/harbourlark/rxjs-crypto-market-streams](https://github.com/harbourlark/rxjs-crypto-market-streams)
- Siebly SDKs on GitHub: [github.com/sieblyio](https://github.com/sieblyio)
- Siebly websites: [https://siebly.io/](https://siebly.io/) and [https://siebly.com/](https://siebly.com/)

See [SECURITY.md](./SECURITY.md), [CONTRIBUTING.md](./CONTRIBUTING.md) and [CHANGELOG.md](./CHANGELOG.md).

## Licence

MIT
