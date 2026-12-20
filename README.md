# rxjs-crypto-market-streams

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
- **Strict TypeScript**: `strict: true`, `noUncheckedIndexedAccess: true`, zero `as unknown as` casts, zero hardcoded exchange URLs or raw `fetch` calls.

## Supported Exchanges (All 10 Active Siebly SDKs)

| Exchange | SDK Package | GitHub Repo | Docs |
| --- | --- | --- | --- |
| Hyperliquid | `@siebly/hyperliquid-api` | [sieblyio/hyperliquid-api](https://github.com/sieblyio/hyperliquid-api) | [docs.siebly.com/hyperliquid/](https://docs.siebly.com/hyperliquid/) |
| Binance | `binance` | [sieblyio/binance](https://github.com/sieblyio/binance) | [docs.siebly.com](https://docs.siebly.com/) |
| Bybit | `bybit-api` | [sieblyio/bybit-api](https://github.com/sieblyio/bybit-api) | [docs.siebly.com](https://docs.siebly.com/) |
| OKX | `okx-api` | [sieblyio/okx-api](https://github.com/sieblyio/okx-api) | [docs.siebly.com](https://docs.siebly.com/) |
| Bitget | `bitget-api` | [sieblyio/bitget-api](https://github.com/sieblyio/bitget-api) | [docs.siebly.com](https://docs.siebly.com/) |
| KuCoin | `kucoin-api` | [sieblyio/kucoin-api](https://github.com/sieblyio/kucoin-api) | [docs.siebly.com](https://docs.siebly.com/) |
| Gate.io | `gateio-api` | [sieblyio/gateio-api](https://github.com/sieblyio/gateio-api) | [docs.siebly.com](https://docs.siebly.com/) |
| Coinbase | `coinbase-api` | [sieblyio/coinbase-api](https://github.com/sieblyio/coinbase-api) | [docs.siebly.com](https://docs.siebly.com/) |
| Kraken | `@siebly/kraken-api` | [sieblyio/kraken-api](https://github.com/sieblyio/kraken-api) | [docs.siebly.com](https://docs.siebly.com/) |
| HTX | `@siebly/htx-api` | [sieblyio/htx-api](https://github.com/sieblyio/htx-api) | [docs.siebly.com](https://docs.siebly.com/) |

## Quick Start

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

### 4. CLI

```bash
npm start -- exchanges
npm start -- spread BTC
npm start -- book hyperliquid ETH 5
npm start -- perps BTC,ETH,SOL,HYPE
npm start -- candles BTC 1h 12
npm start -- stream-mids BTC,ETH 8
npm start -- stream-book BTC 3
```

## API Key & Security Guidance

All streams in this repository use public, unauthenticated market-data endpoints and require no API keys. If you extend these streams with authenticated account or order endpoints from the underlying Siebly SDKs:

- Keep exchange API keys strictly server-side (never expose secrets in browser bundles or client apps).
- Always enable **strict IP whitelists** on every exchange API key.
- Grant **only the minimum permissions** required for your workload (for example, read-only for portfolio monitors, never withdrawal permissions for bots).
- On Hyperliquid, use a dedicated **API / agent wallet** rather than your main signing key.

## Links

- Hyperliquid TypeScript SDK docs: [https://docs.siebly.com/hyperliquid/](https://docs.siebly.com/hyperliquid/)
- Siebly SDK docs: [https://docs.siebly.com/](https://docs.siebly.com/)
- Siebly websites: [https://siebly.io/](https://siebly.io/) and [https://siebly.com/](https://siebly.com/)

## Licence

MIT
