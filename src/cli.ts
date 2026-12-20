import { firstValueFrom, take } from 'rxjs';
import {
  EXCHANGE_INFOS,
  createCrossExchangeSpread$,
  createHyperliquidAccount$,
  createHyperliquidCandles$,
  createHyperliquidL2Book$,
  createHyperliquidMids$,
  createHyperliquidPerps$,
  createOrderBook$,
  isCandleInterval,
  isExchangeId,
  rollingMidStats,
} from './index.js';

const USAGE = `rxjs-crypto-market-streams CLI (zero API keys required)

Commands:
  exchanges                          List all 10 supported exchanges and SDKs
  spread [SYMBOL]                    Compare live BTC/ETH/SOL prices across all 10 exchanges
  book [EXCHANGE] [SYMBOL] [DEPTH]   Fetch a normalized order book (default: hyperliquid ETH 5)
  perps [COINS]                      Hyperliquid perp mark prices & funding APR (default: BTC,ETH,SOL,HYPE)
  candles [COIN] [INTERVAL] [LIMIT]  Hyperliquid OHLCV candles (default: BTC 1h 12)
  account <0xADDRESS>                Read-only Hyperliquid perp account summary
  stream-mids [COINS] [COUNT]        Stream live Hyperliquid WebSocket mids with rolling stats
  stream-book [COIN] [COUNT]         Stream live Hyperliquid L2 order book snapshots
`;

async function main(): Promise<void> {
  const [cmd = 'help', ...args] = process.argv.slice(2);

  switch (cmd) {
    case 'exchanges': {
      console.table(EXCHANGE_INFOS);
      return;
    }

    case 'spread': {
      const symbol = args[0] ?? 'BTC';
      const snap = await firstValueFrom(createCrossExchangeSpread$(symbol));
      console.table(
        snap.tickers.map((t) => ({
          exchange: t.exchange,
          market: t.market,
          bid: t.bestBid,
          ask: t.bestAsk,
          mid: t.midPrice,
          spreadBps: t.spreadBps,
          ms: t.latencyMs,
        })),
      );
      console.log(
        `Cross-exchange spread (${snap.symbol}): ${snap.crossExchangeSpreadBps ?? 'n/a'} bps (${snap.tickers.length}/10 exchanges, ${snap.errors.length} errors)`,
      );
      return;
    }

    case 'book': {
      const rawExchange = args[0] ?? 'hyperliquid';
      if (!isExchangeId(rawExchange)) {
        throw new Error(`Unknown exchange "${rawExchange}". Expected one of: ${EXCHANGE_INFOS.map((e) => e.id).join(', ')}`);
      }
      const symbol = args[1] ?? 'ETH';
      const depth = Number(args[2] ?? 5);
      const book = await firstValueFrom(createOrderBook$(rawExchange, symbol, depth));
      console.log(JSON.stringify(book, null, 2));
      return;
    }

    case 'perps': {
      const coins = (args[0] ?? 'BTC,ETH,SOL,HYPE').split(',');
      const perps = await firstValueFrom(createHyperliquidPerps$(coins));
      console.table(perps);
      return;
    }

    case 'candles': {
      const coin = args[0] ?? 'BTC';
      const interval = args[1] ?? '1h';
      if (!isCandleInterval(interval)) {
        throw new Error(`Invalid interval "${interval}"`);
      }
      const limit = Number(args[2] ?? 12);
      const candles = await firstValueFrom(createHyperliquidCandles$(coin, interval, limit));
      console.table(candles);
      return;
    }

    case 'account': {
      const address = args[0];
      if (!address) throw new Error('Usage: account <0xADDRESS>');
      const account = await firstValueFrom(createHyperliquidAccount$(address));
      console.log(JSON.stringify(account, null, 2));
      return;
    }

    case 'stream-mids': {
      const coins = (args[0] ?? 'BTC,ETH,SOL,HYPE').split(',');
      const count = Math.max(1, Number(args[1] ?? 8));
      await new Promise<void>((resolve, reject) => {
        createHyperliquidMids$(coins)
          .pipe(rollingMidStats(5), take(count))
          .subscribe({
            next: (stat) => {
              console.log(
                `[${stat.updatedAt}] ${stat.coin} mid=${stat.latest} mean=${stat.mean} change=${stat.changeBps}bps (n=${stat.samples})`,
              );
            },
            error: reject,
            complete: resolve,
          });
      });
      return;
    }

    case 'stream-book': {
      const coin = args[0] ?? 'BTC';
      const count = Math.max(1, Number(args[1] ?? 3));
      await new Promise<void>((resolve, reject) => {
        createHyperliquidL2Book$(coin, 5)
          .pipe(take(count))
          .subscribe({
            next: (book) => {
              const bid = book.bids[0]?.price ?? 'n/a';
              const ask = book.asks[0]?.price ?? 'n/a';
              console.log(
                `[${new Date(book.timestampMs).toISOString()}] ${book.market} bid=${bid} ask=${ask} spread=${book.spreadBps ?? 'n/a'}bps`,
              );
            },
            error: reject,
            complete: resolve,
          });
      });
      return;
    }

    default:
      console.log(USAGE);
  }
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
