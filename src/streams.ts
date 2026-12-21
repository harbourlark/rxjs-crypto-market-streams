import {
  WebsocketClient,
  type CandleInterval,
  type DefaultLogger,
  type WebsocketMessageEvent,
} from '@siebly/hyperliquid-api';
import {
  Observable,
  catchError,
  defer,
  exhaustMap,
  forkJoin,
  map,
  of,
  retry,
  share,
  timeout,
  timer,
} from 'rxjs';
import {
  fetchHyperliquidAccount,
  fetchHyperliquidCandles,
  fetchHyperliquidPerps,
  fetchOrderBook,
  finalizeBook,
  round,
} from './exchanges.js';
import {
  validateAddress,
  validateCoins,
  validateDepth,
  validateExchange,
  validateExchanges,
  validateInterval,
  validateLimit,
  validatePollMs,
  validateRetries,
  validateSymbol,
  validateTimeoutMs,
} from './validation.js';
import {
  ALL_EXCHANGES,
  type Candle,
  type CrossExchangeSpreadSnapshot,
  type ExchangeFailure,
  type ExchangeId,
  type ExchangeTicker,
  type HyperliquidAccount,
  type HyperliquidPerp,
  type MidPriceUpdate,
  type NormalizedOrderBook,
} from './types.js';

const quietLogger: DefaultLogger = {
  trace: () => {},
  info: () => {},
  error: () => {},
};

function toErrorMessage(err: unknown): string {
  if (err instanceof Error) return err.message;
  return String(err);
}

interface ResolvedPollOptions {
  readonly intervalMs: number | undefined;
  readonly timeoutMs: number;
  readonly retries: number;
}

function resolvePollOptions(options: PollStreamOptions, minIntervalMs: number): ResolvedPollOptions {
  return {
    intervalMs:
      options.intervalMs === undefined
        ? undefined
        : Math.max(minIntervalMs, validatePollMs(options.intervalMs)),
    timeoutMs: options.timeoutMs === undefined ? 8_000 : validateTimeoutMs(options.timeoutMs),
    retries: options.retries === undefined ? 1 : validateRetries(options.retries),
  };
}

export interface PollStreamOptions {
  readonly intervalMs?: number;
  readonly timeoutMs?: number;
  readonly retries?: number;
}

export interface CrossExchangeOptions {
  readonly exchanges?: ReadonlyArray<ExchangeId>;
  readonly intervalMs?: number;
  readonly timeoutMs?: number;
  readonly retries?: number;
}

/**
 * Cold Observable that fetches a single normalized order book once, or polls
 * on an interval using exhaustMap so slow requests never overlap.
 */
export function createOrderBook$(
  exchange: ExchangeId,
  symbol: string,
  depth = 10,
  options: PollStreamOptions = {},
): Observable<NormalizedOrderBook> {
  const venue = validateExchange(exchange);
  const base = validateSymbol(symbol);
  const levels = validateDepth(depth);
  const { intervalMs, timeoutMs, retries } = resolvePollOptions(options, 500);

  const single$ = defer(() => fetchOrderBook(venue, base, levels)).pipe(
    timeout({ each: timeoutMs }),
    retry({ count: retries, delay: 300 }),
  );

  if (intervalMs === undefined) {
    return single$;
  }

  return timer(0, intervalMs).pipe(exhaustMap(() => single$));
}

type ExchangeOutcome =
  | { readonly ok: true; readonly exchange: ExchangeId; readonly book: NormalizedOrderBook }
  | { readonly ok: false; readonly exchange: ExchangeId; readonly message: string };

/**
 * Concurrent fan-out across all 10 active Siebly SDKs (or a custom subset)
 * using forkJoin with per-exchange timeout and graceful error isolation.
 * Pass `intervalMs` to turn it into a live polling spread stream.
 */
export function createCrossExchangeSpread$(
  rawSymbol: string,
  options: CrossExchangeOptions = {},
): Observable<CrossExchangeSpreadSnapshot> {
  const symbol = validateSymbol(rawSymbol);
  const exchanges =
    options.exchanges && options.exchanges.length > 0
      ? validateExchanges(options.exchanges)
      : ALL_EXCHANGES;
  const { intervalMs, timeoutMs, retries } = resolvePollOptions(options, 1_000);

  const snapshot$ = defer(() => {
    const requests = exchanges.map((exchange) =>
      defer(() => fetchOrderBook(exchange, symbol, 5)).pipe(
        timeout({ each: timeoutMs }),
        retry({ count: retries, delay: 250 }),
        map((book): ExchangeOutcome => ({ ok: true, exchange, book })),
        catchError((err: unknown): Observable<ExchangeOutcome> =>
          of({ ok: false, exchange, message: toErrorMessage(err) }),
        ),
      ),
    );

    return forkJoin(requests).pipe(
      map((outcomes): CrossExchangeSpreadSnapshot => {
        const tickers: ExchangeTicker[] = [];
        const errors: ExchangeFailure[] = [];

        for (const outcome of outcomes) {
          if (!outcome.ok) {
            errors.push({ exchange: outcome.exchange, message: outcome.message });
            continue;
          }
          const bestBid = outcome.book.bids[0]?.price;
          const bestAsk = outcome.book.asks[0]?.price;
          if (bestBid === undefined || bestAsk === undefined) {
            errors.push({
              exchange: outcome.exchange,
              message: `Empty order book for ${outcome.book.market}`,
            });
            continue;
          }
          tickers.push({
            exchange: outcome.exchange,
            market: outcome.book.market,
            symbol: outcome.book.symbol,
            bestBid,
            bestAsk,
            midPrice: round((bestBid + bestAsk) / 2, 6),
            spreadBps: outcome.book.spreadBps ?? 0,
            latencyMs: outcome.book.latencyMs,
          });
        }

        tickers.sort((a, b) => a.midPrice - b.midPrice);

        let bestBid: ExchangeTicker | null = null;
        let bestAsk: ExchangeTicker | null = null;
        for (const ticker of tickers) {
          if (!bestBid || ticker.bestBid > bestBid.bestBid) bestBid = ticker;
          if (!bestAsk || ticker.bestAsk < bestAsk.bestAsk) bestAsk = ticker;
        }

        const firstTicker = tickers[0];
        const lastTicker = tickers[tickers.length - 1];
        const crossExchangeSpreadBps =
          firstTicker && lastTicker && tickers.length >= 2 && firstTicker.midPrice > 0
            ? round(((lastTicker.midPrice - firstTicker.midPrice) / firstTicker.midPrice) * 10_000, 3)
            : null;

        return {
          symbol,
          tickers,
          errors,
          bestBidExchange: bestBid?.exchange ?? null,
          bestBidPrice: bestBid?.bestBid ?? null,
          bestAskExchange: bestAsk?.exchange ?? null,
          bestAskPrice: bestAsk?.bestAsk ?? null,
          crossExchangeSpreadBps,
          fetchedAt: new Date().toISOString(),
        };
      }),
    );
  });

  if (intervalMs === undefined) {
    return snapshot$;
  }

  return timer(0, intervalMs).pipe(exhaustMap(() => snapshot$));
}

/**
 * Live Hyperliquid perpetuals funding, mark/oracle price, open interest, and
 * 24h volume stream. Pass `intervalMs` to poll continuously.
 */
export function createHyperliquidPerps$(
  coins: ReadonlyArray<string> = ['BTC', 'ETH', 'SOL', 'HYPE'],
  options: PollStreamOptions = {},
): Observable<ReadonlyArray<HyperliquidPerp>> {
  const wanted = coins.length === 0 ? [] : validateCoins(coins);
  const { intervalMs, timeoutMs, retries } = resolvePollOptions(options, 1_000);

  const single$ = defer(() => fetchHyperliquidPerps(wanted)).pipe(
    timeout({ each: timeoutMs }),
    retry({ count: retries, delay: 300 }),
  );

  if (intervalMs === undefined) {
    return single$;
  }

  return timer(0, intervalMs).pipe(exhaustMap(() => single$));
}

/**
 * Hyperliquid OHLCV candlestick stream.
 */
export function createHyperliquidCandles$(
  coin: string,
  interval: CandleInterval = '1h',
  limit = 24,
  options: PollStreamOptions = {},
): Observable<ReadonlyArray<Candle>> {
  const base = validateSymbol(coin, 'coin');
  const barInterval = validateInterval(interval);
  const bars = validateLimit(limit);
  const { intervalMs, timeoutMs, retries } = resolvePollOptions(options, 2_000);

  const single$ = defer(() => fetchHyperliquidCandles(base, barInterval, bars)).pipe(
    timeout({ each: timeoutMs }),
    retry({ count: retries, delay: 300 }),
  );

  if (intervalMs === undefined) {
    return single$;
  }

  return timer(0, intervalMs).pipe(exhaustMap(() => single$));
}

/**
 * Read-only Hyperliquid perp account summary Observable. Validates the 0x EVM
 * address synchronously (throws ValidationError) before any network call.
 */
export function createHyperliquidAccount$(
  wallet: string,
  timeoutMs = 8_000,
): Observable<HyperliquidAccount> {
  const address = validateAddress(wallet);
  const each = validateTimeoutMs(timeoutMs);
  return defer(() => fetchHyperliquidAccount(address)).pipe(timeout({ each }));
}

/**
 * Real-time Hyperliquid WebSocket mid-price Observable backed by
 * `@siebly/hyperliquid-api` `WebsocketClient` (`allMids` channel).
 * Automatically shares one underlying WebSocket across concurrent subscribers
 * and closes the socket when the last subscriber unsubscribes.
 */
export function createHyperliquidMids$(
  coins: ReadonlyArray<string> = ['BTC', 'ETH', 'SOL', 'HYPE'],
): Observable<MidPriceUpdate> {
  const wanted = validateCoins(coins);

  return new Observable<MidPriceUpdate>((subscriber) => {
    const ws = new WebsocketClient({ connectionTimeout: 10_000 }, quietLogger);
    let closed = false;

    ws.on('message', (event: WebsocketMessageEvent) => {
      if (closed || event.channel !== 'allMids') return;
      const updatedAt = new Date().toISOString();
      for (const coin of wanted) {
        const mid = Number(event.data.mids[coin]);
        if (Number.isFinite(mid) && mid > 0) {
          subscriber.next({ coin, mid, updatedAt });
        }
      }
    });

    ws.on('exception', (err: unknown) => {
      if (!closed) {
        subscriber.error(err instanceof Error ? err : new Error(toErrorMessage(err)));
      }
    });

    void ws.subscribe({ type: 'allMids' }).catch((err: unknown) => {
      if (!closed) {
        subscriber.error(err instanceof Error ? err : new Error(toErrorMessage(err)));
      }
    });

    return () => {
      closed = true;
      ws.removeAllListeners();
      ws.closeAll();
    };
  }).pipe(share());
}

/**
 * Real-time Hyperliquid L2 order book Observable backed by
 * `@siebly/hyperliquid-api` `WebsocketClient` (`l2Book` channel).
 * Cleans up the socket automatically on unsubscribe.
 */
export function createHyperliquidL2Book$(
  rawCoin: string,
  rawDepth = 10,
): Observable<NormalizedOrderBook> {
  const coin = validateSymbol(rawCoin, 'coin');
  const depth = validateDepth(rawDepth, 20);

  return new Observable<NormalizedOrderBook>((subscriber) => {
    const ws = new WebsocketClient({ connectionTimeout: 10_000 }, quietLogger);
    let closed = false;

    ws.on('message', (event: WebsocketMessageEvent) => {
      if (closed || event.channel !== 'l2Book') return;
      const [rawBids, rawAsks] = event.data.levels;
      const started = performance.now();
      subscriber.next(
        finalizeBook(
          'hyperliquid',
          `${coin}-PERP`,
          coin,
          rawBids.slice(0, depth).map((l) => ({ price: Number(l.px), size: Number(l.sz) })),
          rawAsks.slice(0, depth).map((l) => ({ price: Number(l.px), size: Number(l.sz) })),
          started,
        ),
      );
    });

    ws.on('exception', (err: unknown) => {
      if (!closed) {
        subscriber.error(err instanceof Error ? err : new Error(toErrorMessage(err)));
      }
    });

    void ws.subscribe({ type: 'l2Book', coin }).catch((err: unknown) => {
      if (!closed) {
        subscriber.error(err instanceof Error ? err : new Error(toErrorMessage(err)));
      }
    });

    return () => {
      closed = true;
      ws.removeAllListeners();
      ws.closeAll();
    };
  }).pipe(share());
}
