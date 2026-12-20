import { filter, map, pipe, scan, type MonoTypeOperatorFunction, type OperatorFunction } from 'rxjs';
import { round } from './exchanges.js';
import type {
  CrossExchangeSpreadSnapshot,
  MidPriceUpdate,
  RollingMidStats,
  SpreadAlert,
} from './types.js';

/**
 * Emits a mid-price update only when the coin's price has moved by at least
 * `minDeltaBps` basis points relative to the last emitted price for that coin.
 */
export function distinctPrice(minDeltaBps = 0.5): MonoTypeOperatorFunction<MidPriceUpdate> {
  return (source) => {
    const lastByCoin = new Map<string, number>();
    return source.pipe(
      filter((tick) => {
        const previous = lastByCoin.get(tick.coin);
        if (previous === undefined || previous <= 0) {
          lastByCoin.set(tick.coin, tick.mid);
          return true;
        }
        const deltaBps = Math.abs((tick.mid - previous) / previous) * 10_000;
        if (deltaBps >= minDeltaBps) {
          lastByCoin.set(tick.coin, tick.mid);
          return true;
        }
        return false;
      }),
    );
  };
}

interface CoinWindowState {
  readonly windows: ReadonlyMap<string, ReadonlyArray<number>>;
  readonly latest: RollingMidStats | null;
}

/**
 * Maintains a fixed-size sliding window per coin and emits rolling mean, min,
 * max, and percentage change in basis points on each incoming mid tick.
 */
export function rollingMidStats(
  windowSize = 10,
): OperatorFunction<MidPriceUpdate, RollingMidStats> {
  const safeSize = Math.max(1, Math.floor(windowSize));

  return pipe(
    scan<MidPriceUpdate, CoinWindowState>(
      (acc, tick) => {
        const nextWindows = new Map(acc.windows);
        const existing = nextWindows.get(tick.coin) ?? [];
        const updated = [...existing, tick.mid].slice(-safeSize);
        nextWindows.set(tick.coin, updated);

        const first = updated[0] ?? tick.mid;
        let sum = 0;
        let min = tick.mid;
        let max = tick.mid;
        for (const price of updated) {
          sum += price;
          if (price < min) min = price;
          if (price > max) max = price;
        }
        const mean = sum / updated.length;
        const changeBps = first > 0 ? ((tick.mid - first) / first) * 10_000 : 0;

        return {
          windows: nextWindows,
          latest: {
            coin: tick.coin,
            latest: tick.mid,
            mean: round(mean, 4),
            min,
            max,
            changeBps: round(changeBps, 3),
            samples: updated.length,
            updatedAt: tick.updatedAt,
          },
        };
      },
      { windows: new Map(), latest: null },
    ),
    filter((state): state is CoinWindowState & { readonly latest: RollingMidStats } => state.latest !== null),
    map((state) => state.latest),
  );
}

/**
 * Emits a structured SpreadAlert whenever a cross-exchange snapshot has a
 * spread at or above `thresholdBps`.
 */
export function spreadAlerts(
  thresholdBps: number,
): OperatorFunction<CrossExchangeSpreadSnapshot, SpreadAlert> {
  return pipe(
    map((snapshot): SpreadAlert | null => {
      if (
        snapshot.crossExchangeSpreadBps === null ||
        snapshot.crossExchangeSpreadBps < thresholdBps ||
        snapshot.tickers.length < 2
      ) {
        return null;
      }
      const low = snapshot.tickers[0];
      const high = snapshot.tickers[snapshot.tickers.length - 1];
      if (!low || !high) return null;
      return {
        symbol: snapshot.symbol,
        spreadBps: snapshot.crossExchangeSpreadBps,
        thresholdBps,
        lowExchange: low.exchange,
        lowMid: low.midPrice,
        highExchange: high.exchange,
        highMid: high.midPrice,
        fetchedAt: snapshot.fetchedAt,
      };
    }),
    filter((alert): alert is SpreadAlert => alert !== null),
  );
}
