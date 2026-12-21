import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { firstValueFrom, from, of, throwError, toArray } from 'rxjs';
import {
  computeOrderBookImbalance,
  filterSpreadAboveBps,
  mapCrossExchangeSpread,
  mapHyperliquidFundingExtremes,
  mapOrderBookImbalance,
  rankHyperliquidFundingExtremes,
  summariseCrossExchangeSpread,
} from '../src/analytics.js';
import * as root from '../src/index.js';
import {
  ValidationError,
  type BookLevel,
  type CrossExchangeSpreadSnapshot,
  type ExchangeId,
  type ExchangeTicker,
  type HyperliquidPerp,
  type NormalizedOrderBook,
} from '../src/index.js';

function book(
  exchange: ExchangeId,
  bids: ReadonlyArray<[number, number]>,
  asks: ReadonlyArray<[number, number]>,
): NormalizedOrderBook {
  const toLevels = (rows: ReadonlyArray<[number, number]>): BookLevel[] =>
    rows.map(([price, size]) => ({ price, size }));
  return {
    exchange,
    market: 'BTCUSDT',
    symbol: 'BTC',
    bids: toLevels(bids),
    asks: toLevels(asks),
    spreadBps: null,
    topBidDepthUsd: 0,
    topAskDepthUsd: 0,
    latencyMs: 0,
    timestampMs: 1_700_000_000_000,
  };
}

function ticker(exchange: ExchangeId, bestBid: number, bestAsk: number, spreadBps = 1): ExchangeTicker {
  return {
    exchange,
    market: exchange + '-BTC',
    symbol: 'BTC',
    bestBid,
    bestAsk,
    midPrice: (bestBid + bestAsk) / 2,
    spreadBps,
    latencyMs: 10,
  };
}

function snapshot(
  tickers: ReadonlyArray<ExchangeTicker>,
  spreadBps: number | null,
  errors: ReadonlyArray<ExchangeId> = [],
): CrossExchangeSpreadSnapshot {
  return {
    symbol: 'BTC',
    tickers,
    errors: errors.map((exchange) => ({ exchange, message: 'timeout' })),
    bestBidExchange: null,
    bestBidPrice: null,
    bestAskExchange: null,
    bestAskPrice: null,
    crossExchangeSpreadBps: spreadBps,
    fetchedAt: '2026-12-21T00:00:00.000Z',
  };
}

function perp(coin: string, fundingRateHourly: number, openInterestUsd: number): HyperliquidPerp {
  return {
    coin,
    markPrice: 100,
    oraclePrice: 100,
    fundingRateHourly,
    fundingAprPercent: fundingRateHourly * 24 * 365 * 100,
    openInterestUsd,
    dayVolumeUsd: 1_000_000,
  };
}

describe('module exports', () => {
  it('re-exports every analytics helper and operator from the root entry point', () => {
    for (const name of [
      'computeOrderBookImbalance',
      'summariseCrossExchangeSpread',
      'rankHyperliquidFundingExtremes',
      'mapOrderBookImbalance',
      'mapCrossExchangeSpread',
      'filterSpreadAboveBps',
      'mapHyperliquidFundingExtremes',
    ] as const) {
      assert.equal(typeof root[name], 'function', name + ' missing from root export');
    }
  });
});

describe('computeOrderBookImbalance', () => {
  it('reports a bid-heavy book with a positive imbalance', () => {
    const result = computeOrderBookImbalance(book('binance', [[100, 3]], [[101, 1]]));
    assert.equal(result.bidNotionalUsd, 300);
    assert.equal(result.askNotionalUsd, 101);
    assert.equal(result.imbalance, Math.round(((300 - 101) / 401) * 1e6) / 1e6);
    assert.equal(result.dominantSide, 'bid');
    assert.equal(result.exchange, 'binance');
    assert.equal(result.timestampMs, 1_700_000_000_000);
  });

  it('reports an ask-heavy book with a negative imbalance', () => {
    const result = computeOrderBookImbalance(book('okx', [[100, 1]], [[101, 3]]));
    assert.ok(result.imbalance < 0);
    assert.equal(result.dominantSide, 'ask');
  });

  it('reports a symmetric book as balanced', () => {
    const result = computeOrderBookImbalance(book('bybit', [[100, 2]], [[100, 2]]));
    assert.equal(result.imbalance, 0);
    assert.equal(result.dominantSide, 'balanced');
  });

  it('treats small imbalances inside the balanced threshold as balanced', () => {
    const result = computeOrderBookImbalance(book('kraken', [[100, 1.02]], [[100, 1]]), { balancedThreshold: 0.05 });
    assert.ok(Math.abs(result.imbalance) < 0.05);
    assert.equal(result.dominantSide, 'balanced');
  });

  it('limits the calculation to the requested number of levels', () => {
    const b = book('htx', [[100, 1], [99, 10]], [[101, 1], [102, 10]]);
    const top = computeOrderBookImbalance(b, { levels: 1 });
    assert.equal(top.levels, 1);
    assert.equal(top.bidSize, 1);
    assert.equal(top.askSize, 1);
    const all = computeOrderBookImbalance(b);
    assert.equal(all.levels, 2);
    assert.equal(all.bidSize, 11);
    assert.equal(all.askSize, 11);
  });

  it('returns zero imbalance for an empty book', () => {
    const result = computeOrderBookImbalance(book('kucoin', [], []));
    assert.equal(result.imbalance, 0);
    assert.equal(result.levels, 0);
    assert.equal(result.dominantSide, 'balanced');
  });

  it('ignores non-finite or negative level sizes', () => {
    const result = computeOrderBookImbalance(
      book('gateio', [[100, Number.NaN], [99, -5], [98, 2]], [[101, 1]]),
    );
    assert.equal(result.bidSize, 2);
    assert.equal(result.bidNotionalUsd, 196);
  });

  it('does not mutate the input book', () => {
    const b = book('coinbase', [[100, 1]], [[101, 1]]);
    const before = JSON.stringify(b);
    computeOrderBookImbalance(b, { levels: 1 });
    assert.equal(JSON.stringify(b), before);
  });

  it('rejects invalid options with ValidationError', () => {
    const b = book('bitget', [[100, 1]], [[101, 1]]);
    assert.throws(() => computeOrderBookImbalance(b, { levels: 0 }), ValidationError);
    assert.throws(() => computeOrderBookImbalance(b, { levels: 1.5 }), ValidationError);
    assert.throws(() => computeOrderBookImbalance(b, { balancedThreshold: -0.1 }), ValidationError);
    assert.throws(() => computeOrderBookImbalance(b, { balancedThreshold: 1.5 }), ValidationError);
    assert.throws(() => computeOrderBookImbalance(b, { balancedThreshold: Number.NaN }), ValidationError);
  });
});

describe('summariseCrossExchangeSpread', () => {
  it('identifies lowest and highest mid prices and the mid spread', () => {
    const s = summariseCrossExchangeSpread(
      snapshot([ticker('binance', 99.9, 100.1), ticker('hyperliquid', 100.4, 100.6), ticker('okx', 100.1, 100.3)], 5),
    );
    assert.equal(s.lowestMidExchange, 'binance');
    assert.equal(s.highestMidExchange, 'hyperliquid');
    assert.equal(s.lowestMidPrice, 100);
    assert.equal(s.highestMidPrice, 100.5);
    assert.equal(s.midSpreadBps, 50);
    assert.equal(s.exchangesReporting, 3);
    assert.equal(s.fetchedAt, '2026-12-21T00:00:00.000Z');
  });

  it('computes the top-of-book gap and detects crossed books', () => {
    const s = summariseCrossExchangeSpread(snapshot([ticker('kraken', 100.0, 100.2), ticker('coinbase', 100.3, 100.5)], 30));
    assert.equal(s.highestBidExchange, 'coinbase');
    assert.equal(s.highestBidPrice, 100.3);
    assert.equal(s.lowestAskExchange, 'kraken');
    assert.equal(s.lowestAskPrice, 100.2);
    assert.equal(s.topOfBookGapBps, Math.round(((100.3 - 100.2) / 100.2) * 10_000 * 1000) / 1000);
    assert.equal(s.booksCrossed, true);
  });

  it('reports a negative gap when books do not overlap', () => {
    const s = summariseCrossExchangeSpread(snapshot([ticker('binance', 99.9, 100.1), ticker('bybit', 100.0, 100.2)], 1));
    assert.ok(s.topOfBookGapBps !== null && s.topOfBookGapBps < 0);
    assert.equal(s.booksCrossed, false);
  });

  it('averages per-exchange spreads and lists failed exchanges', () => {
    const s = summariseCrossExchangeSpread(
      snapshot([ticker('binance', 99, 101, 2), ticker('htx', 99, 101, 4), ticker('bitget', 99, 101, 6)], 0, ['kucoin', 'gateio']),
    );
    assert.equal(s.meanVenueSpreadBps, 4);
    assert.deepEqual(s.exchangesFailed, ['kucoin', 'gateio']);
  });

  it('returns null spreads when fewer than two exchanges report', () => {
    const one = summariseCrossExchangeSpread(snapshot([ticker('binance', 99, 101)], null));
    assert.equal(one.exchangesReporting, 1);
    assert.equal(one.lowestMidExchange, 'binance');
    assert.equal(one.midSpreadBps, null);
    assert.equal(one.topOfBookGapBps, null);

    const none = summariseCrossExchangeSpread(snapshot([], null, ['binance']));
    assert.equal(none.exchangesReporting, 0);
    assert.equal(none.lowestMidExchange, null);
    assert.equal(none.meanVenueSpreadBps, null);
    assert.deepEqual(none.exchangesFailed, ['binance']);
  });

  it('skips tickers with non-finite prices', () => {
    const s = summariseCrossExchangeSpread(
      snapshot([ticker('binance', 99, 101), ticker('okx', Number.NaN, 101), ticker('bybit', 100, 102)], 1),
    );
    assert.equal(s.exchangesReporting, 2);
  });
});

describe('rankHyperliquidFundingExtremes', () => {
  const perps = [
    perp('BTC', 0.0000125, 5e9),
    perp('ETH', -0.00004, 2e9),
    perp('SOL', 0.00003, 1e9),
    perp('HYPE', 0, 5e8),
    perp('SMALL', -0.0002, 1e6),
  ];

  it('ranks by absolute funding rate, largest magnitude first', () => {
    const ranked = rankHyperliquidFundingExtremes(perps);
    assert.deepEqual(ranked.map((r) => r.coin), ['SMALL', 'ETH', 'SOL', 'BTC', 'HYPE']);
    assert.deepEqual(ranked.map((r) => r.rank), [1, 2, 3, 4, 5]);
    assert.deepEqual(ranked.map((r) => r.direction), ['negative', 'negative', 'positive', 'positive', 'flat']);
  });

  it('applies limit, minimum open interest and direction filters', () => {
    assert.deepEqual(rankHyperliquidFundingExtremes(perps, { limit: 2 }).map((r) => r.coin), ['SMALL', 'ETH']);
    assert.deepEqual(
      rankHyperliquidFundingExtremes(perps, { minOpenInterestUsd: 1e8 }).map((r) => r.coin),
      ['ETH', 'SOL', 'BTC', 'HYPE'],
    );
    assert.deepEqual(
      rankHyperliquidFundingExtremes(perps, { direction: 'positive' }).map((r) => r.coin),
      ['SOL', 'BTC'],
    );
    assert.deepEqual(
      rankHyperliquidFundingExtremes(perps, { direction: 'negative', limit: 1 }).map((r) => r.coin),
      ['SMALL'],
    );
  });

  it('breaks ties by open interest, then by coin name', () => {
    const ranked = rankHyperliquidFundingExtremes([
      perp('ZZZ', 0.0001, 1e8),
      perp('AAA', 0.0001, 1e8),
      perp('MMM', -0.0001, 5e8),
    ]);
    assert.deepEqual(ranked.map((r) => r.coin), ['MMM', 'AAA', 'ZZZ']);
  });

  it('returns an empty list for empty input and does not mutate it', () => {
    assert.deepEqual(rankHyperliquidFundingExtremes([]), []);
    const copy = [...perps];
    rankHyperliquidFundingExtremes(perps);
    assert.deepEqual(perps, copy);
  });

  it('skips entries with non-finite funding or open interest', () => {
    const ranked = rankHyperliquidFundingExtremes([perp('BAD', Number.NaN, 1e9), perp('BTC', 0.00001, 1e9)]);
    assert.deepEqual(ranked.map((r) => r.coin), ['BTC']);
  });

  it('rejects invalid options with ValidationError', () => {
    assert.throws(() => rankHyperliquidFundingExtremes(perps, { limit: 0 }), ValidationError);
    assert.throws(() => rankHyperliquidFundingExtremes(perps, { minOpenInterestUsd: -1 }), ValidationError);
  });
});

describe('RxJS pipeable operators', () => {
  it('mapOrderBookImbalance transforms every emitted book', async () => {
    const out = await firstValueFrom(
      from([book('binance', [[100, 3]], [[101, 1]]), book('okx', [[100, 1]], [[101, 3]])]).pipe(
        mapOrderBookImbalance(),
        toArray(),
      ),
    );
    assert.equal(out.length, 2);
    assert.equal(out[0]?.dominantSide, 'bid');
    assert.equal(out[1]?.dominantSide, 'ask');
  });

  it('mapOrderBookImbalance forwards option validation errors to the subscriber', async () => {
    await assert.rejects(
      firstValueFrom(of(book('binance', [[100, 1]], [[101, 1]])).pipe(mapOrderBookImbalance({ levels: 0 }))),
      ValidationError,
    );
  });

  it('mapCrossExchangeSpread summarises every emitted snapshot', async () => {
    const out = await firstValueFrom(
      from([
        snapshot([ticker('binance', 99.9, 100.1), ticker('hyperliquid', 100.4, 100.6)], 50),
        snapshot([ticker('okx', 100, 100)], null),
      ]).pipe(mapCrossExchangeSpread(), toArray()),
    );
    assert.equal(out[0]?.midSpreadBps, 50);
    assert.equal(out[0]?.highestMidExchange, 'hyperliquid');
    assert.equal(out[1]?.midSpreadBps, null);
  });

  it('filterSpreadAboveBps keeps snapshots at or above the threshold and drops null spreads', async () => {
    const out = await firstValueFrom(
      from([snapshot([], 1), snapshot([], 5), snapshot([], null), snapshot([], 4.999), snapshot([], 12)]).pipe(
        filterSpreadAboveBps(5),
        toArray(),
      ),
    );
    assert.deepEqual(out.map((s) => s.crossExchangeSpreadBps), [5, 12]);
  });

  it('filterSpreadAboveBps with threshold 0 keeps every non-null spread', async () => {
    const out = await firstValueFrom(
      from([snapshot([], 0), snapshot([], null)]).pipe(filterSpreadAboveBps(0), toArray()),
    );
    assert.equal(out.length, 1);
  });

  it('filterSpreadAboveBps rejects negative or non-finite thresholds', () => {
    assert.throws(() => filterSpreadAboveBps(-1), ValidationError);
    assert.throws(() => filterSpreadAboveBps(Number.POSITIVE_INFINITY), ValidationError);
  });

  it('mapHyperliquidFundingExtremes ranks every emitted perp list', async () => {
    const out = await firstValueFrom(
      of([perp('BTC', 0.00001, 1e9), perp('ETH', -0.00005, 1e9)]).pipe(
        mapHyperliquidFundingExtremes({ limit: 1 }),
        toArray(),
      ),
    );
    assert.deepEqual(out[0]?.map((r) => r.coin), ['ETH']);
  });

  it('operators compose and propagate upstream errors', async () => {
    const out = await firstValueFrom(
      from([
        snapshot([ticker('binance', 99.9, 100.1), ticker('okx', 100.4, 100.6)], 2),
        snapshot([ticker('binance', 99.9, 100.1), ticker('okx', 100.9, 101.1)], 9),
      ]).pipe(filterSpreadAboveBps(5), mapCrossExchangeSpread(), toArray()),
    );
    assert.equal(out.length, 1);
    assert.equal(out[0]?.midSpreadBps, 100);

    await assert.rejects(
      firstValueFrom(throwError(() => new Error('upstream')).pipe(mapCrossExchangeSpread())),
      /upstream/,
    );
  });

  it('operators complete without emitting for an empty source', async () => {
    const out = await firstValueFrom(from<NormalizedOrderBook[]>([]).pipe(mapOrderBookImbalance(), toArray()));
    assert.deepEqual(out, []);
  });
});
