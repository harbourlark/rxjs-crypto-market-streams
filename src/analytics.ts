import {
  filter,
  map,
  type MonoTypeOperatorFunction,
  type OperatorFunction,
} from 'rxjs';
import type {
  BookLevel,
  CrossExchangeSpreadSnapshot,
  ExchangeId,
  HyperliquidPerp,
  NormalizedOrderBook,
} from './types.js';
import { ValidationError } from './validation.js';

/**
 * Zero-network market analytics helpers and composable RxJS pipeable operators.
 *
 * Everything in this module is a pure function over the normalised types the
 * streams already emit, so it can be unit tested without any exchange call.
 * Import from the root package or from the 'rxjs-crypto-market-streams/analytics'
 * subpath.
 */

function roundTo(value: number, dp: number): number {
  const factor = 10 ** dp;
  return Math.round(value * factor) / factor;
}

function assertFiniteNumber(value: unknown, field: string): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new ValidationError(`Invalid ${field}: ${String(value)} (expected a finite number)`);
  }
  return value;
}

function assertPositiveInteger(value: unknown, field: string): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1) {
    throw new ValidationError(`Invalid ${field}: ${String(value)} (expected a positive integer)`);
  }
  return value;
}

function assertNonNegative(value: unknown, field: string): number {
  const n = assertFiniteNumber(value, field);
  if (n < 0) {
    throw new ValidationError(`Invalid ${field}: ${String(value)} (expected a non-negative number)`);
  }
  return n;
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

export type OrderBookImbalanceSide = 'bid' | 'ask' | 'balanced';

export interface OrderBookImbalanceOptions {
  /** Number of price levels per side to include. Defaults to every level in the book. */
  readonly levels?: number;
  /** Absolute imbalance below this value is reported as 'balanced'. Defaults to 0.05. */
  readonly balancedThreshold?: number;
}

export interface OrderBookImbalance {
  readonly exchange: ExchangeId;
  readonly market: string;
  readonly symbol: string;
  readonly levels: number;
  readonly bidSize: number;
  readonly askSize: number;
  readonly bidNotionalUsd: number;
  readonly askNotionalUsd: number;
  /** (bid notional - ask notional) / (bid notional + ask notional), from -1 to 1. */
  readonly imbalance: number;
  readonly dominantSide: OrderBookImbalanceSide;
  readonly timestampMs: number;
}

function sumLevels(levels: ReadonlyArray<BookLevel>): { size: number; notional: number } {
  let size = 0;
  let notional = 0;
  for (const level of levels) {
    if (!Number.isFinite(level.price) || !Number.isFinite(level.size) || level.size < 0) continue;
    size += level.size;
    notional += level.price * level.size;
  }
  return { size, notional };
}

/**
 * Notional-weighted order book imbalance for a normalised book.
 * Positive values mean more resting bid notional, negative values mean more ask notional.
 */
export function computeOrderBookImbalance(
  book: NormalizedOrderBook,
  options: OrderBookImbalanceOptions = {},
): OrderBookImbalance {
  const limit = options.levels === undefined ? Number.POSITIVE_INFINITY : assertPositiveInteger(options.levels, 'levels');
  const balancedThreshold =
    options.balancedThreshold === undefined ? 0.05 : assertNonNegative(options.balancedThreshold, 'balancedThreshold');
  if (balancedThreshold > 1) {
    throw new ValidationError(`Invalid balancedThreshold: ${balancedThreshold} (expected a value from 0 to 1)`);
  }

  const bids = Number.isFinite(limit) ? book.bids.slice(0, limit) : book.bids;
  const asks = Number.isFinite(limit) ? book.asks.slice(0, limit) : book.asks;
  const bid = sumLevels(bids);
  const ask = sumLevels(asks);
  const total = bid.notional + ask.notional;
  const imbalance = total > 0 ? (bid.notional - ask.notional) / total : 0;

  let dominantSide: OrderBookImbalanceSide = 'balanced';
  if (imbalance > balancedThreshold) dominantSide = 'bid';
  else if (imbalance < -balancedThreshold) dominantSide = 'ask';

  return {
    exchange: book.exchange,
    market: book.market,
    symbol: book.symbol,
    levels: Math.max(bids.length, asks.length),
    bidSize: roundTo(bid.size, 8),
    askSize: roundTo(ask.size, 8),
    bidNotionalUsd: roundTo(bid.notional, 2),
    askNotionalUsd: roundTo(ask.notional, 2),
    imbalance: roundTo(imbalance, 6),
    dominantSide,
    timestampMs: book.timestampMs,
  };
}

export interface CrossExchangeSpreadSummary {
  readonly symbol: string;
  readonly exchangesReporting: number;
  readonly exchangesFailed: ReadonlyArray<ExchangeId>;
  /** Exchange quoting the lowest mid price. */
  readonly lowestMidExchange: ExchangeId | null;
  readonly lowestMidPrice: number | null;
  /** Exchange quoting the highest mid price. */
  readonly highestMidExchange: ExchangeId | null;
  readonly highestMidPrice: number | null;
  /** Difference between the highest and lowest mid prices in basis points. */
  readonly midSpreadBps: number | null;
  /** Exchange with the highest best bid. */
  readonly highestBidExchange: ExchangeId | null;
  readonly highestBidPrice: number | null;
  /** Exchange with the lowest best ask. */
  readonly lowestAskExchange: ExchangeId | null;
  readonly lowestAskPrice: number | null;
  /** Highest best bid minus lowest best ask, in basis points of the lowest best ask (negative when books do not overlap). */
  readonly topOfBookGapBps: number | null;
  /** True when the highest best bid on one exchange is above the lowest best ask on another. */
  readonly booksCrossed: boolean;
  readonly meanVenueSpreadBps: number | null;
  readonly fetchedAt: string;
}

/**
 * Summarises a cross-exchange snapshot: mid-price dispersion, top-of-book gap
 * across exchanges, mean per-exchange spread, and which exchanges failed.
 */
export function summariseCrossExchangeSpread(
  snapshot: CrossExchangeSpreadSnapshot,
): CrossExchangeSpreadSummary {
  const tickers = snapshot.tickers.filter(
    (t) => Number.isFinite(t.midPrice) && Number.isFinite(t.bestBid) && Number.isFinite(t.bestAsk),
  );

  let lowestMid = tickers[0];
  let highestMid = tickers[0];
  let highestBid = tickers[0];
  let lowestAsk = tickers[0];
  let spreadSum = 0;
  for (const ticker of tickers) {
    if (lowestMid === undefined || ticker.midPrice < lowestMid.midPrice) lowestMid = ticker;
    if (highestMid === undefined || ticker.midPrice > highestMid.midPrice) highestMid = ticker;
    if (highestBid === undefined || ticker.bestBid > highestBid.bestBid) highestBid = ticker;
    if (lowestAsk === undefined || ticker.bestAsk < lowestAsk.bestAsk) lowestAsk = ticker;
    spreadSum += ticker.spreadBps;
  }

  const multi = tickers.length >= 2;
  const midSpreadBps =
    multi && lowestMid && highestMid && lowestMid.midPrice > 0
      ? roundTo(((highestMid.midPrice - lowestMid.midPrice) / lowestMid.midPrice) * 10_000, 3)
      : null;
  const topOfBookGapBps =
    multi && highestBid && lowestAsk && lowestAsk.bestAsk > 0
      ? roundTo(((highestBid.bestBid - lowestAsk.bestAsk) / lowestAsk.bestAsk) * 10_000, 3)
      : null;

  return {
    symbol: snapshot.symbol,
    exchangesReporting: tickers.length,
    exchangesFailed: snapshot.errors.map((e) => e.exchange),
    lowestMidExchange: lowestMid?.exchange ?? null,
    lowestMidPrice: lowestMid?.midPrice ?? null,
    highestMidExchange: highestMid?.exchange ?? null,
    highestMidPrice: highestMid?.midPrice ?? null,
    midSpreadBps,
    highestBidExchange: highestBid?.exchange ?? null,
    highestBidPrice: highestBid?.bestBid ?? null,
    lowestAskExchange: lowestAsk?.exchange ?? null,
    lowestAskPrice: lowestAsk?.bestAsk ?? null,
    topOfBookGapBps,
    booksCrossed: topOfBookGapBps !== null && topOfBookGapBps > 0,
    meanVenueSpreadBps: tickers.length > 0 ? roundTo(spreadSum / tickers.length, 3) : null,
    fetchedAt: snapshot.fetchedAt,
  };
}

export type FundingDirection = 'positive' | 'negative' | 'flat';

export interface RankHyperliquidFundingOptions {
  /** Maximum number of coins to return. Defaults to all coins. */
  readonly limit?: number;
  /** Ignore coins whose open interest in USD is below this value. Defaults to 0. */
  readonly minOpenInterestUsd?: number;
  /** Only keep coins whose funding points this way. Defaults to 'both'. */
  readonly direction?: 'both' | 'positive' | 'negative';
}

export interface HyperliquidFundingExtreme {
  readonly rank: number;
  readonly coin: string;
  readonly fundingRateHourly: number;
  readonly fundingAprPercent: number;
  readonly direction: FundingDirection;
  readonly markPrice: number;
  readonly openInterestUsd: number;
}

/**
 * Ranks Hyperliquid perpetuals by the absolute size of their funding rate
 * (largest magnitude first). Ties are broken by open interest, then coin name.
 */
export function rankHyperliquidFundingExtremes(
  perps: ReadonlyArray<HyperliquidPerp>,
  options: RankHyperliquidFundingOptions = {},
): ReadonlyArray<HyperliquidFundingExtreme> {
  const limit = options.limit === undefined ? Number.POSITIVE_INFINITY : assertPositiveInteger(options.limit, 'limit');
  const minOi =
    options.minOpenInterestUsd === undefined ? 0 : assertNonNegative(options.minOpenInterestUsd, 'minOpenInterestUsd');
  const direction = options.direction ?? 'both';
  if (direction !== 'both' && direction !== 'positive' && direction !== 'negative') {
    throw new ValidationError(`Invalid direction: ${String(direction)} (expected 'both', 'positive' or 'negative')`);
  }

  const eligible = perps.filter((p) => {
    if (!Number.isFinite(p.fundingRateHourly) || !Number.isFinite(p.openInterestUsd)) return false;
    if (p.openInterestUsd < minOi) return false;
    if (direction === 'positive' && p.fundingRateHourly <= 0) return false;
    if (direction === 'negative' && p.fundingRateHourly >= 0) return false;
    return true;
  });

  const sorted = [...eligible].sort((a, b) => {
    const diff = Math.abs(b.fundingRateHourly) - Math.abs(a.fundingRateHourly);
    if (diff !== 0) return diff;
    if (b.openInterestUsd !== a.openInterestUsd) return b.openInterestUsd - a.openInterestUsd;
    return a.coin.localeCompare(b.coin);
  });

  return sorted.slice(0, Number.isFinite(limit) ? limit : sorted.length).map((p, index) => ({
    rank: index + 1,
    coin: p.coin,
    fundingRateHourly: p.fundingRateHourly,
    fundingAprPercent: p.fundingAprPercent,
    direction: p.fundingRateHourly > 0 ? 'positive' : p.fundingRateHourly < 0 ? 'negative' : 'flat',
    markPrice: p.markPrice,
    openInterestUsd: p.openInterestUsd,
  }));
}

// ---------------------------------------------------------------------------
// Composable RxJS pipeable operators
// ---------------------------------------------------------------------------

/** Maps each emitted NormalizedOrderBook to its OrderBookImbalance. */
export function mapOrderBookImbalance(
  options: OrderBookImbalanceOptions = {},
): OperatorFunction<NormalizedOrderBook, OrderBookImbalance> {
  return map((book) => computeOrderBookImbalance(book, options));
}

/** Maps each emitted CrossExchangeSpreadSnapshot to its CrossExchangeSpreadSummary. */
export function mapCrossExchangeSpread(): OperatorFunction<
  CrossExchangeSpreadSnapshot,
  CrossExchangeSpreadSummary
> {
  return map((snapshot) => summariseCrossExchangeSpread(snapshot));
}

/**
 * Passes only cross-exchange snapshots whose crossExchangeSpreadBps is at or
 * above minSpreadBps. Snapshots with a null spread are dropped.
 */
export function filterSpreadAboveBps(
  minSpreadBps: number,
): MonoTypeOperatorFunction<CrossExchangeSpreadSnapshot> {
  const threshold = assertNonNegative(minSpreadBps, 'minSpreadBps');
  return filter(
    (snapshot) => snapshot.crossExchangeSpreadBps !== null && snapshot.crossExchangeSpreadBps >= threshold,
  );
}

/** Maps each emitted list of Hyperliquid perpetuals to ranked funding extremes. */
export function mapHyperliquidFundingExtremes(
  options: RankHyperliquidFundingOptions = {},
): OperatorFunction<ReadonlyArray<HyperliquidPerp>, ReadonlyArray<HyperliquidFundingExtreme>> {
  return map((perps) => rankHyperliquidFundingExtremes(perps, options));
}
