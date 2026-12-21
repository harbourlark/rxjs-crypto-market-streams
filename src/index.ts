export {
  ALL_EXCHANGES,
  VALID_CANDLE_INTERVALS,
  type BookLevel,
  type Candle,
  type CrossExchangeSpreadSnapshot,
  type ExchangeFailure,
  type ExchangeId,
  type ExchangeInfo,
  type ExchangeTicker,
  type HyperliquidAccount,
  type HyperliquidPerp,
  type HyperliquidPosition,
  type MidPriceUpdate,
  type NormalizedOrderBook,
  type RollingMidStats,
  type SpreadAlert,
} from './types.js';

export {
  EXCHANGE_INFOS,
  fetchHyperliquidAccount,
  fetchHyperliquidCandles,
  fetchHyperliquidPerps,
  fetchOrderBook,
  isCandleInterval,
  isExchangeId,
  normalizeBase,
  round,
} from './exchanges.js';

export {
  createCrossExchangeSpread$,
  createHyperliquidAccount$,
  createHyperliquidCandles$,
  createHyperliquidL2Book$,
  createHyperliquidMids$,
  createHyperliquidPerps$,
  createOrderBook$,
  type CrossExchangeOptions,
  type PollStreamOptions,
} from './streams.js';

export {
  distinctPrice,
  rollingMidStats,
  spreadAlerts,
} from './operators.js';

export {
  clearClientCache,
  getHyperliquidClient,
  getPublicClient,
  publicClientCacheSize,
  type PublicClientMap,
} from './clients.js';

export {
  ValidationError,
  validateAddress,
  validateCoins,
  validateCount,
  validateDepth,
  validateDurationMs,
  validateExchange,
  validateExchanges,
  validateInteger,
  validateInterval,
  validateLimit,
  validatePollMs,
  validateRetries,
  validateSymbol,
  validateTimeoutMs,
} from './validation.js';

export {
  computeOrderBookImbalance,
  summariseCrossExchangeSpread,
  rankHyperliquidFundingExtremes,
  mapOrderBookImbalance,
  mapCrossExchangeSpread,
  filterSpreadAboveBps,
  mapHyperliquidFundingExtremes,
  type CrossExchangeSpreadSummary,
  type FundingDirection,
  type HyperliquidFundingExtreme,
  type OrderBookImbalance,
  type OrderBookImbalanceOptions,
  type OrderBookImbalanceSide,
  type RankHyperliquidFundingOptions,
} from './analytics.js';
