import { firstValueFrom, take, timeout, toArray } from 'rxjs';
import {
  EXCHANGE_INFOS,
  createCrossExchangeSpread$,
  createHyperliquidAccount$,
  createHyperliquidCandles$,
  createHyperliquidL2Book$,
  createHyperliquidMids$,
  createHyperliquidPerps$,
  createOrderBook$,
  distinctPrice,
  rollingMidStats,
  spreadAlerts,
} from './index.js';

const HLP_VAULT = '0xdfc24b077bc1425ad1dea75bcb6f8158e10df303';

function assert(condition: boolean, message: string): asserts condition {
  if (!condition) {
    throw new Error(`Smoke assertion failed: ${message}`);
  }
}

async function run(): Promise<void> {
  console.log('1. Checking supported exchanges list...');
  assert(EXCHANGE_INFOS.length === 10, `Expected 10 exchanges, got ${EXCHANGE_INFOS.length}`);
  console.log(`   PASS: ${EXCHANGE_INFOS.length}/10 active exchanges configured`);

  console.log('2. Testing createCrossExchangeSpread$(BTC) across all 10 exchanges...');
  const spread = await firstValueFrom(createCrossExchangeSpread$('BTC'));
  assert(spread.tickers.length >= 8, `Expected at least 8 live exchanges, got ${spread.tickers.length}`);
  const low = spread.tickers[0];
  const high = spread.tickers[spread.tickers.length - 1];
  assert(low !== undefined && high !== undefined, 'Missing low/high ticker');
  console.log(
    `   PASS: ${spread.tickers.length}/10 ok, ${spread.errors.length} errors, low ${low.exchange} ${low.midPrice} -> high ${high.exchange} ${high.midPrice} (${spread.crossExchangeSpreadBps} bps)`,
  );

  console.log('3. Testing spreadAlerts(0) custom RxJS operator...');
  const alert = await firstValueFrom(
    createCrossExchangeSpread$('BTC', { exchanges: ['hyperliquid', 'binance'] }).pipe(
      spreadAlerts(0),
    ),
  );
  assert(alert.spreadBps >= 0, 'Expected non-negative spread alert');
  console.log(
    `   PASS: alert emitted for ${alert.symbol}: ${alert.lowExchange} (${alert.lowMid}) -> ${alert.highExchange} (${alert.highMid}) = ${alert.spreadBps} bps`,
  );

  console.log('4. Testing createOrderBook$(hyperliquid, ETH, 5)...');
  const book = await firstValueFrom(createOrderBook$('hyperliquid', 'ETH', 5));
  assert(book.bids.length === 5 && book.asks.length === 5, 'Expected 5 bids and 5 asks');
  console.log(
    `   PASS: ETH-PERP bid ${book.bids[0]?.price} / ask ${book.asks[0]?.price}, spread ${book.spreadBps} bps`,
  );

  console.log('5. Testing createHyperliquidPerps$([BTC, ETH, SOL, HYPE])...');
  const perps = await firstValueFrom(createHyperliquidPerps$(['BTC', 'ETH', 'SOL', 'HYPE']));
  assert(perps.length === 4, `Expected 4 perps, got ${perps.length}`);
  console.log(
    '   PASS:',
    perps.map((p) => `${p.coin} ${p.markPrice} (${p.fundingAprPercent}% APR)`).join(', '),
  );

  console.log('6. Testing createHyperliquidCandles$(BTC, 1h, 12)...');
  const candles = await firstValueFrom(createHyperliquidCandles$('BTC', '1h', 12));
  assert(candles.length === 12, `Expected 12 candles, got ${candles.length}`);
  console.log(`   PASS: 12 BTC 1h candles, latest close ${candles[candles.length - 1]?.close}`);

  console.log('7. Testing createHyperliquidAccount$ (read-only HLP vault + validation)...');
  const account = await firstValueFrom(createHyperliquidAccount$(HLP_VAULT));
  assert(account.accountValue > 0, 'Expected positive HLP vault account value');
  let rejectedInvalid = false;
  try {
    await firstValueFrom(createHyperliquidAccount$('not-an-address'));
  } catch {
    rejectedInvalid = true;
  }
  assert(rejectedInvalid, 'Expected invalid address to error');
  console.log(
    `   PASS: HLP account value $${account.accountValue.toLocaleString('en-US', { maximumFractionDigits: 2 })}, invalid address rejected`,
  );

  console.log('8. Testing live WebSocket createHyperliquidMids$ + distinctPrice + rollingMidStats...');
  const midStats = await firstValueFrom(
    createHyperliquidMids$(['BTC', 'ETH', 'SOL', 'HYPE']).pipe(
      distinctPrice(0),
      rollingMidStats(5),
      take(4),
      toArray(),
      timeout({ first: 25_000 }),
    ),
  );
  assert(midStats.length === 4, `Expected 4 rolling mid stats, got ${midStats.length}`);
  console.log(
    '   PASS:',
    midStats.map((s) => `${s.coin}=${s.latest} (mean ${s.mean}, n=${s.samples})`).join(' | '),
  );

  console.log('9. Testing live WebSocket createHyperliquidL2Book$(BTC, 5)...');
  const l2Books = await firstValueFrom(
    createHyperliquidL2Book$('BTC', 5).pipe(take(2), toArray(), timeout({ first: 25_000 })),
  );
  assert(l2Books.length === 2, `Expected 2 live L2 book snapshots, got ${l2Books.length}`);
  const lastBook = l2Books[l2Books.length - 1];
  console.log(
    `   PASS: 2 live L2 snapshots, latest BTC-PERP bid ${lastBook?.bids[0]?.price} / ask ${lastBook?.asks[0]?.price} (${lastBook?.spreadBps} bps)`,
  );

  console.log('\nALL 9 LIVE MAINNET SMOKE CHECKS PASSED.');
  process.exit(0);
}

run().catch((err: unknown) => {
  console.error('SMOKE FAILED:', err);
  process.exit(1);
});
