import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { firstValueFrom, take, timeout, toArray } from 'rxjs';
import {
  ALL_EXCHANGES,
  EXCHANGE_INFOS,
  ValidationError,
  clearClientCache,
  createCrossExchangeSpread$,
  createHyperliquidAccount$,
  createHyperliquidCandles$,
  createHyperliquidL2Book$,
  createHyperliquidMids$,
  createHyperliquidPerps$,
  createOrderBook$,
  distinctPrice,
  fetchOrderBook,
  getHyperliquidClient,
  getPublicClient,
  publicClientCacheSize,
  rollingMidStats,
  spreadAlerts,
  validateCoins,
  validateExchanges,
  type ExchangeId,
} from './index.js';

const HLP_VAULT = '0xdfc24b077bc1425ad1dea75bcb6f8158e10df303';
const CLI_PATH = fileURLToPath(new URL('./cli.js', import.meta.url));
let passed = 0;

function assert(condition: boolean, message: string): asserts condition {
  if (!condition) {
    throw new Error(`Smoke assertion failed: ${message}`);
  }
}

function pass(message: string): void {
  passed += 1;
  console.log(`   PASS: ${message}`);
}

function expectValidationError(label: string, fn: () => unknown): void {
  try {
    fn();
  } catch (err) {
    assert(err instanceof ValidationError, `${label} threw a non-ValidationError: ${String(err)}`);
    return;
  }
  throw new Error(`Smoke assertion failed: ${label} was not rejected`);
}

function runCli(args: ReadonlyArray<string>): { status: number | null; stdout: string; stderr: string } {
  const res = spawnSync(process.execPath, [CLI_PATH, ...args], { encoding: 'utf8', timeout: 30_000 });
  return { status: res.status, stdout: res.stdout, stderr: res.stderr };
}

async function run(): Promise<void> {
  console.log('1. Supported exchanges list...');
  assert(EXCHANGE_INFOS.length === 10, `Expected 10 exchanges, got ${EXCHANGE_INFOS.length}`);
  pass(`${EXCHANGE_INFOS.length}/10 active Siebly SDKs configured: ${EXCHANGE_INFOS.map((e) => e.sdk).join(', ')}`);

  console.log('2. Lazy public client cache (cold then warm) across all 10 SDKs...');
  clearClientCache();
  assert(publicClientCacheSize() === 0, 'Expected empty cache after clearClientCache()');
  const cold = ALL_EXCHANGES.map((id) => getPublicClient(id));
  assert(publicClientCacheSize() === 10, `Expected 10 cached clients, got ${publicClientCacheSize()}`);
  const warm = ALL_EXCHANGES.map((id) => getPublicClient(id));
  const reused = cold.filter((client, i) => client === warm[i]).length;
  assert(reused === 10, `Expected 10/10 warm cache hits, got ${reused}`);
  assert(getHyperliquidClient() === getPublicClient('hyperliquid'), 'Hyperliquid helper not reusing cache');
  pass(`cold 10/10 created, warm ${reused}/10 reused, cache size ${publicClientCacheSize()}`);

  console.log('3. Live order books on all 10 exchanges reuse cached clients...');
  const before = ALL_EXCHANGES.map((id) => getPublicClient(id));
  const books = await Promise.allSettled(ALL_EXCHANGES.map((id) => fetchOrderBook(id, 'BTC', 5)));
  const liveOk = books.filter((r) => r.status === 'fulfilled').length;
  const stillCached = ALL_EXCHANGES.filter((id, i) => getPublicClient(id) === before[i]).length;
  assert(stillCached === 10 && publicClientCacheSize() === 10, 'Clients were re-instantiated during requests');
  assert(liveOk >= 8, `Expected at least 8 live books, got ${liveOk}`);
  pass(`${liveOk}/10 live BTC books, ${stillCached}/10 clients reused (no re-instantiation)`);

  console.log('4. createCrossExchangeSpread$(BTC) across all 10 exchanges...');
  const spread = await firstValueFrom(createCrossExchangeSpread$('BTC'));
  assert(spread.tickers.length >= 8, `Expected at least 8 live exchanges, got ${spread.tickers.length}`);
  const low = spread.tickers[0];
  const high = spread.tickers[spread.tickers.length - 1];
  assert(low !== undefined && high !== undefined, 'Missing low/high ticker');
  pass(
    `${spread.tickers.length}/10 ok, ${spread.errors.length} errors, low ${low.exchange} ${low.midPrice} -> high ${high.exchange} ${high.midPrice} (${spread.crossExchangeSpreadBps} bps)`,
  );

  console.log('5. Exchange deduplication (order preserved)...');
  const deduped = validateExchanges('binance, hyperliquid,BINANCE,okx,hyperliquid');
  assert(deduped.join(',') === 'binance,hyperliquid,okx', `Unexpected dedupe: ${deduped.join(',')}`);
  const dupSpread = await firstValueFrom(
    createCrossExchangeSpread$('ETH', {
      exchanges: ['hyperliquid', 'binance', 'hyperliquid', 'binance'] satisfies ExchangeId[],
    }),
  );
  const seen = dupSpread.tickers.length + dupSpread.errors.length;
  assert(seen === 2, `Expected 2 deduplicated exchanges, got ${seen}`);
  const coins = validateCoins(['eth', 'BTC', 'ETH-PERP', 'btcusdt']);
  assert(coins.join(',') === 'ETH,BTC', `Unexpected coin dedupe: ${coins.join(',')}`);
  pass(`exchanges ${deduped.join(',')}, live spread queried ${seen} venues, coins ${coins.join(',')}`);

  console.log('6. spreadAlerts(0) custom RxJS operator...');
  const alert = await firstValueFrom(
    createCrossExchangeSpread$('BTC', { exchanges: ['hyperliquid', 'binance'] }).pipe(spreadAlerts(0)),
  );
  assert(alert.spreadBps >= 0, 'Expected non-negative spread alert');
  pass(`${alert.symbol}: ${alert.lowExchange} (${alert.lowMid}) -> ${alert.highExchange} (${alert.highMid}) = ${alert.spreadBps} bps`);

  console.log('7. Hyperliquid order book, funding and open interest...');
  const book = await firstValueFrom(createOrderBook$('hyperliquid', 'ETH', 5));
  assert(book.bids.length === 5 && book.asks.length === 5, 'Expected 5 bids and 5 asks');
  const perps = await firstValueFrom(createHyperliquidPerps$(['BTC', 'ETH', 'SOL', 'HYPE', 'btc']));
  assert(perps.length === 4, `Expected 4 deduplicated perps, got ${perps.length}`);
  assert(perps.every((p) => p.openInterestUsd > 0), 'Expected positive open interest');
  pass(
    `ETH-PERP bid ${book.bids[0]?.price} / ask ${book.asks[0]?.price}; ` +
      perps.map((p) => `${p.coin} ${p.fundingAprPercent}% APR OI $${Math.round(p.openInterestUsd / 1e6)}M`).join(', '),
  );

  console.log('8. Hyperliquid candles (BTC 1h 12)...');
  const candles = await firstValueFrom(createHyperliquidCandles$('BTC', '1h', 12));
  assert(candles.length === 12, `Expected 12 candles, got ${candles.length}`);
  pass(`12 BTC 1h candles, latest close ${candles[candles.length - 1]?.close}`);

  console.log('9. Read-only Hyperliquid account (HLP vault)...');
  const account = await firstValueFrom(createHyperliquidAccount$(HLP_VAULT));
  assert(account.accountValue > 0, 'Expected positive HLP vault account value');
  pass(`HLP account value $${account.accountValue.toLocaleString('en-GB', { maximumFractionDigits: 2 })}`);

  console.log('10. Live allMids WebSocket Observable + distinctPrice + rollingMidStats...');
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
  pass(midStats.map((s) => `${s.coin}=${s.latest}`).join(' | ') + ' (subscription torn down)');

  console.log('11. Live l2Book WebSocket Observable...');
  const l2Books = await firstValueFrom(
    createHyperliquidL2Book$('BTC', 5).pipe(take(2), toArray(), timeout({ first: 25_000 })),
  );
  assert(l2Books.length === 2, `Expected 2 live L2 book snapshots, got ${l2Books.length}`);
  const lastBook = l2Books[l2Books.length - 1];
  pass(`2 live snapshots, BTC-PERP bid ${lastBook?.bids[0]?.price} / ask ${lastBook?.asks[0]?.price}`);

  console.log('12. ValidationError rejections (no network calls made)...');
  const invalid: Array<[string, () => unknown]> = [
    ['empty symbol', () => createOrderBook$('binance', '   ')],
    ['bad symbol chars', () => createOrderBook$('binance', 'BTC$!')],
    ['unknown exchange', () => createOrderBook$('mtgox' as ExchangeId, 'BTC')],
    ['depth 0', () => createOrderBook$('hyperliquid', 'BTC', 0)],
    ['depth 51', () => createOrderBook$('hyperliquid', 'BTC', 51)],
    ['poll interval 10ms', () => createOrderBook$('hyperliquid', 'BTC', 5, { intervalMs: 10 })],
    ['timeout 5ms', () => createHyperliquidPerps$(['BTC'], { timeoutMs: 5 })],
    ['bad interval', () => createHyperliquidCandles$('BTC', '7m' as '1m')],
    ['limit 0', () => createHyperliquidCandles$('BTC', '1h', 0)],
    ['bad address', () => createHyperliquidAccount$('not-an-address')],
    ['empty coin list', () => createHyperliquidMids$([])],
    ['bad exchange list', () => createCrossExchangeSpread$('BTC', { exchanges: ['binance', 'nope' as ExchangeId] })],
  ];
  for (const [label, fn] of invalid) expectValidationError(label, fn);
  pass(`${invalid.length}/${invalid.length} invalid inputs rejected with ValidationError`);

  console.log('13. CLI --help, --version and exit code 2...');
  const help = runCli(['--help']);
  assert(help.status === 0 && help.stdout.includes('Usage:'), 'Expected --help exit 0 with usage');
  const version = runCli(['-v']);
  assert(version.status === 0 && /^\d+\.\d+\.\d+/.test(version.stdout.trim()), 'Expected -v to print a version');
  const badCases: ReadonlyArray<ReadonlyArray<string>> = [
    ['spread', '--bogus'],
    ['nope'],
    ['spread', '--exchanges=binance,nope'],
    ['spread', '--timeout', 'abc'],
    ['book', 'binance', 'BTC', '999'],
    ['candles', 'BTC', '7m'],
  ];
  const exit2 = badCases.filter((c) => runCli(c).status === 2).length;
  assert(exit2 === badCases.length, `Expected ${badCases.length} exit-2 cases, got ${exit2}`);
  const jsonExchanges = runCli(['exchanges', '--json']);
  const parsed = JSON.parse(jsonExchanges.stdout) as unknown[];
  assert(jsonExchanges.status === 0 && parsed.length === 10, 'Expected exchanges --json to list 10');
  pass(`--help ok, --version ${version.stdout.trim()}, ${exit2}/${badCases.length} invalid invocations exit 2, --json lists ${parsed.length}`);

  console.log(`\nALL ${passed} LIVE MAINNET SMOKE CHECKS PASSED (zero API keys).`);

  // No process.exit(): the process must exit on its own once every socket is torn down.
  const hangGuard = setTimeout(() => {
    console.error('SMOKE FAILED: process did not exit cleanly within 10s (open handles).');
    process.exit(1);
  }, 10_000);
  hangGuard.unref();
}

run().catch((err: unknown) => {
  console.error('SMOKE FAILED:', err);
  process.exit(1);
});
