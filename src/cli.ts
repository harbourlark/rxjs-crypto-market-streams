#!/usr/bin/env node
import { readFileSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { firstValueFrom, take, takeUntil, timer } from 'rxjs';
import {
  EXCHANGE_INFOS,
  createCrossExchangeSpread$,
  createHyperliquidAccount$,
  createHyperliquidCandles$,
  createHyperliquidL2Book$,
  createHyperliquidMids$,
  createHyperliquidPerps$,
  createOrderBook$,
  rollingMidStats,
} from './index.js';
import type { ExchangeId } from './types.js';
import {
  ValidationError,
  validateAddress,
  validateCoins,
  validateCount,
  validateDepth,
  validateExchange,
  validateExchanges,
  validateInterval,
  validateLimit,
  validateSymbol,
  validateTimeoutMs,
} from './validation.js';

const DEFAULT_COINS = 'BTC,ETH,SOL,HYPE';
const COMMANDS = [
  'exchanges',
  'spread',
  'book',
  'perps',
  'candles',
  'account',
  'stream-mids',
  'stream-book',
] as const;
type Command = (typeof COMMANDS)[number];

export const USAGE = `rxjs-crypto-market-streams CLI (zero API keys required)

Usage:
  rxjs-crypto-market-streams <command> [args] [options]

Commands:
  exchanges                          List all 10 supported exchanges and Siebly SDKs
  spread [SYMBOL]                    Compare live prices across all 10 exchanges (default: BTC)
  book [EXCHANGE] [SYMBOL] [DEPTH]   Fetch a normalised order book (default: hyperliquid ETH 5)
  perps [COINS]                      Hyperliquid perp mark prices, funding APR and OI (default: ${DEFAULT_COINS})
  candles [COIN] [INTERVAL] [LIMIT]  Hyperliquid OHLCV candles (default: BTC 1h 12)
  account <0xADDRESS>                Read-only Hyperliquid perp account summary
  stream-mids [COINS] [COUNT]        Stream live Hyperliquid WebSocket mids with rolling stats
  stream-book [COIN] [COUNT]         Stream live Hyperliquid L2 order book snapshots

Options (--flag value or --flag=value):
  --exchanges <list>  Comma-separated exchanges for spread (validated and deduplicated)
  --timeout <ms>      Per-request timeout, or maximum stream duration for stream-* (100-300000)
  --json              Print machine-readable JSON instead of tables
  -h, --help          Show this help
  -v, --version       Print the package version

Exit codes: 0 success, 1 runtime or network error, 2 invalid command, flag or value.
`;

export interface ParsedCliArgs {
  readonly command: Command | 'help' | 'version';
  readonly positionals: ReadonlyArray<string>;
  readonly exchanges?: ReadonlyArray<ExchangeId>;
  readonly timeoutMs?: number;
  readonly json: boolean;
}

const VALUE_FLAGS = new Set(['--exchanges', '--timeout']);

export function parseCliArgs(argv: ReadonlyArray<string>): ParsedCliArgs {
  const positionals: string[] = [];
  const values: Record<string, string> = {};
  let json = false;
  let help = false;
  let version = false;

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i] ?? '';
    if (!arg.startsWith('-') || arg === '-') {
      positionals.push(arg);
      continue;
    }
    const eq = arg.indexOf('=');
    const flag = eq === -1 ? arg : arg.slice(0, eq);
    if (flag === '-h' || flag === '--help') help = true;
    else if (flag === '-v' || flag === '--version') version = true;
    else if (flag === '--json') json = true;
    else if (VALUE_FLAGS.has(flag)) {
      const value = eq === -1 ? argv[++i] : arg.slice(eq + 1);
      if (value === undefined || value === '' || (eq === -1 && value.startsWith('--'))) {
        throw new ValidationError(`Missing value for ${flag}`);
      }
      values[flag] = value;
    } else {
      throw new ValidationError(`Unknown flag: ${flag}`);
    }
  }

  const [rawCommand, ...rest] = positionals;
  let command: ParsedCliArgs['command'];
  if (help || rawCommand === 'help' || (!rawCommand && !version)) command = 'help';
  else if (version) command = 'version';
  else if ((COMMANDS as readonly string[]).includes(rawCommand ?? '')) command = rawCommand as Command;
  else throw new ValidationError(`Unknown command: ${rawCommand}`);

  return {
    command,
    positionals: rest,
    json,
    ...(values['--exchanges'] !== undefined && { exchanges: validateExchanges(values['--exchanges']) }),
    ...(values['--timeout'] !== undefined && { timeoutMs: validateTimeoutMs(values['--timeout'], 'timeout') }),
  };
}

export function readVersion(): string {
  const pkg = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as { version: string };
  return pkg.version;
}

function print(json: boolean, data: unknown, table?: ReadonlyArray<unknown>, footer?: string): void {
  if (json) {
    console.log(JSON.stringify(data, null, 2));
    return;
  }
  if (table) console.table(table);
  else console.log(JSON.stringify(data, null, 2));
  if (footer) console.log(footer);
}

export async function runCli(argv: ReadonlyArray<string> = process.argv.slice(2)): Promise<void> {
  const args = parseCliArgs(argv);
  const [a0, a1, a2] = args.positionals;
  const pollOptions = args.timeoutMs === undefined ? {} : { timeoutMs: args.timeoutMs };

  switch (args.command) {
    case 'help':
      console.log(USAGE);
      return;

    case 'version':
      console.log(readVersion());
      return;

    case 'exchanges':
      print(args.json, EXCHANGE_INFOS, EXCHANGE_INFOS);
      return;

    case 'spread': {
      const symbol = validateSymbol(a0 ?? 'BTC');
      const snap = await firstValueFrom(
        createCrossExchangeSpread$(symbol, {
          ...pollOptions,
          ...(args.exchanges !== undefined && { exchanges: args.exchanges }),
        }),
      );
      const total = snap.tickers.length + snap.errors.length;
      print(
        args.json,
        snap,
        snap.tickers.map((t) => ({
          exchange: t.exchange,
          market: t.market,
          bid: t.bestBid,
          ask: t.bestAsk,
          mid: t.midPrice,
          spreadBps: t.spreadBps,
          ms: t.latencyMs,
        })),
        `Cross-exchange spread (${snap.symbol}): ${snap.crossExchangeSpreadBps ?? 'n/a'} bps (${snap.tickers.length}/${total} exchanges, ${snap.errors.length} errors)`,
      );
      return;
    }

    case 'book': {
      const exchange = validateExchange(a0 ?? 'hyperliquid');
      const symbol = validateSymbol(a1 ?? 'ETH');
      const depth = validateDepth(a2 ?? '5');
      const book = await firstValueFrom(createOrderBook$(exchange, symbol, depth, pollOptions));
      print(args.json, book);
      return;
    }

    case 'perps': {
      const coins = validateCoins(a0 ?? DEFAULT_COINS);
      const perps = await firstValueFrom(createHyperliquidPerps$(coins, pollOptions));
      print(args.json, perps, perps);
      return;
    }

    case 'candles': {
      const coin = validateSymbol(a0 ?? 'BTC', 'coin');
      const interval = validateInterval(a1 ?? '1h');
      const limit = validateLimit(a2 ?? '12');
      const candles = await firstValueFrom(createHyperliquidCandles$(coin, interval, limit, pollOptions));
      print(args.json, candles, candles);
      return;
    }

    case 'account': {
      if (a0 === undefined) throw new ValidationError('Usage: account <0xADDRESS>');
      const address = validateAddress(a0);
      const account = await firstValueFrom(createHyperliquidAccount$(address, args.timeoutMs));
      print(args.json, account);
      return;
    }

    case 'stream-mids': {
      const coins = validateCoins(a0 ?? DEFAULT_COINS);
      const count = validateCount(a1 ?? '8');
      await new Promise<void>((resolve, reject) => {
        createHyperliquidMids$(coins)
          .pipe(rollingMidStats(5), take(count), takeUntil(timer(args.timeoutMs ?? 60_000)))
          .subscribe({
            next: (stat) => {
              if (args.json) console.log(JSON.stringify(stat));
              else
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
      const coin = validateSymbol(a0 ?? 'BTC', 'coin');
      const count = validateCount(a1 ?? '3');
      await new Promise<void>((resolve, reject) => {
        createHyperliquidL2Book$(coin, 5)
          .pipe(take(count), takeUntil(timer(args.timeoutMs ?? 60_000)))
          .subscribe({
            next: (book) => {
              if (args.json) {
                console.log(JSON.stringify(book));
                return;
              }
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
  }
}

function isEntrypoint(): boolean {
  const entry = process.argv[1];
  if (!entry) return false;
  try {
    return realpathSync(entry) === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return false;
  }
}

if (isEntrypoint()) {
  runCli()
    .then(() => process.exit(0))
    .catch((err: unknown) => {
      if (err instanceof ValidationError) {
        console.error(`Error: ${err.message}\n\nRun with --help for usage.`);
        process.exit(2);
      }
      console.error(err instanceof Error ? err.message : String(err));
      process.exit(1);
    });
}
