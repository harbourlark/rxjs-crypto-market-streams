# Changelog

## 0.2.0 (2026-12-21)

### Added

- `src/analytics.ts`, a zero-network analytics module exported as the `rxjs-crypto-market-streams/analytics` subpath and re-exported from the package root.
- Pure market analytics helpers: `computeOrderBookImbalance` (notional-weighted order book imbalance, with optional level limit and balanced threshold), `summariseCrossExchangeSpread` (lowest and highest mid prices, mid spread in bps, top-of-book gap across exchanges, crossed-book flag, mean per-exchange spread, failed exchanges) and `rankHyperliquidFundingExtremes` (Hyperliquid perpetuals ranked by absolute funding rate, with limit, minimum open interest and direction filters).
- Composable RxJS pipeable operators: `mapOrderBookImbalance`, `mapCrossExchangeSpread`, `filterSpreadAboveBps` and `mapHyperliquidFundingExtremes`.
- New exported types: `OrderBookImbalance`, `OrderBookImbalanceOptions`, `OrderBookImbalanceSide`, `CrossExchangeSpreadSummary`, `HyperliquidFundingExtreme`, `FundingDirection` and `RankHyperliquidFundingOptions`.
- Zero-network `node:test` unit test suite in `test/analytics.test.ts` covering every analytics helper and operator, including observable emissions, composition, completion and error propagation. New `npm test` script and `tsconfig.test.json`.
- README section documenting the analytics subpath, operators and exports.

### Changed

- `prepublishOnly` now runs `npm run typecheck && npm run build && npm test`.
- `typecheck` also type checks the test suite.
- CI runs the unit tests on Node 20 and 22.
- Added the `observables` keyword alongside the existing head-term keywords (`homepage` remains `https://docs.siebly.com/`).
- Test output (`.test-dist/`) is git-ignored and never part of the published package; `files` also excludes any `dist/*.test.*` output.

## 0.1.1 (2026-12-21)

### Added

- `src/clients.ts`: lazy per-exchange cache of public Siebly SDK REST clients (`getPublicClient`, `getHyperliquidClient`, `clearClientCache`, `publicClientCacheSize`), used by every request and polling stream across all 10 exchanges.
- `src/validation.ts`: `ValidationError` and validators for symbols, coin lists, exchange IDs and lists, depth, candle intervals, limits, counts, retries, poll, timeout and duration values, and EVM addresses. Lists are deduplicated with order preserved.
- CLI flags: `--exchanges`, `--timeout`, `--json`, `-v/--version`, `-h/--help`, with both `--flag value` and `--flag=value` forms.
- `bin` entry, `./cli` and `./package.json` exports, `prepublishOnly` script.
- SECURITY.md, CONTRIBUTING.md and this changelog.
- Expanded live smoke test: client cache reuse, 10/10 exchange data, deduplication, WebSocket teardown with clean process exit, validation and CLI exit codes.

### Changed

- All library functions and Observable factories now validate input up front and throw `ValidationError` instead of silently clamping values.
- CLI exits with code `2` on invalid commands, flags or values, and only runs when executed directly (importing `runCli` or `parseCliArgs` has no side effects).
- `dist/smoke.*` is excluded from the published package.

## 0.1.0 (2026-12-19)

- Initial release: RxJS v7 Observables and custom operators for Hyperliquid WebSockets and 10 crypto exchanges.
