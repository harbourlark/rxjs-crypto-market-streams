# Contributing

Thanks for helping improve rxjs-crypto-market-streams.

## Setup

```bash
git clone https://github.com/harbourlark/rxjs-crypto-market-streams.git
cd rxjs-crypto-market-streams
npm install
npm run typecheck && npm run build && npm run smoke
```

`npm run smoke` runs live checks against mainnet public endpoints on all 10 exchanges and needs no API keys.

## Guidelines

- Strict TypeScript: keep `strict` and `noUncheckedIndexedAccess` clean, and reuse the types exported by the Siebly SDKs rather than casting.
- Let the Siebly SDKs handle transport. Do not hardcode exchange REST or WebSocket URLs or add raw `fetch` calls; get clients through `getPublicClient` so they are cached.
- Validate all caller input with the helpers in `src/validation.ts` and throw `ValidationError` for bad input.
- Observables must tear down every socket and timer on unsubscribe so the process can exit on its own.
- Keep all 10 active exchanges supported: Hyperliquid, Binance, Bybit, OKX, Bitget, KuCoin, Gate.io, Coinbase, Kraken and HTX.
- Use UK English in docs and comments.

## Pull requests

Keep changes focused, add a smoke check for new behaviour, and add an entry to `CHANGELOG.md`.
