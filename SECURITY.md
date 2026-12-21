# Security Policy

## Supported versions

| Version | Supported |
| --- | --- |
| 0.1.x | Yes |

## Reporting a vulnerability

Please open a private security advisory on [GitHub](https://github.com/harbourlark/rxjs-crypto-market-streams/security/advisories/new) rather than a public issue. Include steps to reproduce and the affected version. You should receive a reply within a few working days.

Issues in the underlying exchange SDKs should be reported to the relevant repository under [github.com/sieblyio](https://github.com/sieblyio).

## API keys and signing

This package only uses public market-data endpoints and needs no API keys. If you extend it with authenticated endpoints from the Siebly SDKs ([docs.siebly.com](https://docs.siebly.com/)):

- Keep API keys and secrets server-side only, loaded from environment variables or a secrets manager. Never commit them or ship them in browser bundles.
- Enable strict IP whitelists on every exchange API key.
- Grant only the minimum permissions your workload needs (read-only for monitoring, never withdrawal permissions for automated processes).
- On Hyperliquid, sign with a dedicated API (agent) wallet rather than your main wallet key. See [docs.siebly.com/hyperliquid/](https://docs.siebly.com/hyperliquid/).
- Rotate keys regularly and revoke any key you suspect has leaked.
