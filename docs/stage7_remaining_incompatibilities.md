# Stage 7 Remaining Incompatibilities

Date: 2026-05-08

## 1. C++ Auto-Leaf Manifest Is Not Directly Consumable By The JS Root Discovery Flow

Current observation:

- a live C++ leader manifest exposes `leaderLeafUrl`, `leaderMonitoringUrl`, and nested `localLeaf.clientUrl`
- that same manifest does not expose browser discovery fields such as `wssUrl`, `discoveryUrl`, `expiresAt`, or `leaseExpiresAt`
- the external JS root runtime's browser discovery path in `kinopio.mjs` requires a fetchable manifest that contains a usable `wssUrl` and a future expiry timestamp

Impact:

- browser-friendly automatic local-leaf switching remains runtime-specific today
- this difference is documented, but it no longer blocks Stage 7 fixed-server transport acceptance

## 2. Local Discovery Serving Contract Is Still Runtime-Specific

Current observation:

- the current C++ implementation writes a local JSON manifest file on disk
- the external JS root runtime expects to fetch discovery data over HTTP(S)
- the current C++ leaf runtime also exposes local `tls://` and `nats://` endpoints, but not a browser-ready websocket listener

Impact:

- direct browser consumption of the current C++ local-leader output would require an additional websocket + HTTP discovery serving layer that is not part of the current C++ implementation
