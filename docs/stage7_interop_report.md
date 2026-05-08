# Stage 7 Interop Report

Date: 2026-05-08

## Scope

This report records the current Stage 7 cross-language validation status for:

- `KinopioHub.cpp` in this repository
- the external `KinopioHub.JS` repository at `/Users/skybox/Documents/GitHub/KinopioHub.JS`
- the fixed TLS NATS servers required by `PLAN.md`:
  - `tls://home.skyboooox.com:14222`
  - `tls://hf.skyboooox.com:14222`
  - `tls://hub.skyboooox.com:14222`

For the currently checked-out external JS root runtime, the matching websocket endpoints for the same hosts are:

- `wss://home.skyboooox.com:55588`
- `wss://hf.skyboooox.com:55588`
- `wss://hub.skyboooox.com:55588`

## Artifacts Added In This Repository

- C++ interop fixture:
  [examples/interop_fixture.cpp](/Users/skybox/Documents/GitHub/KinopioHub.cpp/examples/interop_fixture.cpp:1)
- JS runner that imports the external JS repo without modifying it:
  [scripts/js_interop_runner.mjs](/Users/skybox/Documents/GitHub/KinopioHub.cpp/scripts/js_interop_runner.mjs:1)
- Stage 7 orchestration script for the fixed three-server flow:
  [scripts/run_stage7_interop.sh](/Users/skybox/Documents/GitHub/KinopioHub.cpp/scripts/run_stage7_interop.sh:1)

## Fixed-Server Probe Results

### 1. TLS Handshake Reachability

Observed on 2026-05-08 from this macOS host:

- `home.skyboooox.com:14222`: TLS handshake succeeded
- `hf.skyboooox.com:14222`: TLS handshake succeeded on the latest rerun
- `hub.skyboooox.com:14222`: TLS handshake succeeded

### 2. Raw NATS Text Protocol Over TLS

Using a direct TLS socket and sending:

```text
CONNECT {"verbose":false,"pedantic":false,"tls_required":true,"lang":"py","version":"0","protocol":1}
PING
```

Observed on 2026-05-08:

- `home.skyboooox.com:14222`: returned `PONG`
- `hub.skyboooox.com:14222`: returned `PONG`

This shows the fixed TLS deployment is not merely serving certificates; it also accepts basic NATS protocol traffic after the handshake.

### 3. Current C++ SDK Result Against The Fixed TLS Servers

Using:

```bash
./scripts/run_stage7_interop.sh
```

and also single-server spot checks with:

```bash
KINOPIO_NATS_URL='tls://home.skyboooox.com:14222' ./build-codex-stage7-dev/interop_fixture_example connect
KINOPIO_NATS_URL='tls://hub.skyboooox.com:14222' ./build-codex-stage7-dev/interop_fixture_example connect
KINOPIO_NATS_URL='tls://hf.skyboooox.com:14222' ./build-codex-stage7-dev/interop_fixture_example connect
```

Observed first on 2026-05-08:

- the original C++ transport path failed against explicit `tls://...` URLs with `Connection Closed`
- direct `cnats` reproduction showed the failure occurred during `_processExpectedInfo`, before the client had completed a TLS handshake

Root cause fixed in this repository:

- `cnats` needs `natsOptions_TLSHandshakeFirst()` for explicit `tls://` server lists
- the previous implementation only called `natsOptions_SetSecure(true)`, which is not enough for this deployment

After the transport fix in [src/transport/nats_c_connection.cpp](/Users/skybox/Documents/GitHub/KinopioHub.cpp/src/transport/nats_c_connection.cpp:413):

- `tls://home.skyboooox.com:14222`: connect success
- `tls://hub.skyboooox.com:14222`: connect success
- full three-server connect succeeds for:
  - default mode
  - `ordered`
  - `random`
  - `latency`
- fixed-server C++ self-checks now succeed for:
  - publish / subscribe
  - request / service
  - `Variable::value()` tracking

### 4. Current External JS Runtime Result Against The Fixed Servers

Using the runner in this repository against the external JS repo:

```bash
KINOPIO_JS_REPO=/Users/skybox/Documents/GitHub/KinopioHub.JS \
KINOPIO_NATS_URLS='wss://home.skyboooox.com:55588,wss://hf.skyboooox.com:55588,wss://hub.skyboooox.com:55588' \
node scripts/js_interop_runner.mjs connect
```

and the same command with explicit `KINOPIO_SERVER_SELECTION_MODE=ordered|random|latency`.

Observed on 2026-05-08:

- all four JS connection attempts succeeded
- default mode succeeded
- explicit `ordered` / `random` / `latency` all succeeded
- source inspection shows the external root runtime imports `wsconnect` from `@nats-io/nats-core`
- the earlier timeout was caused by pointing that websocket transport at the raw `tls://...:14222` ports instead of the actual `wss://...:55588` ports for this deployment

### 5. Fixed-Server Cross-Language Result

Using the updated mixed transport orchestration in:

```bash
./scripts/run_stage7_interop.sh
```

where:

- C++ uses `tls://home|hf|hub:14222`
- JS uses `wss://home|hf|hub:55588`

Observed on 2026-05-08:

- cross-language mode smoke passed for:
  - default mode
  - `ordered`
  - `random`
  - `latency`
- detailed fixed-server publish / subscribe passed in both directions
- detailed fixed-server request / reply passed in both directions
- JS consumption of C++ service error shape passed:
  - `{ "error": true, "message": "cpp service failure" }`
- fixed-server value tracking passed in both directions

### 6. Leaf / Discovery Compatibility Boundary

Observed on 2026-05-08:

- a live C++ `auto_leaf` leader manifest was captured while the local leader was running
- the manifest exposed:
  - `state`
  - `leaderNodeId`
  - `leaderLeafUrl`
  - `leaderMonitoringUrl`
  - nested `localLeaf.clientUrl`
  - nested `localLeaf.leafListenUrl`
- the manifest did not expose:
  - `wssUrl`
  - `discoveryUrl`
  - `expiresAt`
  - `leaseExpiresAt`
- the external JS root runtime's browser discovery flow in `kinopio.mjs` requires an HTTP(S)-fetchable manifest that normalizes through `normalizeDiscoveryManifest()` and therefore needs a usable `wssUrl` plus a future expiry timestamp

Conclusion for this slice:

- the C++ `auto_leaf` output is semantically inspectable cross-language
- but the current C++ manifest is not directly consumable by the JS root/browser discovery auto-switch flow
- this is a documented runtime-specific difference, not a blocker for the fixed-server Stage 7 transport acceptance

## Control Experiment

This control experiment does not satisfy Stage 7 acceptance because it does not use the fixed TLS server trio. It exists only to separate:

- transport/path-specific failures on the fixed server setup
- from cross-language payload/service/value semantics

Control endpoints:

- C++: `nats://demo.nats.io:4222`
- JS: `wss://demo.nats.io:8443`

### Successful Control Cases

Observed on 2026-05-08:

- JS publish JSON -> C++ subscribe: success
- C++ publish string -> JS subscribe: success
- JS request -> C++ service: success
- C++ request -> JS service: success
- JS request -> C++ throwing service handler:
  received `{ "error": true, "message": "cpp-service-failure" }`
- JS publish -> C++ `Variable::value()` tracking: success
- C++ publish -> JS `value` tracking: success

This means the Stage 7 tooling added in this repository is functional, and the two runtimes can interoperate at the data-model level when both transports can reach a shared NATS deployment.

## Current Conclusion

Stage 7 core acceptance is complete.

What is already proven:

- all three fixed TLS endpoints completed a handshake on the latest rerun from this host
- the fixed deployment accepts raw NATS protocol after TLS
- the new Stage 7 interop tooling in this repository is usable
- the current C++ repository can now connect to the fixed TLS trio in default / `ordered` / `random` / `latency` modes
- the current C++ repository can now complete fixed-server self-checks for pub/sub, request/service, and value tracking
- the external JS root runtime can connect to the matching fixed `wss://...:55588` endpoints in default / `ordered` / `random` / `latency` modes
- fixed-server cross-language mode smoke passed for default / `ordered` / `random` / `latency`
- fixed-server cross-language publish/subscribe, request/reply, service error shape, and value tracking passed
- cross-language payload/service/value semantics also work in the control experiment

What remains as a documented runtime-specific difference:

- the current C++ `auto_leaf` manifest is not directly consumable by the JS root/browser discovery auto-switch flow because it does not currently expose a browser-oriented `wssUrl` + expiry + HTTP manifest endpoint contract

See the remaining incompatibility list in:
[docs/stage7_remaining_incompatibilities.md](/Users/skybox/Documents/GitHub/KinopioHub.cpp/docs/stage7_remaining_incompatibilities.md:1)
