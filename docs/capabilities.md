# Current Capabilities And Limitations

This document describes what the current KinopioHub.CPP release supports, how it behaves, and which features are intentionally unavailable.

## What It Supports

| Area | Current behavior |
| --- | --- |
| Connection transport | `nats://` and `tls://` |
| Core types | `KinopioHub`, `Scope`, `Variable` |
| Variable addressing | `${scope}.${variable}` subject mapping |
| Connection lifecycle | asynchronous construction, `connected()`, `reconnect()`, `dispose()` |
| State model | `disconnected`, `connecting`, `connected`, `error` |
| State observation | `onStateChange()` with a move-only RAII listener handle |
| Publish / subscribe | `pub()` and callback-based `sub()` |
| Request / reply | `KinopioHub::request()` and `Variable::req()` |
| Service mode | `Variable::serve()` with default queue `${subject}.service` |
| Latest value cache | `Variable::value()` returns the last published or received payload |
| Deduplication | consecutive identical serialized publishes from the same `Variable` are skipped |
| Payload types | `nullptr`, `nlohmann::json`, `std::string`, raw byte buffers |
| Custom serialization | pluggable `Codec` interface |
| Error handling | typed C++ exceptions instead of raw `natsStatus` values |
| Resource cleanup | RAII listener, subscription, and service handles; idempotent `dispose()` |

## Current Behavior

### Connection

- Construction is non-blocking.
- Use `connected(timeout)` when you need to wait for readiness.
- Automatic reconnect uses `nats.c` reconnect options and callbacks.
- `servers`, `noEcho`, `noRandomize`, `timeout`, `pingInterval`, `maxPingOut`, `maxReconnectAttempts`, and `reconnectTimeWait` are mapped to the underlying `nats.c` connection options.

### Payload And Codec

- Default encoding:
  `nlohmann::json` -> UTF-8 JSON, `std::string` -> UTF-8 text, byte buffer -> raw bytes, `nullptr` -> empty payload.
- Default decoding:
  empty payload -> `nullptr`, UTF-8 JSON -> `nlohmann::json`, UTF-8 non-JSON -> `std::string`, invalid UTF-8 -> raw bytes.
- A custom codec replaces the default serializer and deserializer through `KinopioOptions::codec`.

### Subscription And Service Execution

- `sub()` uses callbacks and returns a move-only `SubscriptionHandle`.
- `serve()` uses callbacks and returns a move-only `ServiceHandle`.
- User callbacks run on background delivery threads supplied by the transport layer.
- Listener and subscription cancellation are idempotent.

### Request / Reply Error Shape

- Transport failures such as timeout, disconnect, and no responders throw typed C++ exceptions.
- If a service handler throws, the reply payload is a structured error object:

```json
{ "error": true, "message": "..." }
```

- `req()` returns that payload as data. It does not automatically convert handler failures into local exceptions.

## Current Limitations

| Capability | Current status |
| --- | --- |
| `ws://` / `wss://` transport | not supported |
| Browser runtime behavior | not supported |
| Dynamic property access like `hub.chat.messages` | not supported |
| Async-iterator style subscriptions | not supported |
| Public `serializeData()` / `deserializeData()` helpers | not exposed |
| Public `offStateChange()` | not exposed |
| Public `Scope.dispose()` | not exposed |

## Operational Notes

- Default example and integration-test server:
  `nats://demo.nats.io:4222`
- Override the server for examples and integration tests with:
  `KINOPIO_NATS_URL`
- The library targets modern macOS and Linux builds through CMake.
