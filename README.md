# KinopioHub.CPP

Modern C++20 SDK for KinopioHub, built on top of `nats.c`.

[中文](./README_CN.md)

## Current Capabilities

- Supported transport: `nats://` and `tls://`
- Supported patterns: publish / subscribe, request / reply, service mode, scoped variables, latest-value caching, automatic reconnect
- Supported payloads: `nlohmann::json`, `std::string`, raw bytes, empty payloads
- Minimum language level: C++20

## Quick Start

```cpp
#include <nlohmann/json.hpp>
#include <kinopio/kinopio.hpp>

int main() {
  kinopio::KinopioOptions options;
  options.servers = {"nats://demo.nats.io:4222"};

  kinopio::KinopioHub hub(options);
  hub.connected(std::chrono::seconds(5));

  auto scope = hub.getScope("chat");
  auto messages = scope.getVariable("messages");

  auto subscription = messages.sub([](const kinopio::Payload& payload, const kinopio::MessageMetadata&) {
    const auto& json = std::get<nlohmann::json>(static_cast<const kinopio::Payload::Base&>(payload));
    std::cout << json.at("message") << std::endl;
  });

  messages.pub(nlohmann::json{{"message", "Hello from C++"}});
}
```

## Public API

### `KinopioHub`

- `KinopioHub(KinopioOptions options = {})`
- `void connected(std::chrono::milliseconds timeout = 10s) const`
- `void reconnect() const`
- `Payload request(std::string_view subject, const Payload& data, const RequestOptions& options = {}) const`
- `void dispose() const noexcept`
- `Scope getScope(std::string_view name) const`
- `StateListenerHandle onStateChange(StateChangeListener listener) const`
- `KinopioState state() const noexcept`
- `bool isConnected() const noexcept`

### `Scope`

- `Variable getVariable(std::string_view name) const`

### `Variable`

- `const std::string& subject() const`
- `std::optional<Payload> value() const`
- `void pub(const Payload& data, const PublishOptions& options = {}) const`
- `SubscriptionHandle sub(SubscriptionCallback callback, const SubscribeOptions& options = {}) const`
- `Payload req(const Payload& data, const RequestOptions& options = {}) const`
- `ServiceHandle serve(ServeHandler handler, const ServeOptions& options = {}) const`
- `void dispose() const noexcept`

## Payload And Codec Model

- `Payload` is a type-safe variant of:
  `nullptr`, `nlohmann::json`, `std::string`, `std::vector<std::uint8_t>`
- Default encoding:
  JSON -> UTF-8 JSON, string -> UTF-8 text, bytes -> raw bytes, null -> empty payload
- Default decoding:
  empty payload -> null, UTF-8 JSON -> `nlohmann::json`, UTF-8 non-JSON -> `std::string`, invalid UTF-8 -> raw bytes
- Custom codecs replace the default serializer through `KinopioOptions::codec`

## Runtime Behavior

- Construction is non-blocking. Call `connected()` when you need to wait for readiness.
- `Variable::value()` returns the last successfully published or received payload.
- Repeated publishes with identical serialized bytes are suppressed per variable.
- `serve()` replies with `{ "error": true, "message": "..." }` when the handler throws.
- `req()` returns that structured error payload as data; handler failures are not auto-thrown locally.
- Listener, subscription, service, hub, and variable cleanup are all idempotent.

## Build

### Preferred: vcpkg manifest

```bash
cmake -S . -B build \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DBUILD_TESTING=ON
cmake --build build
ctest --test-dir build --output-on-failure
```

Manifest dependencies:

- `cnats`
- `nlohmann-json`
- `catch2`

### Package lookup / fallback

- Primary path: `find_package(cnats CONFIG REQUIRED)`, `find_package(nlohmann_json CONFIG REQUIRED)`, `find_package(Catch2 3 CONFIG REQUIRED)`
- Development fallback: the top-level CMake project can fetch these dependencies automatically if they are not preinstalled
- Packaging/install exports are intended for the primary package-manager path; for pure FetchContent development builds, use `-DKINOPIO_ENABLE_INSTALL=OFF`

## Examples

Example programs live under [`examples/`](./examples):

- `connection.cpp`
- `publish.cpp`
- `subscribe.cpp`
- `request_reply.cpp`
- `scope.cpp`

By default they use `nats://demo.nats.io:4222`. Override with `KINOPIO_NATS_URL`.

## Tests

- Unit tests cover codec behavior, state changes, scope/variable cache, deduplication, error propagation, and RAII cleanup
- Integration tests are gated behind `BUILD_INTEGRATION_TESTS=ON`
- Integration tests also use `KINOPIO_NATS_URL`, defaulting to `nats://demo.nats.io:4222`

Detailed capabilities and limitations: [docs/capabilities.md](./docs/capabilities.md)

## License

GPL-3.0-or-later. See [LICENSE](./LICENSE).
