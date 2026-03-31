# KinopioHub.CPP

基于 `nats.c` 的现代 C++20 KinopioHub SDK。

[English](./README.md)

## 当前能力

- 支持传输: `nats://`、`tls://`
- 支持模式: publish / subscribe、request / reply、service、scope 变量、最近值缓存、自动重连
- 支持 payload: `nlohmann::json`、`std::string`、原始字节、空 payload
- 最低语言标准: C++20


## 快速开始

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

## 公共接口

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

## Payload 与 Codec

- `Payload` 是一个显式变体类型，支持:
  `nullptr`、`nlohmann::json`、`std::string`、`std::vector<std::uint8_t>`
- 默认编码:
  JSON -> UTF-8 JSON，字符串 -> UTF-8 文本，字节 -> 原样，null -> 空 payload
- 默认解码:
  空 payload -> null，UTF-8 JSON -> `nlohmann::json`，UTF-8 非 JSON -> `std::string`，非法 UTF-8 -> 原始字节
- 自定义 codec 通过 `KinopioOptions::codec` 替换默认序列化逻辑

## 当前运行行为

- 构造函数不阻塞；需要等待可用时调用 `connected()`
- `Variable::value()` 返回最近一次成功发布或收到的 payload
- 同一个变量连续发布序列化后完全相同的字节时会自动去重
- `serve()` 的 handler 抛异常时，会返回 `{ "error": true, "message": "..." }`
- `req()` 会把这个结构化错误作为数据返回，不会自动在本地重新抛出
- listener、subscription、service、hub、variable 的清理都是幂等的

## 构建

### 推荐方式: vcpkg manifest

```bash
cmake -S . -B build \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DBUILD_TESTING=ON
cmake --build build
ctest --test-dir build --output-on-failure
```

manifest 依赖:

- `cnats`
- `nlohmann-json`
- `catch2`

### 包查找与回退

- 正式路径:
  `find_package(cnats CONFIG REQUIRED)`、`find_package(nlohmann_json CONFIG REQUIRED)`、`find_package(Catch2 3 CONFIG REQUIRED)`
- 开发回退:
  顶层 CMake 在本机未预装依赖时可自动 `FetchContent`
- 若使用纯 `FetchContent` 开发构建，建议同时设置 `-DKINOPIO_ENABLE_INSTALL=OFF`；安装导出路径主要面向 vcpkg / 系统包场景

## 示例

示例程序位于 [`examples/`](./examples):

- `connection.cpp`
- `publish.cpp`
- `subscribe.cpp`
- `request_reply.cpp`
- `scope.cpp`

默认地址为 `nats://demo.nats.io:4222`，可通过 `KINOPIO_NATS_URL` 覆盖。

## 测试

- 单元测试覆盖 codec、状态变化、scope/variable 缓存、去重、错误传播、RAII 清理
- 集成测试通过 `BUILD_INTEGRATION_TESTS=ON` 开启
- 集成测试同样读取 `KINOPIO_NATS_URL`，默认值为 `nats://demo.nats.io:4222`

详细能力与限制见 [docs/capabilities.md](./docs/capabilities.md)

## 许可证

GPL-3.0-or-later，详见 [LICENSE](./LICENSE)。
