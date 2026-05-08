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

### `ServerSelectionMode`

- `ordered`
- `random`
- `latency`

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

### `KinopioOptions` 多服务器相关字段

- `servers`: 候选 NATS 服务器地址
- `serverSelectionMode`: 可选的显式模式覆盖
- `noRandomize`: 兼容字段；当 `serverSelectionMode` 未设置时，`true` 映射为 `ordered`，`false` 映射为 `random`

### `kinopio::leaf`

- `LeafRuntimeHandle startLeafNode(const LeafRuntimeOptions& options = {})`
- `std::filesystem::path defaultCacheDirectory()`
- `LeafRuntimeHandle::snapshot()` 会返回进程状态、`localReady`、`bridgeReady`、解析后的二进制路径、运行时目录、生成的 TLS 材料路径与访问 URL
- `LeafRuntimeHandle::stop()` 会停止本地 `nats-server` leaf 进程，并保持幂等

### `AutoLeafState`

- `discovering`
- `followingLeader`
- `leaderMissingGrace`
- `electing`
- `startingLeaf`
- `leader`
- `stopped`

### `kinopio::leaf` 自动协调

- `AutoLeafHandle startAutoLeaf(const AutoLeafOptions& options = {})`
- `AutoLeafHandle::snapshot()` 会返回当前 leader/follower 状态、稳定 node identity、已选中的 leader 信息、manifest 路径，以及可选的本地 leaf snapshot
- `AutoLeafHandle::stop()` 会停止后台 discovery / election 协调，并清理其持有的本地 leaf runtime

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
- 当配置了多个服务器，且 `serverSelectionMode` 与 `noRandomize` 都未设置时，默认有效模式为 `latency`
- `ordered`: 首次连接和显式 `reconnect()` 都严格保持输入顺序
- `random`: 每个连接周期开始前打乱候选列表，但该周期内顺序保持稳定
- `latency`: 在首次连接和显式 `reconnect()` 前先探测全部候选，优先健康且 RTT 更低的服务器；如果全部探测失败，则回退到原始输入顺序
- 当 `latency` 模式且候选服务器多于 1 个时，hub 还会执行周期性后台探测；当测得的收益至少达到 30ms 时，会热切换到更优服务器
- 热切换会先在新连接上重放值跟踪、用户订阅和服务处理器，再 drain 旧连接
- `Variable::value()` 返回最近一次成功发布或收到的 payload
- 成功热切换后，`Variable::value()`、`sub()`、`serve()`、`req()` 都会继续工作
- 对于来自外部发布者的消息，在重放窗口内旧订阅和新订阅会有极短重叠，因此回调可能短暂收到重复投递
- 同一个变量连续发布序列化后完全相同的字节时会自动去重
- `serve()` 的 handler 抛异常时，会返回 `{ "error": true, "message": "..." }`
- `req()` 会把这个结构化错误作为数据返回，不会自动在本地重新抛出
- 成功热切换时，不会主动把 hub 状态先打回 `disconnected`
- listener、subscription、service、hub、variable 的清理都是幂等的

## 可选的本地 Leaf Runtime

- 本地 leaf runtime 通过 `KINOPIO_BUILD_LEAF_RUNTIME=ON` 开启，头文件为 `kinopio/leaf.hpp`，链接目标为 `KinopioHub::kinopiohub_leaf`
- 它与基础 `KinopioHub::kinopiohub` 目标刻意分离，因此纯 SDK 使用者不会被宿主进程运行时能力污染
- `startLeafNode()` 按以下顺序解析 `nats-server`：显式 `LeafRuntimeOptions::natsServerBinary`、`defaultCacheDirectory()` 下最新的已缓存版本、在允许下载时自动拉取官方最新稳定正式版
- 下载得到的二进制会按版本缓存；命中缓存时不会再次依赖网络探测
- runtime 会在自己的运行目录里自动生成私有 CA、服务端证书和私钥，供本地 leaf listener 使用，并通过 `LeafRuntimeSnapshot::tls` 暴露这些路径
- `localReady` 表示本地 `nats-server` 进程已启动且监控端点可访问；`bridgeReady` 表示至少已有一个上游 leaf remote 连通
- 即使上游 backbone remote 不可达，本地 runtime 仍可成功启动并服务本地 `nats://` 客户端
- 当前实现依赖宿主工具完成生命周期步骤：`curl` 负责下载，macOS/Linux 用 `tar` 解包，Windows 用 PowerShell 解包，`openssl` 负责生成 TLS 材料

## 可选的 Auto Leaf 协调层

- `startAutoLeaf()` 是建立在可选 leaf runtime 之上的更高层 discovery / election 入口
- 它同样受 `KINOPIO_BUILD_LEAF_RUNTIME=ON` 控制，并保持在 `kinopio::leaf` 子命名空间内，不会改变基础 SDK 的运行时边界
- 每个节点会加入 discovery namespace、复用稳定 node identity、探测现有 leader、在 leader 丢失后先等待 grace 窗口，再参与确定性选主
- 选主优先使用 backbone 质量分数。默认情况下，这个分数来自对 `LeafRuntimeOptions::upstreamLeafUrls` 的实时探测；若分数相同，则退回到稳定 node id 顺序
- 选主成功的节点会拉起本地 leaf runtime 并广播 leader 元信息；follower 会通过 `AutoLeafSnapshot` 和 JSON discovery manifest 暴露当前 leader 信息
- 恢复场景默认不抢主：旧 leader 恢复后会先跟随当前 leader，而不是立刻翻回去，这样可以抑制 leader 抖动
- 首版 discovery 传输使用 IPv4 UDP broadcast，可通过 `AutoLeafOptions::discoveryBindHost`、`discoveryBroadcastAddress`、`discoveryPort` 配置
- 如果你希望外部消费者真正使用广播出来的 leader URL，应该同时配置可路由的 `AutoLeafOptions::advertiseHost`，以及与之匹配的 `leafRuntime.leafListenHost`

## 多服务器示例

```cpp
kinopio::KinopioOptions options;
options.servers = {
    "nats://edge-a:4222",
    "nats://edge-b:4222",
    "nats://edge-c:4222",
};

// 可选；如果不设置，多服务器默认使用 latency。
options.serverSelectionMode = kinopio::ServerSelectionMode::latency;
```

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

### 包查找与回退

- 正式包路径:
  `find_package(cnats CONFIG REQUIRED)`、`find_package(nlohmann_json CONFIG REQUIRED)`
- 如果你的 `cnats` 包导出目标通过 `OpenSSL::SSL` 链接，还需要保证对应环境中的标准 CMake `OpenSSL` 包可被解析
- 测试专用依赖:
  `Catch2 3` 只在 `BUILD_TESTING=ON` 时需要
- 开发回退:
  顶层 CMake 在本机未预装依赖时可自动拉取缺失依赖
- 若使用纯 `FetchContent` 开发构建，建议同时设置 `-DKINOPIO_ENABLE_INSTALL=OFF`；安装导出路径主要面向 vcpkg / 系统包场景

### 可选 leaf runtime 目标

```bash
cmake -S . -B build \
  -DKINOPIO_BUILD_LEAF_RUNTIME=ON \
  -DBUILD_TESTING=ON \
  -DKINOPIO_ENABLE_INSTALL=OFF
cmake --build build
ctest --test-dir build --output-on-failure
```

- 可选 leaf runtime 会额外提供 `KinopioHub::kinopiohub_leaf` 目标和 `kinopio/leaf.hpp` 头文件
- 运行 `startLeafNode()` 的宿主环境需要提供 `curl`、`openssl`，以及 `tar` 或 PowerShell 解包能力
- 运行 `startAutoLeaf()` 时，宿主环境还需要允许在配置的 discovery 端口上进行 UDP broadcast

## 示例

示例程序位于 [`examples/`](./examples):

- `auto_leaf.cpp`
- `connection.cpp`
- `leaf_runtime.cpp`
- `publish.cpp`
- `subscribe.cpp`
- `request_reply.cpp`
- `scope.cpp`

默认情况下，连接类示例使用 `nats://demo.nats.io:4222`。单服务器可通过 `KINOPIO_NATS_URL` 覆盖，多服务器可通过逗号分隔的 `KINOPIO_NATS_URLS` 覆盖。

`leaf_runtime.cpp` 仅在 `KINOPIO_BUILD_LEAF_RUNTIME=ON` 时构建。它会启动本地 leaf runtime，打印解析到的二进制与生成的 TLS 路径，并通过 `snapshot.clientUrl` 做一次本地 publish/subscribe 自检。可选的上游 remote 列表可通过逗号分隔的 `KINOPIO_LEAF_UPSTREAM_URLS` 提供。

`auto_leaf.cpp` 同样只会在 `KINOPIO_BUILD_LEAF_RUNTIME=ON` 时构建。它会启动 discovery / election 循环，打印当前 auto-leaf 状态；当本机被选为 leader 时，还会通过持有的 leaf runtime 做一次本地 publish/subscribe 自检。常用环境变量包括 `KINOPIO_AUTO_LEAF_NAMESPACE`、`KINOPIO_AUTO_LEAF_DISCOVERY_PORT`、`KINOPIO_AUTO_LEAF_ADVERTISE_HOST`、`KINOPIO_LEAF_UPSTREAM_URLS`。

## 测试

- 单元测试覆盖 codec、状态变化、scope/variable 缓存、去重、错误传播、RAII 清理
- 当安装导出开启且依赖来自包管理器时，CTest 还会跑一次安装后 consumer smoke，验证 `find_package(KinopioHub CONFIG REQUIRED)` 能消费基础目标，以及在启用时消费可选的 `KinopioHub::kinopiohub_leaf` 目标
- 集成测试通过 `BUILD_INTEGRATION_TESTS=ON` 开启
- 集成测试同样读取 `KINOPIO_NATS_URL`，默认值为 `nats://demo.nats.io:4222`

详细能力与限制见 [docs/capabilities.md](./docs/capabilities.md)

## 许可证

GPL-3.0-or-later，详见 [LICENSE](./LICENSE)。
