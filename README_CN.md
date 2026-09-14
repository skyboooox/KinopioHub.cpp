# KinopioHub.cpp

[English](README.md) · [Wiki](https://github.com/skyboooox/KinopioHub/wiki/Cpp-ZH)

基于官方 NATS C 客户端的 C++20 云变量 SDK，提供自动局域网节点、稳定变量句柄和 RAII 资源管理。

需要 CMake 3.24+、C++20 编译器、OpenSSL 和 libcurl。不支持 Windows。

一个 Hub 只有一个不可变命名空间：`kinopio::Hub hub("demo")`，再通过 `hub.var("battery")` 访问变量。`Hub()` 生成隔离的 UUID；带高级配置时使用 `Hub(std::nullopt, options)`。共享值时明确使用相同命名空间；命名空间不提供权限隔离。内部协议为 4。

## 开始使用

在本仓库目录执行：

```sh
cmake -S . -B build-v3
cmake --build build-v3 -j
./build-v3/kinopio_example_watch
# In another terminal:
./build-v3/kinopio_example_basic
```

变量只保存在 SDK 内存。断网期间可保留当前值；最后一个副本退出后状态消失。

安装、API、配置和测试说明均在 [Wiki](https://github.com/skyboooox/KinopioHub/wiki/Cpp-ZH)。

问题与反馈：[GitHub Issues](https://github.com/skyboooox/KinopioHub.cpp/issues) · [许可证](LICENSE)

## 消息与请求

```cpp
kinopio::Hub hub("workshop");
hub.connected();
auto battery = hub.var("battery");
battery.set(80);
auto events = battery.sub([](const kinopio::Json &data) { /* consume data */ });
auto responder = battery.handle([battery](const kinopio::Json &) { return battery.get(0); });
battery.pub(81);
auto current = battery.req().get(); // JSON 80; the event does not change RAM state.
hub.drain();
```

`pub/sub/req` 分别转发到 `publish/subscribe/request`。请求操作支持 `ready()`、`cancel()` 与 `get()`；阻塞的 `get()` 应在 SDK 回调之外的应用线程调用。请保留订阅句柄。`get(fallback)` 从同一份本地快照选择当前值或默认值，`watchValue` 观察 optional JSON 当前值。Headers、队列组、通配符订阅、有界多响应与延迟回复见[消息指南](https://github.com/skyboooox/KinopioHub/wiki/Messaging_zh)及 [C++ API](https://github.com/skyboooox/KinopioHub/wiki/Cpp-Api_zh)。
