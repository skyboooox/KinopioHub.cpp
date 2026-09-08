# KinopioHub.cpp

项目版本：**3.0.0**（尚未发布）。

[English](README.md) · [Wiki](https://github.com/skyboooox/KinopioHub/wiki/Cpp-ZH)

基于官方 NATS C 客户端的 C++20 云变量 SDK，提供自动局域网节点、稳定变量句柄和 RAII 资源管理。

尚未发布的 v3 重写版。需要 CMake 3.24+、C++20 编译器、OpenSSL 和 libcurl。已在 macOS ARM64 验证；Linux 待运行验证，Windows 尚未实现。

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
