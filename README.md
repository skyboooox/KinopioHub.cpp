# KinopioHub.cpp

Project version: **3.0.0** (not yet released).

[简体中文](README_CN.md) · [Wiki](https://github.com/skyboooox/KinopioHub/wiki/Cpp)

A C++20 SDK for shared current JSON values, using the official NATS C client. Automatic LAN nodes, stable variable handles and RAII cleanup.

Unpublished v3 rewrite. Requires CMake 3.24+, a C++20 compiler, OpenSSL and libcurl. Tested on macOS ARM64; Linux runtime validation is pending and Windows is not implemented.

## Get started

Run from this repository:

```sh
cmake -S . -B build-v3
cmake --build build-v3 -j
./build-v3/kinopio_example_watch
# In another terminal:
./build-v3/kinopio_example_basic
```

Variables live in SDK memory. A running instance retains state while offline; when the last copy exits, its state disappears.

Installation, API, configuration and test instructions are in the [Wiki](https://github.com/skyboooox/KinopioHub/wiki/Cpp).

Issues and feedback：[GitHub Issues](https://github.com/skyboooox/KinopioHub.cpp/issues) · [License](LICENSE)
