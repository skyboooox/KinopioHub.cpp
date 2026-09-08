#pragma once
#include <kinopio/kinopio.hpp>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <sstream>
#include <thread>

inline kinopio::Json example_options(const char* name) {
    auto options = kinopio::Json{{"name", name}};
    for (const auto* key : {"KINOPIO_EXAMPLE_SERVERS", "KINOPIO_LEAF_SERVERS"}) {
        if (const auto* value = std::getenv(key)) {
            auto urls = kinopio::Json::array();
            std::istringstream input(value);
            for (std::string url; std::getline(input, url, ',');) if (!url.empty()) urls.push_back(url);
            if (std::string(key) == "KINOPIO_LEAF_SERVERS") options["mesh"]["upstreams"] = urls;
            else options["servers"] = urls;
        }
    }
    if (const auto* token = std::getenv("KINOPIO_TOKEN")) options["token"] = token;
    if (const auto* tls = std::getenv("KINOPIO_EXAMPLE_TLS_FIRST"); tls && std::string(tls) == "1") options["tls"]["handshakeFirst"] = true;
    if (const auto* mesh = std::getenv("KINOPIO_MESH"); mesh && std::string(mesh) == "0") options["mesh"] = false;
    return options;
}

inline volatile std::sig_atomic_t example_running = 1;
inline void wait_for_exit() {
    std::signal(SIGINT, [](int) { example_running = 0; });
    while (example_running) std::this_thread::sleep_for(std::chrono::milliseconds(100));
}
