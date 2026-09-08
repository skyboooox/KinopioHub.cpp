#include "options.hpp"
#include <iostream>

int main() {
    kinopio::Hub hub(example_options("watch"));
    auto battery = hub.scope("devices").var("battery");
    auto stop = battery.watch([](auto value, auto) {
        std::cout << "Battery: " << (value ? value->dump() : "unset") << std::endl;
    });
    wait_for_exit();
    stop();
}
