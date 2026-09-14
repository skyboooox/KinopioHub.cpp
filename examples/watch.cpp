#include "options.hpp"
#include <iostream>

int main() {
    kinopio::Hub hub("demo", example_options());
    auto battery = hub.var("battery");
    auto stop = battery.watch([](auto value, auto) {
        std::cout << "Battery: " << (value ? value->dump() : "unset") << std::endl;
    });
    wait_for_exit();
    stop();
}
