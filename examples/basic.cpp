#include "options.hpp"
#include <iostream>

int main() {
    kinopio::Hub hub(example_options("basic"));
    auto battery = hub.scope("devices").var("battery");
    battery.set(80);
    hub.flush();
    std::cout << "Current value: " << battery.value()->dump() << '\n';
}
