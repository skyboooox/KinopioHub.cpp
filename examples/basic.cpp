#include "options.hpp"
#include <iostream>

int main() {
    kinopio::Hub hub("demo", example_options());
    auto battery = hub.var("battery");
    battery.set(80);
    hub.flush();
    std::cout << "Current value: " << battery.value()->dump() << '\n';
}
