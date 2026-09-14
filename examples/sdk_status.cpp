#include "options.hpp"
#include <iostream>

int main() {
    kinopio::Hub hub("demo", example_options());
    auto stop = hub.watch([](auto status) { std::cout << status.dump() << std::endl; });
    wait_for_exit();
    stop();
}
