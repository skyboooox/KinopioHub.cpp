#include "options.hpp"
#include <iostream>

int main() {
    kinopio::Hub hub(example_options("sdk-status"));
    auto stop = hub.watch([](auto status) { std::cout << status.dump() << std::endl; });
    wait_for_exit();
    stop();
}
