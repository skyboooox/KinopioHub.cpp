#include <kinopio/kinopio.hpp>
#include <iostream>

int main() {
    const kinopio::Json options{{"mesh", false}, {"servers", kinopio::Json::array()}, {"discovery", false}};
    {
        kinopio::Hub hub(options);
        auto battery = hub.scope("devices").var("battery");
        for (int value : {80, 60, 40}) battery.set(value);
        std::cout << "Offline RAM value: " << battery.value()->dump() << '\n';
    }
    kinopio::Hub fresh(options);
    std::cout << "New instance has a value: " << std::boolalpha
              << fresh.scope("devices").var("battery").value().has_value() << '\n';
}
