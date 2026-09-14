#include "options.hpp"
#include <iostream>
int main() {
  kinopio::Hub hub("workshop", example_options());
  hub.connected();
  auto battery = hub.var("battery");
  battery.set(80);
  auto events = battery.sub([](const kinopio::Json &data) {
    std::cout << "Event: " << data.dump() << '\n';
  });
  auto responder = battery.handle([battery](const kinopio::Json &) {
    return battery.get(0);
  });
  battery.pub(81);
  std::cout << "Current battery: " << battery.req().get().dump() << '\n';
  hub.drain();
}
