#include <kinopio/kinopio.hpp>

int main() {
  kinopio::KinopioOptions options;
  options.serverSelectionMode = kinopio::ServerSelectionMode::ordered;

  kinopio::KinopioHub hub(options);
  return hub.isConnected() ? 0 : 0;
}
