#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

#include "kinopio/kinopio.hpp"

namespace {

std::string resolveServer() {
  if (const char* value = std::getenv("KINOPIO_NATS_URL")) {
    return value;
  }
  return "nats://demo.nats.io:4222";
}

}  // namespace

int main() {
  kinopio::KinopioOptions options;
  options.servers = {resolveServer()};

  kinopio::KinopioHub hub(options);
  hub.connected(std::chrono::seconds(5));

  std::cout << "Connected to " << options.servers.front() << '\n';
  std::cout << "Is connected: " << (hub.isConnected() ? "yes" : "no") << '\n';

  // Keep connection alive for 3 seconds like JS example
  std::this_thread::sleep_for(std::chrono::seconds(3));

  std::cout << "Disconnecting...\n";
  hub.dispose();
  std::cout << "Disconnected gracefully\n";
  return 0;
}
