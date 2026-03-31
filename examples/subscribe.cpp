#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

#include <nlohmann/json.hpp>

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

  auto messages = hub.getScope("chat").getVariable("messages");
  auto subscription = messages.sub([](const kinopio::Payload& payload, const kinopio::MessageMetadata& metadata) {
    if (const auto* json = std::get_if<nlohmann::json>(&payload)) {
      auto it = json->find("user");
      auto msgIt = json->find("message");
      auto tsIt = json->find("timestamp");

      if (it != json->end() && msgIt != json->end() && tsIt != json->end()) {
        std::cout << "Received message: {\n";
        std::cout << "  from: " << it->get<std::string>() << ",\n";
        std::cout << "  content: " << msgIt->get<std::string>() << ",\n";
        std::cout << "  time: " << tsIt->get<int64_t>() << "\n";
        std::cout << "}\n";
      }

      auto typeIt = json->find("type");
      if (typeIt != json->end() && typeIt->get<std::string>() == "warning") {
        std::cout << "Warning message detected!\n";
      }
    }
  });

  std::cout << "Subscription active. Waiting for messages...\n";
  std::cout << "Run publish.cpp in another terminal to see messages\n";

  std::this_thread::sleep_for(std::chrono::seconds(10));

  subscription.unsubscribe();
  hub.dispose();
  return 0;
}
