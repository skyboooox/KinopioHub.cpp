#include <chrono>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "kinopio/kinopio.hpp"
#include "kinopio/leaf.hpp"

namespace {

std::vector<std::string> splitUrls(const char* value) {
  if (value == nullptr) {
    return {};
  }

  std::vector<std::string> urls;
  std::stringstream stream(value);
  std::string item;
  while (std::getline(stream, item, ',')) {
    if (!item.empty()) {
      urls.push_back(item);
    }
  }
  return urls;
}

const auto& payloadBase(const kinopio::Payload& payload) {
  return static_cast<const kinopio::Payload::Base&>(payload);
}

}  // namespace

int main() {
  kinopio::leaf::LeafRuntimeOptions runtimeOptions;
  runtimeOptions.upstreamLeafUrls = splitUrls(std::getenv("KINOPIO_LEAF_UPSTREAM_URLS"));

  auto runtime = kinopio::leaf::startLeafNode(runtimeOptions);
  auto snapshot = runtime.snapshot();

  std::cout << "Resolved nats-server: " << snapshot.resolvedBinary << '\n';
  std::cout << "Client URL: " << snapshot.clientUrl << '\n';
  std::cout << "Monitoring URL: " << snapshot.monitoringUrl << '\n';
  std::cout << "Leaf URL: " << snapshot.leafListenUrl << '\n';
  std::cout << "CA file: " << snapshot.tls.caCertificateFile << '\n';
  std::cout << "Local ready: " << std::boolalpha << snapshot.localReady << '\n';
  std::cout << "Bridge ready: " << std::boolalpha << snapshot.bridgeReady << '\n';

  kinopio::KinopioOptions hubOptions;
  hubOptions.servers = {snapshot.clientUrl};

  kinopio::KinopioHub hub(hubOptions);
  hub.connected(std::chrono::seconds{2});

  auto variable = hub.getScope("demo").getVariable("leaf");
  bool received = false;
  auto subscription = variable.sub([&received](const kinopio::Payload& payload, const kinopio::MessageMetadata&) {
    const auto& json = std::get<nlohmann::json>(payloadBase(payload));
    std::cout << "Received payload: " << json.dump() << '\n';
    received = json.at("ok").get<bool>();
  });

  variable.pub(nlohmann::json{{"ok", true}});
  std::this_thread::sleep_for(std::chrono::milliseconds{100});

  runtime.stop();
  return received ? 0 : 1;
}
