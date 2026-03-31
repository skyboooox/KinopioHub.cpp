#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>

#include <nlohmann/json.hpp>

#include "kinopio/kinopio.hpp"

using namespace std::chrono_literals;

namespace {

std::string resolveServer() {
  if (const char* value = std::getenv("KINOPIO_NATS_URL")) {
    return value;
  }
  return "nats://demo.nats.io:4222";
}

std::string uniquePrefix() {
  static std::atomic_uint64_t counter{0};
  return "kinopio.cpp.integration." + std::to_string(++counter) + "." +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
}

kinopio::KinopioHub connectHub(bool noEcho = false) {
  kinopio::KinopioOptions options;
  options.servers = {resolveServer()};
  options.noEcho = noEcho;
  kinopio::KinopioHub hub(options);
  try {
    hub.connected(5s);
  } catch (const std::exception& error) {
    SKIP(error.what());
  }
  return hub;
}

}  // namespace

TEST_CASE("integration pub sub works across hubs", "[integration]") {
  auto publisher = connectHub();
  auto subscriber = connectHub();

  const auto prefix = uniquePrefix();
  auto out = publisher.getScope(prefix).getVariable("messages");
  auto in = subscriber.getScope(prefix).getVariable("messages");

  std::mutex mutex;
  std::condition_variable cv;
  std::optional<nlohmann::json> received;

  auto subscription = in.sub([&](const kinopio::Payload& payload, const kinopio::MessageMetadata&) {
    {
      std::scoped_lock lock(mutex);
      received = std::get<nlohmann::json>(static_cast<const kinopio::Payload::Base&>(payload));
    }
    cv.notify_all();
  });

  out.pub(nlohmann::json{{"message", "hello"}});

  std::unique_lock lock(mutex);
  REQUIRE(cv.wait_for(lock, 3s, [&received]() { return received.has_value(); }));
  CHECK(received->at("message") == "hello");
}

TEST_CASE("integration request reply and serve work", "[integration]") {
  auto server = connectHub();
  auto client = connectHub();

  const auto prefix = uniquePrefix();
  auto serviceVar = server.getScope(prefix).getVariable("calculator");
  auto clientVar = client.getScope(prefix).getVariable("calculator");

  auto service = serviceVar.serve([](const kinopio::Payload& payload, const kinopio::MessageMetadata&) -> kinopio::Payload {
    const auto& json = std::get<nlohmann::json>(static_cast<const kinopio::Payload::Base&>(payload));
    return nlohmann::json{{"result", json.at("a").get<int>() + json.at("b").get<int>()}};
  });

  std::this_thread::sleep_for(250ms);
  const auto response = clientVar.req(nlohmann::json{{"a", 7}, {"b", 9}}, kinopio::RequestOptions{3s});
  CHECK(std::get<nlohmann::json>(static_cast<const kinopio::Payload::Base&>(response)).at("result") == 16);

  service.unsubscribe();
}

TEST_CASE("integration reconnect and noEcho keep subscriptions alive", "[integration]") {
  auto self = connectHub(true);
  auto peer = connectHub();

  const auto prefix = uniquePrefix();
  auto selfVar = self.getScope(prefix).getVariable("events");
  auto peerVar = peer.getScope(prefix).getVariable("events");

  std::mutex mutex;
  std::condition_variable cv;
  std::size_t callbackCount = 0;

  auto subscription = selfVar.sub([&](const kinopio::Payload&, const kinopio::MessageMetadata&) {
    {
      std::scoped_lock lock(mutex);
      ++callbackCount;
    }
    cv.notify_all();
  });

  selfVar.pub(nlohmann::json{{"source", "self"}});
  std::this_thread::sleep_for(300ms);
  {
    std::scoped_lock lock(mutex);
    CHECK(callbackCount == 0);
  }

  peerVar.pub(nlohmann::json{{"source", "peer-1"}});
  {
    std::unique_lock lock(mutex);
    REQUIRE(cv.wait_for(lock, 3s, [&callbackCount]() { return callbackCount >= 1; }));
  }

  CHECK_NOTHROW(self.reconnect());
  CHECK_NOTHROW(self.connected(5s));
  std::this_thread::sleep_for(1s);

  bool reconnectedFlowWorked = false;
  for (int attempt = 0; attempt < 5 && !reconnectedFlowWorked; ++attempt) {
    peerVar.pub(nlohmann::json{{"source", "peer-2"}, {"attempt", attempt}});
    std::unique_lock lock(mutex);
    reconnectedFlowWorked = cv.wait_for(lock, 1500ms, [&callbackCount]() { return callbackCount >= 2; });
  }
  REQUIRE(reconnectedFlowWorked);

  subscription.unsubscribe();
}
