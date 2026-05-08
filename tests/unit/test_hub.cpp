#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <thread>
#include <vector>

#include "detail/testing.hpp"

using namespace std::chrono_literals;

namespace {

kinopio::transport::ConnectionSnapshot waitForActiveServer(
    const std::shared_ptr<kinopio::detail::HubImpl>& impl,
    std::string_view expectedServer,
    std::chrono::milliseconds timeout = 250ms) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    const auto snapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
    if (snapshot.connectedUrl && *snapshot.connectedUrl == expectedServer) {
      return snapshot;
    }
    std::this_thread::sleep_for(5ms);
  }
  return kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
}

}  // namespace

TEST_CASE("hub reports state changes through RAII listeners") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setInitialMode(kinopio::transport::FakeController::InitialMode::connected);

  auto hub = kinopio::detail::TestFactory::createHub({}, factory);
  REQUIRE_NOTHROW(hub.connected(100ms));
  std::vector<kinopio::KinopioState> states;

  auto listener = hub.onStateChange([&states](kinopio::KinopioState state) { states.push_back(state); });

  controller->triggerDisconnected();
  controller->triggerReconnect();
  listener.cancel();
  controller->triggerDisconnected();

  REQUIRE(states.size() >= 3);
  CHECK(states[0] == kinopio::KinopioState::disconnected);
  CHECK(states[1] == kinopio::KinopioState::connecting);
  CHECK(states[2] == kinopio::KinopioState::connected);
}

TEST_CASE("hub connected timeout and recovery work with fake transport") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setInitialMode(kinopio::transport::FakeController::InitialMode::connecting);

  auto hub = kinopio::detail::TestFactory::createHub({}, factory);

  REQUIRE_THROWS_AS(hub.connected(20ms), kinopio::TimeoutError);

  controller->triggerConnected();
  CHECK_NOTHROW(hub.connected(100ms));
  CHECK(hub.isConnected());
}

TEST_CASE("hub surfaces transport errors and dispose is idempotent") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setInitialMode(kinopio::transport::FakeController::InitialMode::error);

  auto hub = kinopio::detail::TestFactory::createHub({}, factory);
  REQUIRE_THROWS_AS(hub.connected(20ms), kinopio::ConnectionError);

  hub.dispose();
  hub.dispose();
  CHECK(hub.state() == kinopio::KinopioState::disconnected);
}

TEST_CASE("single-server default mode skips probe fanout") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  kinopio::KinopioOptions options;
  options.servers = {"nats://solo:4222"};

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  REQUIRE_NOTHROW(hub.connected(100ms));

  const auto created = factory->createdServerLists();
  REQUIRE(created.size() == 1);
  CHECK(created.back() == std::vector<std::string>{"nats://solo:4222"});
}

TEST_CASE("default latency mode ranks healthy servers by RTT and leaves failed probes last") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setServerRoundTripTime("nats://slow:4222", 20ms);
  controller->setServerRoundTripTime("nats://fast:4222", 2ms);
  controller->setServerInitialMode(
      "nats://down:4222",
      kinopio::transport::FakeController::InitialMode::error,
      "probe failed");

  kinopio::KinopioOptions options;
  options.servers = {
      "nats://slow:4222",
      "nats://down:4222",
      "nats://fast:4222",
  };

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  REQUIRE_NOTHROW(hub.connected(100ms));

  const auto created = factory->createdServerLists();
  REQUIRE(created.size() == 4);
  CHECK(created.back() == std::vector<std::string>{
      "nats://fast:4222",
      "nats://slow:4222",
      "nats://down:4222",
  });

  const auto snapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://fast:4222");
  REQUIRE(snapshot.roundTripTime.has_value());
  CHECK(*snapshot.roundTripTime == 2ms);
}

TEST_CASE("latency mode falls back to original input order when all probes fail") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setServerInitialMode(
      "nats://alpha:4222",
      kinopio::transport::FakeController::InitialMode::error,
      "alpha down");
  controller->setServerInitialMode(
      "nats://beta:4222",
      kinopio::transport::FakeController::InitialMode::error,
      "beta down");

  kinopio::KinopioOptions options;
  options.servers = {
      "nats://alpha:4222",
      "nats://beta:4222",
  };

  auto hub = kinopio::detail::TestFactory::createHub(options, factory);
  REQUIRE_THROWS_AS(hub.connected(100ms), kinopio::ConnectionError);

  const auto created = factory->createdServerLists();
  REQUIRE(created.size() == 3);
  CHECK(created.back() == options.servers);
}

TEST_CASE("ordered mode and legacy noRandomize=true preserve input order without probes") {
  auto orderedFactory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  kinopio::KinopioOptions orderedOptions;
  orderedOptions.servers = {
      "nats://first:4222",
      "nats://second:4222",
      "nats://third:4222",
  };
  orderedOptions.serverSelectionMode = kinopio::ServerSelectionMode::ordered;

  auto orderedImpl = kinopio::detail::TestFactory::createHubImpl(orderedOptions, orderedFactory);
  auto orderedHub = kinopio::detail::TestFactory::createHub(orderedImpl);
  REQUIRE_NOTHROW(orderedHub.connected(100ms));

  auto created = orderedFactory->createdServerLists();
  REQUIRE(created.size() == 1);
  CHECK(created.back() == orderedOptions.servers);

  auto legacyFactory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  kinopio::KinopioOptions legacyOptions;
  legacyOptions.servers = orderedOptions.servers;
  legacyOptions.noRandomize = true;

  auto legacyImpl = kinopio::detail::TestFactory::createHubImpl(legacyOptions, legacyFactory);
  auto legacyHub = kinopio::detail::TestFactory::createHub(legacyImpl);
  REQUIRE_NOTHROW(legacyHub.connected(100ms));

  created = legacyFactory->createdServerLists();
  REQUIRE(created.size() == 1);
  CHECK(created.back() == legacyOptions.servers);
}

TEST_CASE("random mode and legacy noRandomize=false reshuffle per reconnect cycle without probes") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  kinopio::KinopioOptions options;
  options.servers = {
      "nats://a:4222",
      "nats://b:4222",
      "nats://c:4222",
  };
  options.serverSelectionMode = kinopio::ServerSelectionMode::random;

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  REQUIRE_NOTHROW(hub.connected(100ms));
  REQUIRE(factory->createdServerLists().size() == 1);

  kinopio::detail::TestFactory::setRandomSeed(impl, 7);
  factory->resetCreateLog();
  REQUIRE_NOTHROW(hub.reconnect());

  auto created = factory->createdServerLists();
  REQUIRE(created.size() == 1);
  CHECK(created.back() == std::vector<std::string>{
      "nats://c:4222",
      "nats://b:4222",
      "nats://a:4222",
  });

  auto legacyFactory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  kinopio::KinopioOptions legacyOptions;
  legacyOptions.servers = options.servers;
  legacyOptions.noRandomize = false;

  auto legacyImpl = kinopio::detail::TestFactory::createHubImpl(legacyOptions, legacyFactory);
  auto legacyHub = kinopio::detail::TestFactory::createHub(legacyImpl);
  REQUIRE_NOTHROW(legacyHub.connected(100ms));

  kinopio::detail::TestFactory::setRandomSeed(legacyImpl, 7);
  legacyFactory->resetCreateLog();
  REQUIRE_NOTHROW(legacyHub.reconnect());

  created = legacyFactory->createdServerLists();
  REQUIRE(created.size() == 1);
  CHECK(created.back() == std::vector<std::string>{
      "nats://c:4222",
      "nats://b:4222",
      "nats://a:4222",
  });
}

TEST_CASE("latency mode re-probes before explicit reconnect") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setServerRoundTripTime("nats://slow:4222", 5ms);
  controller->setServerRoundTripTime("nats://fast:4222", 15ms);

  kinopio::KinopioOptions options;
  options.servers = {
      "nats://slow:4222",
      "nats://fast:4222",
  };

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  REQUIRE_NOTHROW(hub.connected(100ms));

  auto snapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://slow:4222");

  controller->setServerRoundTripTime("nats://slow:4222", 30ms);
  controller->setServerRoundTripTime("nats://fast:4222", 1ms);
  factory->resetCreateLog();

  REQUIRE_NOTHROW(hub.reconnect());

  const auto created = factory->createdServerLists();
  REQUIRE(created.size() == 3);
  CHECK(created.back() == std::vector<std::string>{
      "nats://fast:4222",
      "nats://slow:4222",
  });

  snapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://fast:4222");
}

TEST_CASE("latency background maintenance switches to a better server without disconnecting the hub") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setServerRoundTripTime("nats://slow:4222", 5ms);
  controller->setServerRoundTripTime("nats://fast:4222", 45ms);

  kinopio::KinopioOptions options;
  options.servers = {
      "nats://slow:4222",
      "nats://fast:4222",
  };

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  kinopio::detail::TestFactory::setLatencyMaintenanceConfig(impl, std::chrono::hours{1}, 30ms);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  REQUIRE_NOTHROW(hub.connected(100ms));

  std::vector<kinopio::KinopioState> states;
  auto listener = hub.onStateChange([&states](kinopio::KinopioState state) { states.push_back(state); });

  auto snapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://slow:4222");

  controller->setServerRoundTripTime("nats://slow:4222", 80ms);
  controller->setServerRoundTripTime("nats://fast:4222", 5ms);
  factory->resetCreateLog();

  kinopio::detail::TestFactory::requestLatencyMaintenance(impl);

  snapshot = waitForActiveServer(impl, "nats://fast:4222");
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://fast:4222");

  const auto created = factory->createdServerLists();
  REQUIRE(created.size() == 3);
  CHECK(created.back() == std::vector<std::string>{
      "nats://fast:4222",
      "nats://slow:4222",
  });
  CHECK(std::none_of(states.begin(), states.end(), [](kinopio::KinopioState state) {
    return state == kinopio::KinopioState::disconnected;
  }));

  listener.cancel();
}

TEST_CASE("latency background maintenance suppresses small RTT improvements") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setServerRoundTripTime("nats://slow:4222", 5ms);
  controller->setServerRoundTripTime("nats://fast:4222", 20ms);

  kinopio::KinopioOptions options;
  options.servers = {
      "nats://slow:4222",
      "nats://fast:4222",
  };

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  kinopio::detail::TestFactory::setLatencyMaintenanceConfig(impl, std::chrono::hours{1}, 30ms);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  REQUIRE_NOTHROW(hub.connected(100ms));

  controller->setServerRoundTripTime("nats://slow:4222", 22ms);
  controller->setServerRoundTripTime("nats://fast:4222", 5ms);
  factory->resetCreateLog();

  kinopio::detail::TestFactory::requestLatencyMaintenance(impl);
  std::this_thread::sleep_for(50ms);

  const auto snapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://slow:4222");

  const auto created = factory->createdServerLists();
  REQUIRE(created.size() == 2);
  CHECK(created.front() == std::vector<std::string>{"nats://slow:4222"});
  CHECK(created.back() == std::vector<std::string>{"nats://fast:4222"});
}
