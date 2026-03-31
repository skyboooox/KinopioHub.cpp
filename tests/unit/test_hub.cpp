#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <vector>

#include "detail/testing.hpp"

using namespace std::chrono_literals;

TEST_CASE("hub reports state changes through RAII listeners") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setInitialMode(kinopio::transport::FakeController::InitialMode::connected);

  auto hub = kinopio::detail::TestFactory::createHub({}, factory);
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
