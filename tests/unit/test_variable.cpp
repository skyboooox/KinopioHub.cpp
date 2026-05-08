#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstddef>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "detail/testing.hpp"

using namespace std::chrono_literals;

namespace {

const auto& payloadBase(const kinopio::Payload& payload) {
  return static_cast<const kinopio::Payload::Base&>(payload);
}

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

TEST_CASE("scope and variable handles preserve identity and cache latest value") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto hub = kinopio::detail::TestFactory::createHub({}, factory);

  auto first = hub.getScope("chat").getVariable("messages");
  auto second = hub.getScope("chat").getVariable("messages");

  REQUIRE(first.subject() == "chat.messages");
  REQUIRE(second.subject() == "chat.messages");

  first.pub(nlohmann::json{{"text", "hello"}});

  REQUIRE(second.value().has_value());
  REQUIRE(std::holds_alternative<nlohmann::json>(payloadBase(*second.value())));
  CHECK(std::get<nlohmann::json>(payloadBase(*second.value())).at("text") == "hello");
}

TEST_CASE("variable suppresses duplicate publishes by serialized bytes") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto hub = kinopio::detail::TestFactory::createHub({}, factory);
  auto variable = hub.getScope("chat").getVariable("messages");

  std::vector<nlohmann::json> received;
  auto subscription = variable.sub([&received](const kinopio::Payload& payload, const kinopio::MessageMetadata&) {
    received.push_back(std::get<nlohmann::json>(payloadBase(payload)));
  });

  variable.pub(nlohmann::json{{"value", 1}});
  variable.pub(nlohmann::json{{"value", 1}});
  variable.pub(nlohmann::json{{"value", 2}});

  REQUIRE(received.size() == 2);
  CHECK(received[0].at("value") == 1);
  CHECK(received[1].at("value") == 2);

  subscription.unsubscribe();
}

TEST_CASE("request reply and service error wrapping preserve JS semantics") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto hub = kinopio::detail::TestFactory::createHub({}, factory);
  auto variable = hub.getScope("math").getVariable("calculator");

  auto service = variable.serve([](const kinopio::Payload& payload, const kinopio::MessageMetadata&) -> kinopio::Payload {
    const auto& request = std::get<nlohmann::json>(payloadBase(payload));
    if (request.at("op") == "explode") {
      throw std::runtime_error("boom");
    }
    return nlohmann::json{{"result", request.at("a").get<int>() + request.at("b").get<int>()}};
  });

  const auto success = variable.req(nlohmann::json{{"op", "add"}, {"a", 4}, {"b", 5}});
  REQUIRE(std::holds_alternative<nlohmann::json>(payloadBase(success)));
  CHECK(std::get<nlohmann::json>(payloadBase(success)).at("result") == 9);

  const auto failure = variable.req(nlohmann::json{{"op", "explode"}});
  REQUIRE(std::holds_alternative<nlohmann::json>(payloadBase(failure)));
  CHECK(std::get<nlohmann::json>(payloadBase(failure)).at("error") == true);
  CHECK(std::get<nlohmann::json>(payloadBase(failure)).at("message") == "boom");

  service.unsubscribe();
}

TEST_CASE("subscription RAII and disposed variable stop callbacks") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto hub = kinopio::detail::TestFactory::createHub({}, factory);
  auto variable = hub.getScope("chat").getVariable("messages");

  std::size_t callbackCount = 0;
  auto subscription = variable.sub([&callbackCount](const kinopio::Payload&, const kinopio::MessageMetadata&) {
    ++callbackCount;
  });

  variable.pub(nlohmann::json{{"value", 1}});
  subscription.unsubscribe();
  variable.pub(nlohmann::json{{"value", 2}});

  CHECK(callbackCount == 1);

  auto service = variable.serve([](const kinopio::Payload&, const kinopio::MessageMetadata&) -> kinopio::Payload {
    return nlohmann::json{{"ok", true}};
  });
  service.unsubscribe();

  variable.dispose();
  REQUIRE_THROWS_AS(variable.pub(nlohmann::json{{"value", 3}}), kinopio::DisposedError);
}

TEST_CASE("variable propagates request errors from transport") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  auto hub = kinopio::detail::TestFactory::createHub({}, factory);
  auto variable = hub.getScope("chat").getVariable("messages");

  controller->setNoRespondersNextRequest(true);
  REQUIRE_THROWS_AS(variable.req(nlohmann::json{{"ping", true}}, kinopio::RequestOptions{50ms}), kinopio::NoRespondersError);
}

TEST_CASE("hub-level registrations survive active connection replacement") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();

  kinopio::KinopioOptions initialOptions;
  initialOptions.servers = {"nats://server-a:4222"};

  auto impl = kinopio::detail::TestFactory::createHubImpl(initialOptions, factory);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  auto messages = hub.getScope("chat").getVariable("messages");
  auto calculator = hub.getScope("math").getVariable("calculator");

  std::vector<nlohmann::json> received;
  auto subscription = messages.sub([&received](const kinopio::Payload& payload, const kinopio::MessageMetadata&) {
    received.push_back(std::get<nlohmann::json>(payloadBase(payload)));
  });

  auto service = calculator.serve([](const kinopio::Payload& payload, const kinopio::MessageMetadata&) -> kinopio::Payload {
    return nlohmann::json{{"echo", std::get<nlohmann::json>(payloadBase(payload)).at("value")}};
  });

  messages.pub(nlohmann::json{{"value", 1}});
  const auto firstReply = calculator.req(nlohmann::json{{"value", 1}});
  REQUIRE(std::get<nlohmann::json>(payloadBase(firstReply)).at("echo") == 1);

  const auto firstSnapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(firstSnapshot.connectedUrl.has_value());
  CHECK(*firstSnapshot.connectedUrl == "nats://server-a:4222");

  kinopio::KinopioOptions replacementOptions;
  replacementOptions.servers = {"nats://server-b:4222"};
  kinopio::detail::TestFactory::replaceActiveConnection(impl, replacementOptions);

  const auto secondSnapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(secondSnapshot.connectedUrl.has_value());
  CHECK(*secondSnapshot.connectedUrl == "nats://server-b:4222");

  messages.pub(nlohmann::json{{"value", 2}});
  const auto secondReply = calculator.req(nlohmann::json{{"value", 2}});

  REQUIRE(received.size() == 2);
  CHECK(received[0].at("value") == 1);
  CHECK(received[1].at("value") == 2);
  REQUIRE(messages.value().has_value());
  CHECK(std::get<nlohmann::json>(payloadBase(*messages.value())).at("value") == 2);
  CHECK(std::get<nlohmann::json>(payloadBase(secondReply)).at("echo") == 2);

  service.unsubscribe();
  subscription.unsubscribe();
}

TEST_CASE("value tracking subscriptions and services survive background latency switching") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setServerRoundTripTime("nats://server-a:4222", 5ms);
  controller->setServerRoundTripTime("nats://server-b:4222", 45ms);

  kinopio::KinopioOptions options;
  options.servers = {
      "nats://server-a:4222",
      "nats://server-b:4222",
  };

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  kinopio::detail::TestFactory::setLatencyMaintenanceConfig(impl, std::chrono::hours{1}, 30ms);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  auto messages = hub.getScope("chat").getVariable("messages");
  auto calculator = hub.getScope("math").getVariable("calculator");

  std::vector<nlohmann::json> received;
  auto subscription = messages.sub([&received](const kinopio::Payload& payload, const kinopio::MessageMetadata&) {
    received.push_back(std::get<nlohmann::json>(payloadBase(payload)));
  });

  auto service = calculator.serve([](const kinopio::Payload& payload, const kinopio::MessageMetadata&) -> kinopio::Payload {
    return nlohmann::json{{"echo", std::get<nlohmann::json>(payloadBase(payload)).at("value")}};
  });

  messages.pub(nlohmann::json{{"value", 1}});
  const auto firstReply = calculator.req(nlohmann::json{{"value", 1}});
  REQUIRE(std::get<nlohmann::json>(payloadBase(firstReply)).at("echo") == 1);

  auto snapshot = kinopio::detail::TestFactory::activeConnectionSnapshot(impl);
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://server-a:4222");

  controller->setServerRoundTripTime("nats://server-a:4222", 80ms);
  controller->setServerRoundTripTime("nats://server-b:4222", 5ms);
  kinopio::detail::TestFactory::requestLatencyMaintenance(impl);

  snapshot = waitForActiveServer(impl, "nats://server-b:4222");
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://server-b:4222");

  messages.pub(nlohmann::json{{"value", 2}});
  const auto secondReply = calculator.req(nlohmann::json{{"value", 2}});

  REQUIRE(received.size() == 2);
  CHECK(received[0].at("value") == 1);
  CHECK(received[1].at("value") == 2);
  REQUIRE(messages.value().has_value());
  CHECK(std::get<nlohmann::json>(payloadBase(*messages.value())).at("value") == 2);
  CHECK(std::get<nlohmann::json>(payloadBase(secondReply)).at("echo") == 2);

  service.unsubscribe();
  subscription.unsubscribe();
}

TEST_CASE("hot-switch replay window can briefly duplicate external subscription delivery") {
  auto factory = std::make_shared<kinopio::transport::FakeConnectionFactory>();
  auto controller = factory->controller();
  controller->setServerRoundTripTime("nats://server-a:4222", 5ms);
  controller->setServerRoundTripTime("nats://server-b:4222", 45ms);

  kinopio::KinopioOptions options;
  options.servers = {
      "nats://server-a:4222",
      "nats://server-b:4222",
  };

  auto impl = kinopio::detail::TestFactory::createHubImpl(options, factory);
  kinopio::detail::TestFactory::setLatencyMaintenanceConfig(impl, std::chrono::hours{1}, 30ms);
  auto hub = kinopio::detail::TestFactory::createHub(impl);
  auto publisherHub = kinopio::detail::TestFactory::createHub({}, factory);
  REQUIRE_NOTHROW(publisherHub.connected(100ms));

  auto messages = hub.getScope("chat").getVariable("messages");
  auto publisherMessages = publisherHub.getScope("chat").getVariable("messages");

  std::vector<nlohmann::json> received;
  auto subscription = messages.sub([&received](const kinopio::Payload& payload, const kinopio::MessageMetadata&) {
    received.push_back(std::get<nlohmann::json>(payloadBase(payload)));
  });

  kinopio::detail::TestFactory::setBeforePromoteCandidateHook(impl, [&publisherMessages]() {
    publisherMessages.pub(nlohmann::json{{"value", "during-switch"}});
  });

  controller->setServerRoundTripTime("nats://server-a:4222", 80ms);
  controller->setServerRoundTripTime("nats://server-b:4222", 5ms);
  kinopio::detail::TestFactory::requestLatencyMaintenance(impl);

  auto snapshot = waitForActiveServer(impl, "nats://server-b:4222");
  REQUIRE(snapshot.connectedUrl.has_value());
  CHECK(*snapshot.connectedUrl == "nats://server-b:4222");

  kinopio::detail::TestFactory::setBeforePromoteCandidateHook(impl, {});
  publisherMessages.pub(nlohmann::json{{"value", "after-switch"}});

  REQUIRE(received.size() == 3);
  CHECK(received[0].at("value") == "during-switch");
  CHECK(received[1].at("value") == "during-switch");
  CHECK(received[2].at("value") == "after-switch");
  REQUIRE(messages.value().has_value());
  CHECK(std::get<nlohmann::json>(payloadBase(*messages.value())).at("value") == "after-switch");

  subscription.unsubscribe();
}
