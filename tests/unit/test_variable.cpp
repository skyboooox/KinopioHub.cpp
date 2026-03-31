#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstddef>
#include <vector>

#include <nlohmann/json.hpp>

#include "detail/testing.hpp"

using namespace std::chrono_literals;

namespace {

const auto& payloadBase(const kinopio::Payload& payload) {
  return static_cast<const kinopio::Payload::Base&>(payload);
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
