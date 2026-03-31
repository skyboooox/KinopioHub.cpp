#include <catch2/catch_test_macros.hpp>

#include <nlohmann/json.hpp>

#include "detail/default_json_codec.hpp"

using kinopio::ByteBuffer;
using kinopio::Payload;

namespace {

const auto& payloadBase(const Payload& payload) {
  return static_cast<const Payload::Base&>(payload);
}

}  // namespace

TEST_CASE("default codec round-trips json") {
  kinopio::detail::DefaultJsonCodec codec;

  const Payload payload = nlohmann::json{{"message", "hello"}, {"count", 3}};
  const auto bytes = codec.encode(payload);
  const auto decoded = codec.decode(bytes);

  REQUIRE(std::holds_alternative<nlohmann::json>(payloadBase(decoded)));
  CHECK(std::get<nlohmann::json>(payloadBase(decoded)).at("message") == "hello");
  CHECK(std::get<nlohmann::json>(payloadBase(decoded)).at("count") == 3);
}

TEST_CASE("default codec distinguishes string and binary payloads") {
  kinopio::detail::DefaultJsonCodec codec;

  const auto decodedString = codec.decode(codec.encode(std::string("plain-text")));
  REQUIRE(std::holds_alternative<std::string>(payloadBase(decodedString)));
  CHECK(std::get<std::string>(payloadBase(decodedString)) == "plain-text");

  const ByteBuffer binary{0xFFu, 0x00u, 0xA5u};
  const auto decodedBinary = codec.decode(binary);
  REQUIRE(std::holds_alternative<ByteBuffer>(payloadBase(decodedBinary)));
  CHECK(std::get<ByteBuffer>(payloadBase(decodedBinary)) == binary);
}

TEST_CASE("default codec preserves empty payload as null") {
  kinopio::detail::DefaultJsonCodec codec;

  const auto encoded = codec.encode(nullptr);
  CHECK(encoded.empty());

  const auto decoded = codec.decode(encoded);
  REQUIRE(std::holds_alternative<std::nullptr_t>(payloadBase(decoded)));
}
