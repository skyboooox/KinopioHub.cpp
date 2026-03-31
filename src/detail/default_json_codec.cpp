#include "detail/default_json_codec.hpp"

#include <array>
#include <string>

#include "kinopio/errors.hpp"
#include "kinopio/types.hpp"

namespace kinopio::detail {
namespace {

bool isValidUtf8(std::span<const std::uint8_t> bytes) {
  std::size_t index = 0;
  while (index < bytes.size()) {
    const auto byte = bytes[index];
    std::size_t remaining = 0;

    if ((byte & 0x80u) == 0) {
      ++index;
      continue;
    }
    if ((byte & 0xE0u) == 0xC0u) {
      remaining = 1;
      if (byte < 0xC2u) {
        return false;
      }
    } else if ((byte & 0xF0u) == 0xE0u) {
      remaining = 2;
    } else if ((byte & 0xF8u) == 0xF0u) {
      remaining = 3;
      if (byte > 0xF4u) {
        return false;
      }
    } else {
      return false;
    }

    if (index + remaining >= bytes.size()) {
      return false;
    }

    for (std::size_t offset = 1; offset <= remaining; ++offset) {
      if ((bytes[index + offset] & 0xC0u) != 0x80u) {
        return false;
      }
    }

    index += remaining + 1;
  }

  return true;
}

}  // namespace

ByteBuffer DefaultJsonCodec::encode(const Payload& payload) const {
  return std::visit(
      [](const auto& value) -> ByteBuffer {
        using ValueType = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<ValueType, std::nullptr_t>) {
          return {};
        } else if constexpr (std::is_same_v<ValueType, nlohmann::json>) {
          const auto dumped = value.dump();
          return ByteBuffer(dumped.begin(), dumped.end());
        } else if constexpr (std::is_same_v<ValueType, std::string>) {
          return ByteBuffer(value.begin(), value.end());
        } else {
          return value;
        }
      },
      static_cast<const Payload::Base&>(payload));
}

Payload DefaultJsonCodec::decode(std::span<const std::uint8_t> bytes) const {
  if (bytes.empty()) {
    return nullptr;
  }

  if (!isValidUtf8(bytes)) {
    return ByteBuffer(bytes.begin(), bytes.end());
  }

  const std::string text(bytes.begin(), bytes.end());

  try {
    return nlohmann::json::parse(text);
  } catch (const nlohmann::json::parse_error&) {
    return text;
  } catch (const std::exception& error) {
    throw CodecError(std::string("Failed to decode payload: ") + error.what());
  }
}

}  // namespace kinopio::detail
