#pragma once

#include "kinopio/codec.hpp"
#include "kinopio/types.hpp"

namespace kinopio::detail {

class DefaultJsonCodec final : public Codec {
public:
  [[nodiscard]] ByteBuffer encode(const Payload& payload) const override;
  [[nodiscard]] Payload decode(std::span<const std::uint8_t> bytes) const override;
};

}  // namespace kinopio::detail
