#pragma once

#include <cstdint>
#include <span>
#include <vector>

namespace kinopio {

class Payload;

using ByteBuffer = std::vector<std::uint8_t>;

class Codec {
public:
  virtual ~Codec() = default;

  virtual ByteBuffer encode(const Payload& payload) const = 0;
  virtual Payload decode(std::span<const std::uint8_t> bytes) const = 0;
};

}  // namespace kinopio
