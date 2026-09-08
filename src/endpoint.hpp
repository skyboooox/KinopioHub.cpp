#pragma once
#include <string>
namespace kinopio::detail {
struct Endpoint {
  std::string scheme, host, port, path, user;
};
Endpoint endpoint(const std::string &);
} // namespace kinopio::detail
