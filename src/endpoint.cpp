#include "endpoint.hpp"
#include <regex>
#include <stdexcept>
namespace kinopio::detail {
Endpoint endpoint(const std::string &s) {
  std::regex r(
      R"(^([a-z-]+)://(?:([^/@:]+)(?::[^/@]*)?@)?(\[[^\]]+\]|[^/:?#]+)(?::([0-9]+))?(/[^#]*)?$)");
  std::smatch m;
  if (!std::regex_match(s, m, r))
    throw std::runtime_error("Invalid NATS URL");
  Endpoint e{m[1], m[3], m[4], m[5], m[2]};
  if (e.scheme != "nats" && e.scheme != "tls" && e.scheme != "ws" &&
      e.scheme != "wss" && e.scheme != "nats-leaf")
    throw std::runtime_error("Unsupported URL scheme");
  if (e.host.front() == '[')
    e.host = e.host.substr(1, e.host.size() - 2);
  if (e.port.empty())
    e.port = e.scheme == "wss" ? "443" : e.scheme == "ws" ? "80" : "4222";
  if (e.path.empty())
    e.path = "/";
  return e;
}
} // namespace kinopio::detail
