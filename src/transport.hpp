#pragma once
#include <kinopio/kinopio.hpp>
#include <memory>
#include <optional>
#include <string>
namespace kinopio::detail {
std::string nats_client_version();
struct Message {
  std::string subject, reply, data;
};
class Transport {
public:
  Transport();
  ~Transport();
  void connect(const std::string &, const Json &, int timeout_ms);
  void subscribe(const std::string &);
  void unsubscribe(const std::string &);
  void publish(const std::string &, const std::string &,
               const std::string &reply = "");
  void flush(int timeout_ms);
  std::optional<Message> next(int timeout_ms = 0);
  bool connected() const;
  void close();
  int max_payload() const;
  std::string error() const;

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
} // namespace kinopio::detail
