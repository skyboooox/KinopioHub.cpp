#pragma once
#include <kinopio/kinopio.hpp>
#include <memory>
#include <optional>
#include <string>
namespace kinopio::detail {
std::string nats_client_version();
struct Message {
  std::string subject, reply, data;
  Headers headers;
  bool no_responders = false;
  std::string error;
  size_t bytes() const { return subject.size()+reply.size()+data.size()+headers.bytes(); }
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
  void message_subscribe(const std::string &id, const std::string &subject, const std::string &queue,
                         std::function<void(Message)> callback, int max_messages = 16, int max_bytes = 73728);
  void message_unsubscribe(const std::string &id);
  void message_drain(const std::string &id, int timeout_ms);
  bool message_drained(const std::string &id) const;
  long long message_dropped(const std::string &id) const;
  void message_publish(const std::string &, const std::string &, const std::string &, const Headers &);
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
