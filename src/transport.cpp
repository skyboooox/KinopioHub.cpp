#include "transport.hpp"
#include "endpoint.hpp"
#if __has_include(<nats/nats.h>)
#include <nats/nats.h>
#else
#include <nats.h>
#endif
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <stdexcept>
namespace kinopio::detail {
std::string nats_client_version() { return nats_GetVersion(); }
namespace {
void check(natsStatus status) {
  if (status != NATS_OK) {
    const char *detail = nats_GetLastError(nullptr);
    std::string message = detail && *detail ? detail : natsStatus_GetText(status);
    const char *code = status == NATS_TIMEOUT ? "TIMEOUT"
      : status == NATS_NOT_PERMITTED || status == NATS_CONNECTION_AUTH_FAILED ? "PERMISSION_DENIED"
      : status == NATS_MAX_PAYLOAD ? "MESSAGE_TOO_LARGE"
      : status == NATS_INSUFFICIENT_BUFFER || status == NATS_SLOW_CONSUMER ? "BUFFER_OVERFLOW"
      : status == NATS_CONNECTION_CLOSED || status == NATS_CONNECTION_DISCONNECTED ? "DISCONNECTED" : "SDK_ERROR";
    throw Error(code, message);
  }
}
struct Delivery {
  std::mutex mutex;
  std::condition_variable ready;
  std::deque<Message> messages;
  std::size_t bytes = 0;
  bool closed = false;
  std::string error;
  std::function<void(Message)> callback;
};
// The opaque callback token never points to application memory. Removing its
// registry entry makes late library callbacks harmless; callbacks already in
// progress hold their own shared ownership until they return.
std::mutex registry_mutex;
std::map<std::uintptr_t, std::shared_ptr<Delivery>> registry;
std::atomic<std::uintptr_t> next_token{1};
std::uintptr_t register_delivery(const std::shared_ptr<Delivery> &state) {
  auto token = next_token.fetch_add(1);
  std::lock_guard lock(registry_mutex);
  registry.emplace(token, state);
  return token;
}
void unregister_delivery(std::uintptr_t token) {
  std::lock_guard lock(registry_mutex);
  registry.erase(token);
}
void receive(natsConnection *connection, natsSubscription *, natsMsg *raw,
             void *opaque) noexcept {
  std::unique_ptr<natsMsg, decltype(&natsMsg_Destroy)> message(raw,
                                                               natsMsg_Destroy);
  if (!raw)
    return;
  try {
    std::shared_ptr<Delivery> state;
    {
      std::lock_guard lock(registry_mutex);
      auto found = registry.find(reinterpret_cast<std::uintptr_t>(opaque));
      if (found == registry.end())
        return;
      state = found->second;
    }
    const char *reply = natsMsg_GetReply(raw);
    Message value;
    value.subject=natsMsg_GetSubject(raw); value.reply=reply?reply:"";
    value.data=std::string(natsMsg_GetData(raw), natsMsg_GetDataLength(raw));
    value.no_responders=natsMsg_IsNoResponders(raw);
    if (state->callback) {
      try {
      value.no_responders = natsMsg_IsNoResponders(raw);
      const char **keys = nullptr;
      int count = 0;
      if (natsMsgHeader_Keys(raw, &keys, &count) == NATS_OK) {
        std::unique_ptr<const char *, decltype(&free)> key_owner(keys, free);
        for (int i = 0; i < count; ++i) {
          const char **values = nullptr;
          int n = 0;
          if (natsMsgHeader_Values(raw, keys[i], &values, &n) == NATS_OK) {
            std::unique_ptr<const char *, decltype(&free)> value_owner(values, free);
            for (int j = 0; j < n; ++j) value.headers.add(keys[i], values[j]);
          }
        }
      }
      } catch(const Error &e) { value.error = e.code; }
      state->callback(std::move(value));
      return;
    }
    if (value.no_responders) return;
    bool overflow = false;
    {
      std::lock_guard lock(state->mutex);
      if (state->closed)
        return;
      overflow = state->messages.size() >= 8192 ||
                 state->bytes + value.data.size() > 16 * 1024 * 1024;
      if (overflow) {
        state->error = "NATS subscriber queue exceeded";
        state->closed = true;
      } else {
        state->bytes += value.data.size();
        state->messages.push_back(std::move(value));
      }
    }
    state->ready.notify_all();
    if (overflow)
      natsConnection_Close(connection);
  } catch (...) {
    natsConnection_Close(connection);
  }
}
void async_error(natsConnection *connection, natsSubscription *, natsStatus status,
                 void *) {
  if (status == NATS_SLOW_CONSUMER) return;
  // SDK reconnection and convergence are managed above this adapter.
  natsConnection_Close(connection);
}
} // namespace
struct Transport::Impl {
  mutable std::recursive_mutex mutex;
  natsConnection *connection = nullptr;
  std::shared_ptr<natsConnection> connection_owner;
  std::shared_ptr<Delivery> delivery = std::make_shared<Delivery>();
  struct Subscription {
    natsSubscription *handle;
    std::uintptr_t token;
  };
  std::map<std::string, Subscription> subscriptions;
  std::string last_error;
  int payload = 1048576;
  std::string connection_error() const {
    char message[2048]{};
    if (connection && natsConnection_ReadLastError(connection, message,
                                                   sizeof message) != NATS_OK)
      return *message ? message : "NATS connection failed";
    return last_error;
  }
  void healthy() const {
    auto message = connection_error();
    if (!message.empty())
      throw Error(message.find("Permission") != std::string::npos || message.find("permission") != std::string::npos ? "PERMISSION_DENIED" : "DISCONNECTED", message);
    if (!connection || natsConnection_IsClosed(connection))
      throw std::runtime_error("Transport disconnected");
  }
};
Transport::Transport() : impl_(std::make_unique<Impl>()) {}
Transport::~Transport() { close(); }
void Transport::close() {
  std::lock_guard lock(impl_->mutex);
  {
    std::lock_guard state_lock(impl_->delivery->mutex);
    impl_->delivery->closed = true;
  }
  impl_->delivery->ready.notify_all();
  for (const auto &[subject, subscription] : impl_->subscriptions) {
    unregister_delivery(subscription.token);
    natsSubscription_Destroy(subscription.handle);
  }
  impl_->subscriptions.clear();
  if (impl_->connection) {
    impl_->last_error = impl_->connection_error();
    // Public Close adds a 500 ms PONG wait while CONNECTED. Start the native
    // nonblocking drain transition, then force close immediately; the SDK's
    // explicit flush/drain has already supplied any requested delivery wait.
    (void) natsConnection_DrainTimeout(impl_->connection, 1);
    natsConnection_Close(impl_->connection);
    if (!impl_->connection_owner) natsConnection_Destroy(impl_->connection);
    impl_->connection = nullptr;
    impl_->connection_owner.reset();
  }
}
void Transport::connect(const std::string &url, const Json &options,
                        int timeout) {
  std::lock_guard lock(impl_->mutex);
  close();
  auto address = endpoint(url);
  if (address.scheme == "ws" || address.scheme == "wss")
    throw std::runtime_error(
        "Official nats.c does not support direct WS/WSS; use TCP/TLS, or "
        "configure a managed broker WSS leaf upstream");
  if (!address.user.empty())
    throw std::runtime_error(
        "URL credentials are not supported; use token or user/pass options");
  impl_->last_error.clear();
  impl_->delivery = std::make_shared<Delivery>();
  natsOptions *raw = nullptr;
  check(natsOptions_Create(&raw));
  std::unique_ptr<natsOptions, decltype(&natsOptions_Destroy)> opts(
      raw, natsOptions_Destroy);
  check(natsOptions_SetURL(raw, url.c_str()));
  check(natsOptions_SetTimeout(raw, timeout));
  check(natsOptions_SetWriteDeadline(raw, timeout));
  check(natsOptions_SetAllowReconnect(raw, false));
  check(natsOptions_SetMaxPendingMsgs(raw, 8192));
  check(natsOptions_SetMaxPendingBytes(raw, 16 * 1024 * 1024));
  check(natsOptions_SetErrorHandler(raw, async_error, nullptr));
  check(natsOptions_SetName(raw, "KinopioHub/cpp"));
  if (options.contains("token"))
    check(
        natsOptions_SetToken(raw, options["token"].get<std::string>().c_str()));
  if (options.contains("user"))
    check(natsOptions_SetUserInfo(raw,
                                  options["user"].get<std::string>().c_str(),
                                  options.value("pass", "").c_str()));
  auto tls = options.value("tls", Json::object());
  if (address.scheme == "tls" || options.contains("tls")) {
    // nats.c creates an independent SSL_CTX and loads OpenSSL default CA paths.
    check(natsOptions_SetSecure(raw, true));
    check(natsOptions_SkipServerVerification(raw, false));
    if (tls.value("handshakeFirst", false))
      check(natsOptions_TLSHandshakeFirst(raw));
    if (tls.contains("caFile"))
      check(natsOptions_LoadCATrustedCertificates(
          raw, tls["caFile"].get<std::string>().c_str()));
    if (tls.contains("certFile") != tls.contains("keyFile"))
      throw std::runtime_error("TLS certificate requires key");
    if (tls.contains("certFile"))
      check(natsOptions_LoadCertificatesChain(
          raw, tls["certFile"].get<std::string>().c_str(),
          tls["keyFile"].get<std::string>().c_str()));
  }
  auto result = natsConnection_Connect(&impl_->connection, raw);
  if (impl_->connection) impl_->connection_owner = std::shared_ptr<natsConnection>(impl_->connection, natsConnection_Destroy);
  if (result != NATS_OK) {
    const char *message = nats_GetLastError(nullptr);
    impl_->last_error = message ? message : natsStatus_GetText(result);
    check(result);
  }
  impl_->payload = static_cast<int>(std::min<int64_t>(
      natsConnection_GetMaxPayload(impl_->connection), 1048576));
}
void Transport::subscribe(const std::string &subject) {
  std::lock_guard lock(impl_->mutex);
  impl_->healthy();
  if (impl_->subscriptions.contains(subject))
    return;
  auto token = register_delivery(impl_->delivery);
  natsSubscription *subscription = nullptr;
  auto result = natsConnection_Subscribe(&subscription, impl_->connection,
                                         subject.c_str(), receive,
                                         reinterpret_cast<void *>(token));
  if (result != NATS_OK) {
    unregister_delivery(token);
    check(result);
  }
  impl_->subscriptions.emplace(subject,
                               Impl::Subscription{subscription, token});
}
void Transport::unsubscribe(const std::string &subject) {
  std::lock_guard lock(impl_->mutex);
  auto found = impl_->subscriptions.find(subject);
  if (found == impl_->subscriptions.end())
    return;
  unregister_delivery(found->second.token);
  natsSubscription_Destroy(found->second.handle);
  impl_->subscriptions.erase(found);
}
void Transport::publish(const std::string &subject, const std::string &data,
                        const std::string &reply) {
  std::lock_guard lock(impl_->mutex);
  impl_->healthy();
  if (data.size() > static_cast<std::size_t>(impl_->payload))
    throw std::runtime_error("NATS max_payload exceeded");
  if (reply.empty())
    check(natsConnection_Publish(impl_->connection, subject.c_str(),
                                 data.data(), static_cast<int>(data.size())));
  else
    check(natsConnection_PublishRequest(impl_->connection, subject.c_str(),
                                        reply.c_str(), data.data(),
                                        static_cast<int>(data.size())));
}
void Transport::message_subscribe(const std::string &id, const std::string &subject,
                                   const std::string &queue, std::function<void(Message)> callback, int max_messages, int max_bytes) {
  std::lock_guard lock(impl_->mutex);
  impl_->healthy();
  auto delivery = std::make_shared<Delivery>();
  delivery->callback = std::move(callback);
  auto token = register_delivery(delivery);
  natsSubscription *sub = nullptr;
  auto result = queue.empty()
      ? natsConnection_Subscribe(&sub, impl_->connection, subject.c_str(), receive, reinterpret_cast<void *>(token))
      : natsConnection_QueueSubscribe(&sub, impl_->connection, subject.c_str(), queue.c_str(), receive, reinterpret_cast<void *>(token));
  if (result != NATS_OK) { unregister_delivery(token); check(result); }
  // Reserve this native slot separately from the bounded SDK dispatch queue.
  result = natsSubscription_SetPendingLimits(sub, max_messages, max_bytes);
  if (result != NATS_OK) { unregister_delivery(token); natsSubscription_Destroy(sub); check(result); }
  impl_->subscriptions.emplace(id, Impl::Subscription{sub, token});
}
void Transport::message_unsubscribe(const std::string &id) { unsubscribe(id); }
void Transport::message_drain(const std::string &id, int timeout_ms) {
  std::lock_guard lock(impl_->mutex);
  auto i=impl_->subscriptions.find(id);
  if(i!=impl_->subscriptions.end()) check(natsSubscription_DrainTimeout(i->second.handle, timeout_ms));
}
bool Transport::message_drained(const std::string &id) const {
  std::lock_guard lock(impl_->mutex);
  auto i=impl_->subscriptions.find(id);
  return i==impl_->subscriptions.end() || natsSubscription_DrainCompletionStatus(i->second.handle)!=NATS_ILLEGAL_STATE;
}
long long Transport::message_dropped(const std::string &id) const {
  std::lock_guard lock(impl_->mutex);
  auto i = impl_->subscriptions.find(id);
  int64_t dropped = 0;
  if (i != impl_->subscriptions.end()) natsSubscription_GetDropped(i->second.handle, &dropped);
  return dropped;
}
void Transport::message_publish(const std::string &subject, const std::string &data,
                                const std::string &reply, const Headers &headers) {
  std::lock_guard lock(impl_->mutex);
  impl_->healthy();
  if (data.size() + headers.bytes() > static_cast<size_t>(impl_->payload))
    throw Error("MESSAGE_TOO_LARGE", "Broker payload limit exceeded");
  if (natsConnection_Buffered(impl_->connection) + data.size() + headers.bytes() + subject.size() + reply.size() > 1048576)
    throw Error("BUFFER_OVERFLOW", "Outbound transport budget exceeded");
  natsMsg *raw = nullptr;
  check(natsMsg_Create(&raw, subject.c_str(), reply.empty() ? nullptr : reply.c_str(), data.data(), static_cast<int>(data.size())));
  std::unique_ptr<natsMsg, decltype(&natsMsg_Destroy)> message(raw, natsMsg_Destroy);
  for (const auto &[key, value] : headers.entries()) {
    auto canonical = key; for (auto &c : canonical) if (c >= 'A' && c <= 'Z') c += 'a'-'A';
    const auto first = value.find_first_not_of(' ');
    const auto last = value.find_last_not_of(' ');
    const auto wire_value = first == std::string::npos ? std::string() : value.substr(first, last-first+1);
    check(natsMsgHeader_Add(raw, canonical.c_str(), wire_value.c_str()));
  }
  check(natsConnection_PublishMsg(impl_->connection, raw));
}
void Transport::flush(int timeout) {
  std::shared_ptr<natsConnection> connection;
  {
    std::lock_guard lock(impl_->mutex);
    impl_->healthy();
    connection=impl_->connection_owner;
  }
  // Retain the native handle without monopolizing the adapter mutex while
  // waiting for PONG. Close and request deadlines must remain independent.
  check(natsConnection_FlushTimeout(connection.get(), timeout));
  std::lock_guard lock(impl_->mutex);
  if(connection.get()!=impl_->connection) throw Error("DISCONNECTED", "Connection changed during flush");
  impl_->healthy();
}
std::optional<Message> Transport::next(int timeout) {
  std::shared_ptr<Delivery> state;
  {
    std::lock_guard lock(impl_->mutex);
    state = impl_->delivery;
  }
  std::unique_lock lock(state->mutex);
  if (timeout > 0)
    state->ready.wait_for(lock, std::chrono::milliseconds(timeout), [&] {
      return state->closed || !state->messages.empty();
    });
  if (state->messages.empty())
    return {};
  auto message = std::move(state->messages.front());
  state->messages.pop_front();
  state->bytes -= message.data.size();
  return message;
}
bool Transport::connected() const {
  std::lock_guard lock(impl_->mutex);
  return impl_->connection && !natsConnection_IsClosed(impl_->connection);
}
int Transport::max_payload() const {
  std::lock_guard lock(impl_->mutex);
  return impl_->payload;
}
std::string Transport::error() const {
  std::lock_guard lock(impl_->mutex);
  std::lock_guard state_lock(impl_->delivery->mutex);
  return !impl_->delivery->error.empty() ? impl_->delivery->error
                                         : impl_->connection_error();
}
} // namespace kinopio::detail
