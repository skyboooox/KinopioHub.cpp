#pragma once
#include <chrono>
#include <functional>
#include <future>
#include <vector>
#include <utility>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
namespace kinopio {
using Json = nlohmann::ordered_json;
inline constexpr const char *VERSION = "3.0.0";
class Error : public std::runtime_error {
public:
  std::string code;
  Error(std::string code, std::string message)
      : std::runtime_error(message), code(std::move(code)) {}
};
namespace detail {
struct State;
struct Messaging;
struct MessageSubscription;
struct RequestState;
void check_message_wait();
}
using Stop = std::function<void()>;
class Headers {
public:
  using Entry = std::pair<std::string, std::string>;
  Headers() = default;
  Headers(std::initializer_list<Entry> entries);
  explicit Headers(const Json &);
  void add(std::string key, std::string value);
  std::optional<std::string> get(const std::string &) const;
  std::vector<std::string> getAll(const std::string &) const;
  const std::vector<Entry> &entries() const { return entries_; }
  size_t bytes() const;
private:
  std::vector<Entry> entries_;
};
struct MessageOptions { Headers headers; };
struct SubscribeOptions {
  std::optional<std::string> queue;
  size_t maxPendingMessages = 256, maxPendingBytes = 1048576;
};
struct RequestOptions : MessageOptions {
  int timeout = 3000;
  size_t maxReplies = 16, maxBytes = 1048576;
};
struct Reply { Json data; Headers headers; };
struct Replies { std::vector<Reply> replies; std::string reason; };
class RequestError : public Error {
public:
  std::vector<Reply> partialReplies;
  RequestError(std::string code, std::string message, std::vector<Reply> partial = {})
      : Error(std::move(code), std::move(message)), partialReplies(std::move(partial)) {}
};
template<class T> class RequestOperation {
public:
  RequestOperation() = default;
  RequestOperation(std::shared_future<Replies> future, std::function<void()> cancel,
                   std::function<std::vector<Reply>()> partial, std::function<T(const Replies &)> convert)
      : future_(std::move(future)), cancel_(std::move(cancel)), partial_(std::move(partial)), convert_(std::move(convert)) {}
  bool ready() const { return future_.valid() && future_.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready; }
  T get() const { detail::check_message_wait(); return convert_(future_.get()); }
  void cancel() const { if (cancel_) cancel_(); }
  std::vector<Reply> partialReplies() const { return partial_ ? partial_() : std::vector<Reply>{}; }
private:
  std::shared_future<Replies> future_;
  std::function<void()> cancel_;
  std::function<std::vector<Reply>()> partial_;
  std::function<T(const Replies &)> convert_;
};
class MessageContext {
public:
  std::string topic;
  Headers headers;
  void reply(const Json &, MessageOptions = {}) const;
private:
  friend struct detail::Messaging;
  std::function<void(const Json &, MessageOptions)> reply_;
};
class HandleContext {
public:
  std::string topic;
  Headers headers;
  Headers replyHeaders;
};
class DeferredReply {
public:
  bool complete(const Json &, MessageOptions = {}) const;
  bool cancel() const;
private:
  friend struct detail::Messaging;
  std::function<bool(const Json &, MessageOptions, bool)> complete_;
  std::shared_ptr<void> lifetime_;
};
class Subscription {
public:
  Subscription() = default;
  bool ready() const;
  void unsubscribe() const;
  void drain(int timeout_ms = 5000) const;
  Json status() const;
private:
  friend struct detail::Messaging;
  std::shared_ptr<detail::MessageSubscription> state_;
  std::shared_ptr<void> lifetime_;
};
class Variable {
public:
  void set(const Json &) const;
  void erase() const;
  std::optional<Json> value() const;
  std::optional<Json> get() const { return value(); }
  Json get(const Json &fallback) const;
  Stop watchValue(std::function<void(std::optional<Json>)>) const;
  void publish(const Json &, MessageOptions = {}) const;
  void pub(const Json &data, MessageOptions options = {}) const { publish(data, std::move(options)); }
  Subscription subscribe(std::function<void(const Json &, const MessageContext &)>, SubscribeOptions = {}) const;
  Subscription subscribe(std::function<void(const Json &)>, SubscribeOptions = {}) const;
  template<class F> Subscription sub(F f, SubscribeOptions options = {}) const { return subscribe(std::move(f), std::move(options)); }
  Subscription handle(std::function<Json(const Json &, HandleContext &)>, SubscribeOptions = {}) const;
  Subscription handle(std::function<Json(const Json &)>, SubscribeOptions = {}) const;
  Subscription handleDeferred(std::function<void(const Json &, const HandleContext &, DeferredReply)>, SubscribeOptions = {}) const;
  RequestOperation<Json> request(const Json &data = nullptr, RequestOptions = {}) const;
  RequestOperation<Json> req(const Json &data = nullptr, RequestOptions options = {}) const { return request(data, std::move(options)); }
  RequestOperation<Reply> requestDetails(const Json &data = nullptr, RequestOptions = {}) const;
  RequestOperation<std::vector<Json>> requestMany(const Json &data = nullptr, RequestOptions = {}) const;
  RequestOperation<Replies> requestManyDetails(const Json &data = nullptr, RequestOptions = {}) const;
  Json meta() const;
  Variable &ready(int timeout_ms = 0);
  Stop watch(std::function<void(std::optional<Json>, Json)>) const;

private:
  friend class Hub;
  Variable(std::shared_ptr<detail::State>, std::string);
  std::shared_ptr<detail::State> state_;
  std::string name_;
};
class Instances {
public:
  Json list() const;
  Stop watch(std::function<void(Json)>) const;

private:
  friend class Hub;
  explicit Instances(std::shared_ptr<detail::State>);
  std::shared_ptr<detail::State> state_;
};
class Hub {
private:
  std::shared_ptr<detail::State> state_;

public:
  Hub();
  explicit Hub(const std::string &namespace_name, Json options = Json::object());
  Hub(std::nullopt_t, Json options);
  template <class T> requires std::is_same_v<std::remove_cvref_t<T>, Json>
  Hub(T &&) = delete;
  ~Hub();
  Hub(const Hub &) = delete;
  Hub &operator=(const Hub &) = delete;
  Hub(Hub &&) = delete;
  Hub &operator=(Hub &&) = delete;
  Instances instances;
  const std::string &namespaceName() const;
  Variable var(const std::string &) const;
  Hub &ready();
  Hub &connected(int timeout_ms = 0);
  void flush(int timeout_ms = 0);
  void drain(int timeout_ms = 5000);
  void close();
  Json status() const;
  Stop watch(std::function<void(Json)>) const;
};
} // namespace kinopio
