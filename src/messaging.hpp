#pragma once
#include "transport.hpp"
#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <thread>
namespace kinopio::detail {
std::string message_subject(const std::string &, const std::string &, bool pattern = false);
std::string message_queue(const std::string &, const std::string &);
struct MessageSubscription {
  std::weak_ptr<Messaging> owner;
  std::string id, subject, queue;
  SubscribeOptions limits;
  std::function<void(const Json &, const MessageContext &)> event;
  std::function<Json(const Json &, HandleContext &)> handler;
  std::function<void(const Json &, const HandleContext &, DeferredReply)> deferred;
  std::deque<Message> messages;
  size_t bytes = 0, runningBytes = 0, dropped = 0, highMessages = 0, highBytes = 0;
  long long nativeDropped = 0;
  bool accepting = true, registered = false, running = false, draining = false, valid = true, nativeDraining = false, ready = false, initializing = true;
  size_t generation = 0, nativeMessages = 16, nativeBytes = 73728;
};
struct RequestState {
  std::string id;
  RequestOptions options;
  std::vector<Reply> replies;
  size_t bytes = 0;
  long long deadline;
  bool many = false, done = false;
  std::promise<Replies> promise;
  std::shared_future<Replies> future = promise.get_future().share();
};
struct Messaging : std::enable_shared_from_this<Messaging> {
  std::weak_ptr<State> state;
  std::string namespace_name;
  mutable std::mutex mutex;
  std::condition_variable cv;
  std::thread worker;
  std::shared_ptr<Transport> transport;
  std::map<std::string, std::shared_ptr<MessageSubscription>> subscriptions;
  std::map<std::string, std::shared_ptr<RequestState>> requests;
  std::string phase = "offline";
  size_t generation = 0, pendingMessages = 0, pendingBytes = 0, inflight = 0, dropped = 0;
  long long nativeDropped = 0;
  bool closed = false;
  explicit Messaging(std::string ns) : namespace_name(std::move(ns)) {}
  ~Messaging();
  void start();
  void run();
  void activate(std::shared_ptr<Transport>);
  void retire(int timeout_ms = 5000);
  void close();
  void beginDrain();
  void awaitDrain(long long deadline);
  void check() const;
  void publish(const std::string &, const Json &, MessageOptions);
  Subscription subscribe(const std::string &, SubscribeOptions,
    std::function<void(const Json &, const MessageContext &)>,
    std::function<Json(const Json &, HandleContext &)>,
    std::function<void(const Json &, const HandleContext &, DeferredReply)> = {});
  void registerSub(const std::shared_ptr<MessageSubscription> &);
  void receive(const std::shared_ptr<MessageSubscription> &, Message, size_t);
  void dispatch(const std::shared_ptr<MessageSubscription> &, Message);
  void stop(const std::shared_ptr<MessageSubscription> &, bool drain);
  void release(const std::shared_ptr<MessageSubscription> &);
  void reply(const std::shared_ptr<MessageSubscription> &, const std::shared_ptr<bool> &, size_t,
             const std::string &, const Json &, MessageOptions);
  std::shared_ptr<RequestState> request(const std::string &, const Json &, RequestOptions, bool);
  void response(const std::shared_ptr<RequestState> &, Message);
  void finish(const std::shared_ptr<RequestState> &, std::string code = {}, std::string reason = {});
  Json status() const;
  Json status(const std::shared_ptr<MessageSubscription> &) const;
  void reportError(const std::string &, const std::string &);
  size_t reservedBytes() const;
  size_t reservedMessages() const;
  template<class T> RequestOperation<T> operation(std::shared_ptr<RequestState> r, std::function<T(const Replies &)> convert) {
    auto self = shared_from_this();
    return {r->future, [self,r] { std::lock_guard l(self->mutex); self->finish(r,"CANCELLED"); },
      [self,r] { std::lock_guard l(self->mutex); return r->replies; }, std::move(convert)};
  }
};
}
