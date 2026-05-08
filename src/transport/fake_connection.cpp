#include "transport/fake_connection.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "kinopio/errors.hpp"

namespace kinopio::transport {
namespace {

struct FakeSubscriptionState final {
  SubscriptionSpec spec;
  MessageCallback callback;
  std::weak_ptr<class FakeConnection> owner;
  std::atomic_bool active{true};
  std::atomic_size_t delivered{0};
};

class FakeSubscription final : public ISubscription {
public:
  explicit FakeSubscription(std::shared_ptr<FakeSubscriptionState> state) : state_(std::move(state)) {}

  void unsubscribe() noexcept override {
    if (state_) {
      state_->active.store(false);
    }
  }

private:
  std::shared_ptr<FakeSubscriptionState> state_;
};

}  // namespace

class FakeBus final {
public:
  void addSubscription(const std::shared_ptr<FakeSubscriptionState>& state) {
    std::scoped_lock lock(mutex_);
    subscriptions_[state->spec.subject].push_back(state);
  }

  void publish(
      const std::shared_ptr<class FakeConnection>& sender,
      std::string subject,
      ByteBuffer bytes,
      std::optional<std::string> reply);

private:
  std::mutex mutex_;
  std::unordered_map<std::string, std::vector<std::weak_ptr<FakeSubscriptionState>>> subscriptions_;
};

class FakeConnection final : public IConnection, public std::enable_shared_from_this<FakeConnection> {
public:
  FakeConnection(
      KinopioOptions options,
      std::shared_ptr<FakeController> controller,
      std::shared_ptr<FakeBus> bus,
      StateCallback stateCallback,
      ErrorCallback errorCallback)
      : options_(std::move(options)),
        controller_(std::move(controller)),
        bus_(std::move(bus)),
        stateCallback_(std::move(stateCallback)),
        errorCallback_(std::move(errorCallback)) {}

  void start() override {
    KinopioState nextState = KinopioState::connected;
    std::string errorMessage;

    {
      std::scoped_lock lock(mutex_);
      if (started_) {
        return;
      }
      started_ = true;
    }

    if (controller_) {
      std::scoped_lock lock(controller_->mutex_);
      controller_->connections_.push_back(weak_from_this());
      const auto profile = resolveServerProfileLocked();
      switch (profile.initialMode) {
        case FakeController::InitialMode::connected:
          nextState = KinopioState::connected;
          break;
        case FakeController::InitialMode::connecting:
          nextState = KinopioState::connecting;
          break;
        case FakeController::InitialMode::error:
          nextState = KinopioState::error;
          errorMessage = profile.errorMessage.empty() ? "Fake transport initial error" : profile.errorMessage;
          break;
      }
    }

    externalSetState(nextState, errorMessage);
  }

  void waitForConnected(std::chrono::milliseconds timeout) override {
    std::unique_lock lock(mutex_);
    if (!stateCv_.wait_for(lock, timeout, [this]() {
          return state_ == KinopioState::connected || state_ == KinopioState::error || closed_;
        })) {
      throw TimeoutError("Timed out waiting for fake transport connection");
    }

    if (closed_) {
      throw DisposedError("Fake transport is closed");
    }
    if (state_ == KinopioState::error) {
      throw ConnectionError(lastError_.empty() ? "Fake transport connection failed" : lastError_);
    }
  }

  void reconnect(std::chrono::milliseconds timeout) override {
    externalSetState(KinopioState::connecting, {});
    externalSetState(KinopioState::connected, {});
    waitForConnected(timeout);
  }

  void shutdown(const ShutdownOptions&) noexcept override {
    std::vector<std::shared_ptr<FakeSubscriptionState>> subscriptions;
    {
      std::scoped_lock lock(mutex_);
      if (closed_) {
        return;
      }
      closed_ = true;
      state_ = KinopioState::disconnected;
      subscriptions = subscriptions_;
      subscriptions_.clear();
    }

    stateCv_.notify_all();
    for (const auto& subscription : subscriptions) {
      subscription->active.store(false);
    }
  }

  [[nodiscard]] KinopioState state() const noexcept override {
    std::scoped_lock lock(mutex_);
    return state_;
  }

  [[nodiscard]] bool isConnected() const noexcept override {
    std::scoped_lock lock(mutex_);
    return state_ == KinopioState::connected;
  }

  [[nodiscard]] ConnectionSnapshot snapshot() const noexcept override {
    ConnectionSnapshot snapshot;
    const auto primaryServer = currentPrimaryServer();
    std::scoped_lock lock(mutex_);
    snapshot.state = state_;
    snapshot.connected = state_ == KinopioState::connected;
    if (primaryServer) {
      snapshot.connectedUrl = *primaryServer;
      snapshot.serverId = "fake:" + *primaryServer;
      if (controller_) {
        std::scoped_lock controllerLock(controller_->mutex_);
        if (const auto it = controller_->serverProfiles_.find(*primaryServer); it != controller_->serverProfiles_.end()) {
          snapshot.roundTripTime = it->second.roundTripTime;
        }
      }
    }
    return snapshot;
  }

  [[nodiscard]] ConnectionSnapshot probe(std::chrono::milliseconds) override {
    ensureConnected();
    return snapshot();
  }

  void publish(std::string_view subject, std::span<const std::uint8_t> data) override {
    ensureConnected();
    bus_->publish(shared_from_this(), std::string(subject), ByteBuffer(data.begin(), data.end()), std::nullopt);
  }

  [[nodiscard]] ByteBuffer request(
      std::string_view subject,
      std::span<const std::uint8_t> data,
      std::chrono::milliseconds timeout) override {
    ensureConnected();

    if (controller_) {
      std::scoped_lock lock(controller_->mutex_);
      if (controller_->failNextRequest_) {
        controller_->failNextRequest_ = false;
        throw TimeoutError("Fake transport request timed out");
      }
      if (controller_->noRespondersNextRequest_) {
        controller_->noRespondersNextRequest_ = false;
        throw NoRespondersError("Fake transport found no responders");
      }
    }

    static std::atomic_uint64_t requestCounter{0};
    const auto replySubject = "_INBOX.fake." + std::to_string(++requestCounter);

    std::mutex responseMutex;
    std::condition_variable responseCv;
    std::optional<ByteBuffer> response;

    auto replySubscription = subscribe(
        SubscriptionSpec{replySubject, "", 1},
        [&response, &responseCv, &responseMutex](ByteBuffer bytes, MessageMetadata) {
          {
            std::scoped_lock lock(responseMutex);
            response = std::move(bytes);
          }
          responseCv.notify_all();
        });

    bus_->publish(shared_from_this(), std::string(subject), ByteBuffer(data.begin(), data.end()), replySubject);

    std::unique_lock lock(responseMutex);
    if (!responseCv.wait_for(lock, timeout, [&response]() { return response.has_value(); })) {
      replySubscription->unsubscribe();
      throw TimeoutError("Fake transport request timed out");
    }

    replySubscription->unsubscribe();
    return *response;
  }

  [[nodiscard]] std::unique_ptr<ISubscription> subscribe(
      const SubscriptionSpec& spec,
      MessageCallback callback) override {
    ensureConnected();

    auto state = std::make_shared<FakeSubscriptionState>();
    state->spec = spec;
    state->callback = std::move(callback);
    state->owner = weak_from_this();

    {
      std::scoped_lock lock(mutex_);
      subscriptions_.push_back(state);
    }

    bus_->addSubscription(state);
    return std::make_unique<FakeSubscription>(state);
  }

  void reply(std::string_view replySubject, std::span<const std::uint8_t> data) override {
    ensureConnected();
    bus_->publish(shared_from_this(), std::string(replySubject), ByteBuffer(data.begin(), data.end()), std::nullopt);
  }

  void externalSetState(KinopioState state, std::string message) {
    StateCallback stateCallback;
    ErrorCallback errorCallback;

    {
      std::scoped_lock lock(mutex_);
      if (!message.empty()) {
        lastError_ = message;
      }
      state_ = state;
      stateCallback = stateCallback_;
      errorCallback = errorCallback_;
    }

    stateCv_.notify_all();

    if (state == KinopioState::error && errorCallback && !message.empty()) {
      errorCallback(message);
    }
    if (stateCallback) {
      stateCallback(state);
    }
  }

  [[nodiscard]] bool shouldSkipSelfEcho(const std::shared_ptr<FakeConnection>& sender) const {
    return sender.get() == this && options_.noEcho;
  }

private:
  [[nodiscard]] std::optional<std::string> currentPrimaryServer() const {
    std::scoped_lock lock(mutex_);
    if (options_.servers.empty()) {
      return std::nullopt;
    }
    return options_.servers.front();
  }

  [[nodiscard]] FakeController::ServerProfile resolveServerProfileLocked() const {
    FakeController::ServerProfile profile;
    profile.initialMode = controller_->initialMode_;
    profile.errorMessage = "Fake transport initial error";

    if (options_.servers.empty()) {
      return profile;
    }

    if (const auto it = controller_->serverProfiles_.find(options_.servers.front()); it != controller_->serverProfiles_.end()) {
      profile = it->second;
      if (profile.errorMessage.empty()) {
        profile.errorMessage = "Fake transport initial error";
      }
    }
    return profile;
  }

  void ensureConnected() const {
    std::scoped_lock lock(mutex_);
    if (closed_) {
      throw DisposedError("Fake transport is closed");
    }
    if (state_ != KinopioState::connected) {
      throw ConnectionError("Fake transport is not connected");
    }
  }

  mutable std::mutex mutex_;
  std::condition_variable stateCv_;
  KinopioOptions options_;
  std::shared_ptr<FakeController> controller_;
  std::shared_ptr<FakeBus> bus_;
  StateCallback stateCallback_;
  ErrorCallback errorCallback_;
  std::vector<std::shared_ptr<FakeSubscriptionState>> subscriptions_;
  KinopioState state_{KinopioState::disconnected};
  bool closed_{false};
  bool started_{false};
  std::string lastError_;
};

void FakeBus::publish(
    const std::shared_ptr<FakeConnection>& sender,
    std::string subject,
    ByteBuffer bytes,
    std::optional<std::string> reply) {
  std::vector<std::shared_ptr<FakeSubscriptionState>> directSubscriptions;
  std::unordered_map<std::string, std::shared_ptr<FakeSubscriptionState>> queueSubscriptions;

  {
    std::scoped_lock lock(mutex_);
    auto& bucket = subscriptions_[subject];
    bucket.erase(
        std::remove_if(
            bucket.begin(),
            bucket.end(),
            [](const auto& weak) { return weak.expired(); }),
        bucket.end());

    for (const auto& weak : bucket) {
      if (const auto state = weak.lock()) {
        if (!state->active.load()) {
          continue;
        }
        if (state->spec.queue.empty()) {
          directSubscriptions.push_back(state);
        } else if (!queueSubscriptions.contains(state->spec.queue)) {
          queueSubscriptions.emplace(state->spec.queue, state);
        }
      }
    }
  }

  auto deliver = [&](const std::shared_ptr<FakeSubscriptionState>& subscription) {
    const auto owner = subscription->owner.lock();
    if (!owner) {
      return;
    }
    if (owner->shouldSkipSelfEcho(sender)) {
      return;
    }

    subscription->callback(bytes, MessageMetadata{subject, reply});
    const auto delivered = subscription->delivered.fetch_add(1) + 1;
    if (subscription->spec.max && delivered >= *subscription->spec.max) {
      subscription->active.store(false);
    }
  };

  for (const auto& subscription : directSubscriptions) {
    deliver(subscription);
  }
  for (const auto& [_, subscription] : queueSubscriptions) {
    deliver(subscription);
  }
}

FakeController::FakeController() = default;

void FakeController::setInitialMode(InitialMode mode) {
  std::scoped_lock lock(mutex_);
  initialMode_ = mode;
}

void FakeController::setServerInitialMode(std::string server, InitialMode mode, std::string errorMessage) {
  std::scoped_lock lock(mutex_);
  auto& profile = serverProfiles_[std::move(server)];
  profile.initialMode = mode;
  profile.errorMessage = std::move(errorMessage);
}

void FakeController::setServerRoundTripTime(std::string server, std::chrono::nanoseconds roundTripTime) {
  std::scoped_lock lock(mutex_);
  serverProfiles_[std::move(server)].roundTripTime = roundTripTime;
}

void FakeController::triggerConnected() {
  std::vector<std::shared_ptr<FakeConnection>> connections;
  {
    std::scoped_lock lock(mutex_);
    for (const auto& weak : connections_) {
      if (const auto connection = weak.lock()) {
        connections.push_back(connection);
      }
    }
  }
  for (const auto& connection : connections) {
    connection->externalSetState(KinopioState::connected, {});
  }
}

void FakeController::triggerError(std::string message) {
  std::vector<std::shared_ptr<FakeConnection>> connections;
  {
    std::scoped_lock lock(mutex_);
    for (const auto& weak : connections_) {
      if (const auto connection = weak.lock()) {
        connections.push_back(connection);
      }
    }
  }
  for (const auto& connection : connections) {
    connection->externalSetState(KinopioState::error, message);
  }
}

void FakeController::triggerDisconnected() {
  std::vector<std::shared_ptr<FakeConnection>> connections;
  {
    std::scoped_lock lock(mutex_);
    for (const auto& weak : connections_) {
      if (const auto connection = weak.lock()) {
        connections.push_back(connection);
      }
    }
  }
  for (const auto& connection : connections) {
    connection->externalSetState(KinopioState::disconnected, {});
  }
}

void FakeController::triggerReconnect() {
  std::vector<std::shared_ptr<FakeConnection>> connections;
  {
    std::scoped_lock lock(mutex_);
    for (const auto& weak : connections_) {
      if (const auto connection = weak.lock()) {
        connections.push_back(connection);
      }
    }
  }
  for (const auto& connection : connections) {
    connection->externalSetState(KinopioState::connecting, {});
    connection->externalSetState(KinopioState::connected, {});
  }
}

void FakeController::triggerGracefulClose() {
  std::vector<std::shared_ptr<FakeConnection>> connections;
  {
    std::scoped_lock lock(mutex_);
    for (const auto& weak : connections_) {
      if (const auto connection = weak.lock()) {
        connections.push_back(connection);
      }
    }
  }
  for (const auto& connection : connections) {
    connection->shutdown(ShutdownOptions{ShutdownMode::graceful, std::chrono::milliseconds{0}});
  }
}

void FakeController::setFailNextRequest(bool fail) {
  std::scoped_lock lock(mutex_);
  failNextRequest_ = fail;
}

void FakeController::setNoRespondersNextRequest(bool fail) {
  std::scoped_lock lock(mutex_);
  noRespondersNextRequest_ = fail;
}

FakeConnectionFactory::FakeConnectionFactory(std::shared_ptr<FakeController> controller)
    : controller_(controller ? std::move(controller) : std::make_shared<FakeController>()),
      bus_(std::make_shared<FakeBus>()) {}

std::shared_ptr<IConnection> FakeConnectionFactory::create(
    const KinopioOptions& options,
    StateCallback stateCallback,
    ErrorCallback errorCallback) {
  {
    std::scoped_lock lock(mutex_);
    createdServerLists_.push_back(options.servers);
  }
  return std::make_shared<FakeConnection>(
      options,
      controller_,
      bus_,
      std::move(stateCallback),
      std::move(errorCallback));
}

std::shared_ptr<FakeController> FakeConnectionFactory::controller() const noexcept {
  return controller_;
}

std::vector<std::vector<std::string>> FakeConnectionFactory::createdServerLists() const {
  std::scoped_lock lock(mutex_);
  return createdServerLists_;
}

void FakeConnectionFactory::resetCreateLog() {
  std::scoped_lock lock(mutex_);
  createdServerLists_.clear();
}

}  // namespace kinopio::transport
