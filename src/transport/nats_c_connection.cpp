#include "transport/nats_c_connection.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstring>
#include <iostream>
#include <mutex>
#include <vector>

#include "kinopio/errors.hpp"

namespace kinopio::transport {
namespace {

class CallbackSubscriptionState final {
public:
  CallbackSubscriptionState(MessageCallback callback, ErrorCallback errorCallback)
      : callback_(std::move(callback)), errorCallback_(std::move(errorCallback)) {}

  static void onMessage(natsConnection*, natsSubscription*, natsMsg* message, void* closure) {
    auto* state = static_cast<CallbackSubscriptionState*>(closure);
    if (message == nullptr || state == nullptr || !state->active_.load()) {
      natsMsg_Destroy(message);
      return;
    }

    natsMsg* msgToDestroy = message;

    try {
      const auto* data = reinterpret_cast<const std::uint8_t*>(natsMsg_GetData(message));
      const auto length = static_cast<std::size_t>(natsMsg_GetDataLength(message));
      ByteBuffer payload;
      if (data != nullptr && length > 0) {
        payload.assign(data, data + length);
      }

      MessageMetadata metadata;
      if (const auto* subject = natsMsg_GetSubject(message); subject != nullptr) {
        metadata.subject = subject;
      }
      if (const auto* reply = natsMsg_GetReply(message); reply != nullptr && std::strlen(reply) > 0) {
        metadata.reply = std::string(reply);
      }

      state->callback_(std::move(payload), std::move(metadata));
    } catch (const std::exception& error) {
      if (state->errorCallback_) {
        state->errorCallback_(std::string("Subscription callback failed: ") + error.what());
      }
    } catch (...) {
      if (state->errorCallback_) {
        state->errorCallback_("Subscription callback failed with unknown error");
      } else {
        std::cerr << "ERROR: Subscription callback failed with unknown error" << std::endl;
      }
    }

    natsMsg_Destroy(msgToDestroy);
  }

  void deactivate() noexcept { active_.store(false); }

private:
  MessageCallback callback_;
  ErrorCallback errorCallback_;
  std::atomic_bool active_{true};
};

class NatsSubscriptionHandle final : public ISubscription {
public:
  NatsSubscriptionHandle(natsSubscription* subscription, std::unique_ptr<CallbackSubscriptionState> callbackState)
      : subscription_(subscription), callbackState_(std::move(callbackState)) {}

  ~NatsSubscriptionHandle() override {
    unsubscribe();
  }

  void unsubscribe() noexcept override {
    std::scoped_lock lock(mutex_);
    if (subscription_ == nullptr) {
      return;
    }
    callbackState_->deactivate();
    natsSubscription_Unsubscribe(subscription_);
    natsSubscription_Destroy(subscription_);
    subscription_ = nullptr;
  }

private:
  std::mutex mutex_;
  natsSubscription* subscription_{nullptr};
  std::unique_ptr<CallbackSubscriptionState> callbackState_;
};

bool hasTlsScheme(const std::vector<std::string>& servers) {
  return std::any_of(servers.begin(), servers.end(), [](const auto& server) {
    return server.rfind("tls://", 0) == 0;
  });
}

bool allServersUseTlsScheme(const std::vector<std::string>& servers) {
  return !servers.empty() && std::all_of(servers.begin(), servers.end(), [](const auto& server) {
           return server.rfind("tls://", 0) == 0;
         });
}

struct ReconnectDelayState final {
  std::chrono::milliseconds retryDelay;
  std::chrono::milliseconds maxRetryDelay;
  double backoffFactor;
};

}  // namespace

NatsCConnection::NatsCConnection(KinopioOptions options, StateCallback stateCallback, ErrorCallback errorCallback)
    : options_(std::move(options)),
      stateCallback_(std::move(stateCallback)),
      errorCallback_(std::move(errorCallback)),
      delayState_(nullptr) {}

NatsCConnection::~NatsCConnection() {
  shutdown(ShutdownOptions{});
}

void NatsCConnection::start() {
  {
    std::scoped_lock lock(mutex_);
    if (started_) {
      return;
    }
    started_ = true;
  }
  handleNativeState(KinopioState::connecting);
  connectThread_ = std::thread([this]() { runConnect(); });
}

void NatsCConnection::waitForConnected(std::chrono::milliseconds timeout) {
  std::unique_lock lock(mutex_);
  if (!stateCv_.wait_for(lock, timeout, [this]() {
        return state_ == KinopioState::connected || state_ == KinopioState::error || closed_;
      })) {
    throw TimeoutError("Timed out waiting for NATS connection");
  }
  if (closed_) {
    throw DisposedError("NATS connection has been closed");
  }
  if (state_ == KinopioState::error) {
    throw ConnectionError(lastError_.empty() ? "NATS connection failed" : lastError_);
  }
}

void NatsCConnection::reconnect(std::chrono::milliseconds timeout) {
  auto* connection = connectionOrThrow();
  throwOnStatus(natsConnection_Reconnect(connection), "Failed to reconnect");
  waitForConnected(timeout);
}

void NatsCConnection::shutdown(const ShutdownOptions& options) noexcept {
  alive_.store(false);

  natsConnection* connection = nullptr;
  std::thread toJoin;
  const auto shouldDrain = options.mode == ShutdownMode::graceful;
  {
    std::scoped_lock lock(mutex_);
    if (closed_) {
      return;
    }
    closed_ = true;
    connection = std::exchange(connection_, nullptr);
    toJoin = std::exchange(connectThread_, std::thread{});
    state_ = KinopioState::disconnected;
  }

  stateCv_.notify_all();

  if (connection != nullptr) {
    if (shouldDrain) {
      const auto drainTimeout = options.timeout.count() > 0 ? options.timeout.count() : 30000;
      natsConnection_DrainTimeout(connection, drainTimeout);
    }
    natsConnection_Close(connection);
    natsConnection_Destroy(connection);
  }

  if (toJoin.joinable()) {
    toJoin.join();
  }

  if (delayState_ != nullptr) {
    delete static_cast<ReconnectDelayState*>(delayState_);
    delayState_ = nullptr;
  }
}

KinopioState NatsCConnection::state() const noexcept {
  std::scoped_lock lock(mutex_);
  return state_;
}

bool NatsCConnection::isConnected() const noexcept {
  std::scoped_lock lock(mutex_);
  return state_ == KinopioState::connected;
}

ConnectionSnapshot NatsCConnection::snapshot() const noexcept {
  natsConnection* connection = nullptr;
  KinopioState state = KinopioState::disconnected;
  {
    std::scoped_lock lock(mutex_);
    connection = connection_;
    state = state_;
  }
  return buildSnapshot(connection, state);
}

ConnectionSnapshot NatsCConnection::probe(std::chrono::milliseconds timeout) {
  auto* connection = connectionOrThrow();
  throwOnStatus(
      natsConnection_FlushTimeout(connection, timeout.count()),
      "Failed to probe NATS connection");
  return buildSnapshot(connection, KinopioState::connected);
}

void NatsCConnection::publish(std::string_view subject, std::span<const std::uint8_t> data) {
  auto* connection = connectionOrThrow();
  throwOnStatus(
      natsConnection_Publish(
          connection,
          std::string(subject).c_str(),
          data.data(),
          static_cast<int>(data.size())),
      "Failed to publish");
}

ByteBuffer NatsCConnection::request(
    std::string_view subject,
    std::span<const std::uint8_t> data,
    std::chrono::milliseconds timeout) {
  auto* connection = connectionOrThrow();
  natsMsg* replyMessage = nullptr;
  const auto status = natsConnection_Request(
      &replyMessage,
      connection,
      std::string(subject).c_str(),
      data.data(),
      static_cast<int>(data.size()),
      timeout.count());

  if (status == NATS_TIMEOUT) {
    throw TimeoutError("Request timed out");
  }
  if (status == NATS_NO_RESPONDERS) {
    throw NoRespondersError("No responders for subject " + std::string(subject));
  }
  throwOnStatus(status, "Failed to execute request");

  ByteBuffer bytes;
  if (replyMessage != nullptr) {
    const auto* payload = reinterpret_cast<const std::uint8_t*>(natsMsg_GetData(replyMessage));
    const auto length = static_cast<std::size_t>(natsMsg_GetDataLength(replyMessage));
    if (payload != nullptr && length > 0) {
      bytes.assign(payload, payload + length);
    }
  }
  natsMsg_Destroy(replyMessage);
  return bytes;
}

std::unique_ptr<ISubscription> NatsCConnection::subscribe(const SubscriptionSpec& spec, MessageCallback callback) {
  auto* connection = connectionOrThrow();
  auto callbackState = std::make_unique<CallbackSubscriptionState>(std::move(callback), errorCallback_);
  auto* rawCallbackState = callbackState.get();

  natsSubscription* subscription = nullptr;
  const auto subject = std::string(spec.subject);
  natsStatus status = NATS_OK;

  if (spec.queue.empty()) {
    status = natsConnection_Subscribe(
        &subscription,
        connection,
        subject.c_str(),
        &CallbackSubscriptionState::onMessage,
        rawCallbackState);
  } else {
    status = natsConnection_QueueSubscribe(
        &subscription,
        connection,
        subject.c_str(),
        spec.queue.c_str(),
        &CallbackSubscriptionState::onMessage,
        rawCallbackState);
  }
  throwOnStatus(status, "Failed to create subscription");

  if (spec.max) {
    throwOnStatus(
        natsSubscription_AutoUnsubscribe(subscription, static_cast<int>(*spec.max)),
        "Failed to configure auto unsubscribe");
  }

  throwOnStatus(
      natsConnection_FlushTimeout(connection, options_.timeout.count()),
      "Failed to confirm subscription");

  return std::make_unique<NatsSubscriptionHandle>(subscription, std::move(callbackState));
}

void NatsCConnection::reply(std::string_view replySubject, std::span<const std::uint8_t> data) {
  auto* connection = connectionOrThrow();
  throwOnStatus(
      natsConnection_Publish(
          connection,
          std::string(replySubject).c_str(),
          data.data(),
          static_cast<int>(data.size())),
      "Failed to reply to request");
}

void NatsCConnection::onAsyncConnected(natsConnection*, void* closure) {
  auto* self = static_cast<NatsCConnection*>(closure);
  if (self != nullptr && self->alive_.load()) {
    self->handleNativeState(KinopioState::connected);
  }
}

void NatsCConnection::onDisconnected(natsConnection*, void* closure) {
  auto* self = static_cast<NatsCConnection*>(closure);
  if (self != nullptr && self->alive_.load()) {
    self->handleNativeState(KinopioState::disconnected);
  }
}

void NatsCConnection::onReconnected(natsConnection*, void* closure) {
  auto* self = static_cast<NatsCConnection*>(closure);
  if (self != nullptr && self->alive_.load()) {
    self->handleNativeState(KinopioState::connected);
  }
}

void NatsCConnection::onClosed(natsConnection*, void* closure) {
  auto* self = static_cast<NatsCConnection*>(closure);
  if (self != nullptr && self->alive_.load()) {
    self->handleNativeState(KinopioState::disconnected);
  }
}

void NatsCConnection::onError(natsConnection*, natsSubscription*, natsStatus status, void* closure) {
  auto* self = static_cast<NatsCConnection*>(closure);
  if (self == nullptr || !self->alive_.load()) {
    return;
  }

  if (self->errorCallback_) {
    self->errorCallback_(std::string("NATS async error: ") + natsStatus_GetText(status));
  }
}

void NatsCConnection::runConnect() {
  try {
    natsOptions* options = nullptr;
    throwOnStatus(natsOptions_Create(&options), "Failed to create nats options");

    const auto cleanupOptions = [&options]() {
      if (options != nullptr) {
        natsOptions_Destroy(options);
        options = nullptr;
      }
    };

    std::vector<const char*> servers;
    servers.reserve(options_.servers.size());
    for (const auto& server : options_.servers) {
      servers.push_back(server.c_str());
    }

    if (!servers.empty()) {
      throwOnStatus(
          natsOptions_SetServers(options, servers.data(), static_cast<int>(servers.size())),
          "Failed to set NATS servers");
    }

    throwOnStatus(natsOptions_SetNoEcho(options, options_.noEcho), "Failed to configure noEcho");
    throwOnStatus(
        natsOptions_SetNoRandomize(options, options_.noRandomize.value()),
        "Failed to configure noRandomize");
    throwOnStatus(natsOptions_SetTimeout(options, options_.timeout.count()), "Failed to configure timeout");
    throwOnStatus(
        natsOptions_SetPingInterval(options, options_.pingInterval.count()),
        "Failed to configure ping interval");
    throwOnStatus(natsOptions_SetMaxPingsOut(options, options_.maxPingOut), "Failed to configure max ping out");
    throwOnStatus(
        natsOptions_SetMaxReconnect(options, options_.maxReconnectAttempts),
        "Failed to configure reconnect attempts");
    throwOnStatus(
        natsOptions_SetReconnectWait(options, options_.reconnectTimeWait.count()),
        "Failed to configure reconnect wait");
    throwOnStatus(
        natsOptions_SetAllowReconnect(options, options_.autoRetry),
        "Failed to configure auto reconnect");
    throwOnStatus(
        natsOptions_SetRetryOnFailedConnect(options, options_.autoRetry, &NatsCConnection::onAsyncConnected, this),
        "Failed to configure retry on failed connect");
    throwOnStatus(
        natsOptions_SetDisconnectedCB(options, &NatsCConnection::onDisconnected, this),
        "Failed to configure disconnected callback");
    throwOnStatus(
        natsOptions_SetReconnectedCB(options, &NatsCConnection::onReconnected, this),
        "Failed to configure reconnected callback");
    throwOnStatus(
        natsOptions_SetClosedCB(options, &NatsCConnection::onClosed, this),
        "Failed to configure closed callback");
    throwOnStatus(
        natsOptions_SetErrorHandler(options, &NatsCConnection::onError, this),
        "Failed to configure error callback");

    if (allServersUseTlsScheme(options_.servers)) {
      // Explicit tls:// URLs expect the TLS handshake before the server INFO line.
      throwOnStatus(
          natsOptions_TLSHandshakeFirst(options),
          "Failed to enable TLS handshake-first mode");
    } else if (hasTlsScheme(options_.servers)) {
      throwOnStatus(natsOptions_SetSecure(options, true), "Failed to enable TLS");
    }

    if (options_.retryBackoffFactor > 0.0) {
      auto* delayState = new ReconnectDelayState{
          options_.retryDelay,
          options_.maxRetryDelay,
          options_.retryBackoffFactor,
      };
      delayState_ = delayState;
      throwOnStatus(
          natsOptions_SetCustomReconnectDelay(
              options,
              [](natsConnection*, int attempts, void* closure) -> int64_t {
                auto* state = static_cast<ReconnectDelayState*>(closure);
                const auto factor = attempts <= 0 ? 1.0 : std::pow(state->backoffFactor, attempts - 1);
                const auto delay = std::min(
                    static_cast<int64_t>(state->retryDelay.count() * factor),
                    static_cast<int64_t>(state->maxRetryDelay.count()));
                return delay;
              },
              delayState),
          "Failed to configure reconnect backoff");
    }

    natsConnection* connection = nullptr;
    const auto status = natsConnection_Connect(&connection, options);
    cleanupOptions();

    if (status == NATS_OK || status == NATS_NOT_YET_CONNECTED) {
      bool alreadyClosed = false;
      {
        std::scoped_lock lock(mutex_);
        alreadyClosed = closed_;
        if (!alreadyClosed) {
          connection_ = connection;
        }
      }
      if (alreadyClosed) {
        if (connection != nullptr) {
          natsConnection_Destroy(connection);
        }
        return;
      }
      if (status == NATS_OK) {
        handleNativeState(KinopioState::connected);
      }
      return;
    }

    if (connection != nullptr) {
      natsConnection_Destroy(connection);
    }
    throwOnStatus(status, "Failed to connect to NATS");
  } catch (const std::exception& error) {
    {
      std::scoped_lock lock(mutex_);
      lastError_ = error.what();
    }
    handleNativeState(KinopioState::error, error.what());
    if (errorCallback_) {
      errorCallback_(error.what());
    }
  }
}

void NatsCConnection::handleNativeState(KinopioState state, std::string message) {
  StateCallback callback;
  {
    std::scoped_lock lock(mutex_);
    if (!message.empty()) {
      lastError_ = std::move(message);
    }
    state_ = state;
    callback = stateCallback_;
  }

  stateCv_.notify_all();
  if (callback) {
    callback(state);
  }
}

ConnectionSnapshot NatsCConnection::buildSnapshot(natsConnection* connection, KinopioState state) const noexcept {
  ConnectionSnapshot snapshot;
  snapshot.state = state;
  snapshot.connected = state == KinopioState::connected;

  if (connection == nullptr) {
    return snapshot;
  }

  char buffer[1024] = {};
  if (natsConnection_GetConnectedUrl(connection, buffer, sizeof(buffer)) == NATS_OK && buffer[0] != '\0') {
    snapshot.connectedUrl = buffer;
  }

  std::fill(std::begin(buffer), std::end(buffer), '\0');
  if (natsConnection_GetConnectedServerId(connection, buffer, sizeof(buffer)) == NATS_OK && buffer[0] != '\0') {
    snapshot.serverId = buffer;
  }

  int64_t roundTripTime = 0;
  if (natsConnection_GetRTT(connection, &roundTripTime) == NATS_OK) {
    snapshot.roundTripTime = std::chrono::nanoseconds{roundTripTime};
  }

  return snapshot;
}

natsConnection* NatsCConnection::connectionOrThrow() const {
  std::scoped_lock lock(mutex_);
  if (closed_) {
    throw DisposedError("NATS connection has been closed");
  }
  if (connection_ == nullptr) {
    throw ConnectionError(lastError_.empty() ? "NATS connection is not available" : lastError_);
  }
  return connection_;
}

void NatsCConnection::throwOnStatus(natsStatus status, const std::string& context) {
  if (status == NATS_OK) {
    return;
  }

  const std::string message = context + ": " + natsStatus_GetText(status);
  switch (status) {
    case NATS_TIMEOUT:
      throw TimeoutError(message, status);
    case NATS_NO_RESPONDERS:
      throw NoRespondersError(message, status);
    case NATS_CONNECTION_CLOSED:
    case NATS_CONNECTION_DISCONNECTED:
      throw ConnectionError(message, status);
    default:
      throw TransportError(message, status);
  }
}

std::shared_ptr<IConnection> NatsCConnectionFactory::create(
    const KinopioOptions& options,
    StateCallback stateCallback,
    ErrorCallback errorCallback) {
  static std::once_flag poolFlag;
  std::call_once(poolFlag, [poolSize = options.deliveryThreadPoolSize]() {
    if (poolSize > 0) {
      nats_SetMessageDeliveryPoolSize(poolSize);
    }
  });

  return std::make_shared<NatsCConnection>(options, std::move(stateCallback), std::move(errorCallback));
}

std::shared_ptr<IConnectionFactory> makeNatsCConnectionFactory() {
  return std::make_shared<NatsCConnectionFactory>();
}

}  // namespace kinopio::transport
