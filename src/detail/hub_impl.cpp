#include "detail/hub_impl.hpp"

#include <iostream>
#include <vector>

#include "detail/default_json_codec.hpp"
#include "detail/scope_impl.hpp"
#include "kinopio/errors.hpp"
#include "transport/nats_c_connection.hpp"

namespace kinopio::detail {

std::shared_ptr<HubImpl> HubImpl::create(
    KinopioOptions options,
    std::shared_ptr<transport::IConnectionFactory> factory) {
  auto impl = std::shared_ptr<HubImpl>(new HubImpl(std::move(options), std::move(factory)));
  impl->initialize();
  return impl;
}

HubImpl::HubImpl(KinopioOptions options, std::shared_ptr<transport::IConnectionFactory> factory)
    : options_(std::move(options)),
      codec_(options_.codec ? options_.codec : std::make_shared<DefaultJsonCodec>()),
      connectionFactory_(std::move(factory)) {}

HubImpl::~HubImpl() {
  dispose();
}

void HubImpl::initialize() {
  auto factory = connectionFactory_;
  if (!factory) {
    factory = transport::makeNatsCConnectionFactory();
  }

  auto weakSelf = weak_from_this();
  auto connection = factory->create(
      options_,
      [weakSelf](KinopioState state) {
        if (const auto self = weakSelf.lock()) {
          self->handleTransportStateChange(state);
        }
      },
      [weakSelf](std::string message) {
        if (const auto self = weakSelf.lock()) {
          self->handleTransportError(std::move(message));
        }
      });

  {
    std::scoped_lock lock(mutex_);
    connectionFactory_ = std::move(factory);
    connection_ = std::move(connection);
    state_ = KinopioState::connecting;
  }

  connection_->start();
}

void HubImpl::connected(std::chrono::milliseconds timeout) const {
  std::unique_lock lock(mutex_);
  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }

  const auto predicate = [this]() {
    return disposed_ || state_ == KinopioState::connected || state_ == KinopioState::error;
  };

  if (!stateCv_.wait_for(lock, timeout, predicate)) {
    throw TimeoutError("Timed out waiting for KinopioHub to connect");
  }

  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }

  if (state_ == KinopioState::error) {
    throw ConnectionError(lastError_.empty() ? "Connection failed" : lastError_);
  }
}

Payload HubImpl::request(std::string_view subject, const Payload& data, const RequestOptions& options) const {
  connected(options.timeout);
  const auto connection = requireConnection();
  const auto bytes = encode(data);
  return decode(connection->request(subject, bytes, options.timeout));
}

void HubImpl::publish(std::string_view subject, const ByteBuffer& bytes) const {
  connected(options_.timeout);
  requireConnection()->publish(subject, bytes);
}

ByteBuffer HubImpl::encode(const Payload& payload) const {
  return codec()->encode(payload);
}

Payload HubImpl::decode(std::span<const std::uint8_t> bytes) const {
  return codec()->decode(bytes);
}

std::shared_ptr<transport::ISubscription> HubImpl::subscribe(
    const transport::SubscriptionSpec& spec,
    transport::MessageCallback callback) const {
  connected(options_.timeout);
  auto uniqueSubscription = requireConnection()->subscribe(spec, std::move(callback));
  return std::shared_ptr<transport::ISubscription>(std::move(uniqueSubscription));
}

void HubImpl::reply(std::string_view replySubject, const ByteBuffer& bytes) const {
  requireConnection()->reply(replySubject, bytes);
}

void HubImpl::reconnect() {
  requireConnection()->reconnect(options_.reconnectTimeout);
}

void HubImpl::dispose() noexcept {
  std::shared_ptr<transport::IConnection> connection;
  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      return;
    }
    disposed_ = true;
    listeners_.clear();
    scopes_.clear();
    connection = std::move(connection_);
    state_ = KinopioState::disconnected;
  }
  stateCv_.notify_all();

  if (connection) {
    connection->close();
  }
}

std::shared_ptr<ScopeImpl> HubImpl::getScope(std::string_view name) {
  std::scoped_lock lock(mutex_);
  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }

  const auto key = std::string(name);
  const auto it = scopes_.find(key);
  if (it != scopes_.end()) {
    return it->second;
  }

  auto scope = std::make_shared<ScopeImpl>(shared_from_this(), key);
  scopes_.emplace(key, scope);
  return scope;
}

StateListenerHandle HubImpl::onStateChange(StateChangeListener listener) {
  std::size_t id = 0;
  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      throw DisposedError("KinopioHub has been disposed");
    }
    id = nextListenerId_++;
    listeners_.emplace(id, listener);
  }

  auto weakSelf = weak_from_this();
  return StateListenerHandle([weakSelf, id]() noexcept {
    if (const auto self = weakSelf.lock()) {
      std::scoped_lock lock(self->mutex_);
      self->listeners_.erase(id);
    }
  });
}

KinopioState HubImpl::state() const noexcept {
  std::scoped_lock lock(mutex_);
  return state_;
}

bool HubImpl::isConnected() const noexcept {
  std::scoped_lock lock(mutex_);
  return state_ == KinopioState::connected;
}

bool HubImpl::isDisposed() const noexcept {
  std::scoped_lock lock(mutex_);
  return disposed_;
}

const KinopioOptions& HubImpl::options() const noexcept {
  return options_;
}

void HubImpl::handleTransportStateChange(KinopioState state) {
  std::vector<StateChangeListener> listeners;
  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      return;
    }
    state_ = state;
    listeners.reserve(listeners_.size());
    for (const auto& [_, listener] : listeners_) {
      listeners.push_back(listener);
    }
  }

  stateCv_.notify_all();
  for (const auto& listener : listeners) {
    try {
      listener(state);
    } catch (...) {
      std::cerr << "ERROR: State change listener threw exception" << std::endl;
    }
  }
}

void HubImpl::handleTransportError(std::string message) {
  std::scoped_lock lock(mutex_);
  lastError_ = std::move(message);
}

std::shared_ptr<transport::IConnection> HubImpl::requireConnection() const {
  std::scoped_lock lock(mutex_);
  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }
  if (!connection_) {
    throw ConnectionError("NATS connection is not available");
  }
  return connection_;
}

std::shared_ptr<const Codec> HubImpl::codec() const {
  std::scoped_lock lock(mutex_);
  return codec_;
}

}  // namespace kinopio::detail
