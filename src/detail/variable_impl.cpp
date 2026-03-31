#include "detail/variable_impl.hpp"

#include <iostream>
#include <utility>

#include "detail/hub_impl.hpp"

namespace kinopio::detail {

struct VariableImpl::SubscriptionRegistration final {
  std::size_t id{0};
  SubscribeOptions options;
  SubscriptionCallback callback;
  std::shared_ptr<transport::ISubscription> transportSubscription;
  std::size_t delivered{0};
};

struct VariableImpl::ServiceRegistration final {
  ServeOptions options;
  ServeHandler handler;
  std::shared_ptr<transport::ISubscription> transportSubscription;
};

std::shared_ptr<VariableImpl> VariableImpl::create(
    std::shared_ptr<HubImpl> hub,
    std::string scopeName,
    std::string variableName) {
  auto impl = std::shared_ptr<VariableImpl>(
      new VariableImpl(std::move(hub), std::move(scopeName), std::move(variableName)));
  impl->startValueTracking();
  return impl;
}

VariableImpl::VariableImpl(std::shared_ptr<HubImpl> hub, std::string scopeName, std::string variableName)
    : hub_(std::move(hub)),
      scopeName_(std::move(scopeName)),
      variableName_(std::move(variableName)),
      subject_(scopeName_ + "." + variableName_) {}

VariableImpl::~VariableImpl() {
  dispose();
}

const std::string& VariableImpl::subject() const noexcept {
  return subject_;
}

std::optional<Payload> VariableImpl::value() const {
  std::scoped_lock lock(mutex_);
  return latestValue_;
}

void VariableImpl::pub(const Payload& data, const PublishOptions&) {
  startValueTracking();
  const auto bytes = hub_->encode(data);

  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      throw DisposedError("Variable has been disposed");
    }
    if (isDuplicateLocked(bytes)) {
      latestValue_ = data;
      return;
    }
  }

  hub_->publish(subject_, bytes);

  std::scoped_lock lock(mutex_);
  lastPublished_ = bytes;
  latestValue_ = data;
}

SubscriptionHandle VariableImpl::sub(SubscriptionCallback callback, const SubscribeOptions& options) {
  startValueTracking();
  auto registration = std::make_shared<SubscriptionRegistration>();
  registration->options = options;
  registration->callback = std::move(callback);

  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      throw DisposedError("Variable has been disposed");
    }
    registration->id = nextSubscriptionId_++;
  }

  transport::SubscriptionSpec spec{subject_, options.queue, options.max};
  auto weakSelf = weak_from_this();
  std::weak_ptr<SubscriptionRegistration> weakRegistration = registration;

  registration->transportSubscription = hub_->subscribe(
      spec,
      [weakSelf, weakRegistration](ByteBuffer bytes, MessageMetadata metadata) {
        const auto self = weakSelf.lock();
        const auto registration = weakRegistration.lock();
        if (!self || !registration) {
          return;
        }

        try {
          const auto payload = self->hub_->decode(bytes);
          self->updateValue(payload);
          registration->callback(payload, metadata);
        } catch (...) {
          std::cerr << "ERROR: Subscription callback threw exception" << std::endl;
        }

        if (registration->options.max) {
          ++registration->delivered;
          if (registration->delivered >= *registration->options.max) {
            self->removeSubscription(registration->id);
          }
        }
      });

  {
    std::scoped_lock lock(mutex_);
    subscriptions_.emplace(registration->id, registration);
  }

  return SubscriptionHandle([weakSelf, id = registration->id]() noexcept {
    if (const auto self = weakSelf.lock()) {
      self->removeSubscription(id);
    }
  });
}

Payload VariableImpl::req(const Payload& data, const RequestOptions& options) const {
  return hub_->request(subject_, data, options);
}

ServiceHandle VariableImpl::serve(ServeHandler handler, const ServeOptions& options) {
  startValueTracking();
  removeService();

  auto registration = std::make_shared<ServiceRegistration>();
  registration->options = options;
  registration->handler = std::move(handler);

  const auto queueName = registration->options.queue.empty() ? subject_ + ".service" : registration->options.queue;
  transport::SubscriptionSpec spec{subject_, queueName, std::nullopt};
  auto weakSelf = weak_from_this();
  std::weak_ptr<ServiceRegistration> weakRegistration = registration;

  registration->transportSubscription = hub_->subscribe(
      spec,
      [weakSelf, weakRegistration](ByteBuffer bytes, MessageMetadata metadata) {
        const auto self = weakSelf.lock();
        const auto registration = weakRegistration.lock();
        if (!self || !registration || !metadata.reply) {
          return;
        }

        Payload requestPayload = nullptr;
        try {
          requestPayload = self->hub_->decode(bytes);
        } catch (...) {
          requestPayload = nlohmann::json{{"error", true}, {"message", "Failed to decode request payload"}};
        }

        Payload responsePayload = nullptr;
        try {
          responsePayload = registration->handler(requestPayload, metadata);
        } catch (const std::exception& error) {
          responsePayload = nlohmann::json{{"error", true}, {"message", error.what()}};
        } catch (...) {
          responsePayload = nlohmann::json{{"error", true}, {"message", "Unknown service handler error"}};
        }

        try {
          self->hub_->reply(*metadata.reply, self->hub_->encode(responsePayload));
        } catch (...) {
          std::cerr << "ERROR: Service reply failed" << std::endl;
        }
      });

  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      registration->transportSubscription->unsubscribe();
      throw DisposedError("Variable has been disposed");
    }
    service_ = registration;
  }

  return ServiceHandle([weakSelf]() noexcept {
    if (const auto self = weakSelf.lock()) {
      self->removeService();
    }
  });
}

void VariableImpl::dispose() noexcept {
  std::shared_ptr<transport::ISubscription> valueTracker;
  std::vector<std::shared_ptr<transport::ISubscription>> subscriptions;
  std::shared_ptr<transport::ISubscription> service;

  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      return;
    }
    disposed_ = true;
    stateListener_.cancel();
    valueTracker = std::move(valueTracker_);
    for (auto& [_, registration] : subscriptions_) {
      subscriptions.push_back(std::move(registration->transportSubscription));
    }
    subscriptions_.clear();
    if (service_) {
      service = std::move(service_->transportSubscription);
      service_.reset();
    }
    latestValue_.reset();
    lastPublished_.clear();
  }

  if (valueTracker) {
    valueTracker->unsubscribe();
  }
  for (const auto& subscription : subscriptions) {
    if (subscription) {
      subscription->unsubscribe();
    }
  }
  if (service) {
    service->unsubscribe();
  }
}

void VariableImpl::startValueTracking() {
  auto weakSelf = weak_from_this();
  {
    std::scoped_lock lock(mutex_);
    if (!stateListener_) {
      stateListener_ = hub_->onStateChange([weakSelf](KinopioState state) {
        if (state != KinopioState::connected) {
          return;
        }
        if (const auto self = weakSelf.lock()) {
          self->startValueTracking();
        }
      });
    }
    if (disposed_ || valueTracker_) {
      return;
    }
  }

  try {
    transport::SubscriptionSpec spec{subject_, "", std::nullopt};
    auto subscription = hub_->subscribe(
        spec,
        [weakSelf](ByteBuffer bytes, MessageMetadata) {
          if (const auto self = weakSelf.lock()) {
            try {
              self->updateValue(self->hub_->decode(bytes));
            } catch (...) {
              std::cerr << "ERROR: Value tracker decode failed" << std::endl;
            }
          }
        });

    std::scoped_lock lock(mutex_);
    if (!disposed_ && !valueTracker_) {
      valueTracker_ = std::move(subscription);
    }
  } catch (...) {
    std::cerr << "ERROR: Value tracking failed" << std::endl;
  }
}

void VariableImpl::removeSubscription(std::size_t id) noexcept {
  std::shared_ptr<transport::ISubscription> subscription;
  {
    std::scoped_lock lock(mutex_);
    const auto it = subscriptions_.find(id);
    if (it == subscriptions_.end()) {
      return;
    }
    subscription = std::move(it->second->transportSubscription);
    subscriptions_.erase(it);
  }

  if (subscription) {
    subscription->unsubscribe();
  }
}

void VariableImpl::removeService() noexcept {
  std::shared_ptr<transport::ISubscription> service;
  {
    std::scoped_lock lock(mutex_);
    if (!service_) {
      return;
    }
    service = std::move(service_->transportSubscription);
    service_.reset();
  }

  if (service) {
    service->unsubscribe();
  }
}

bool VariableImpl::isDuplicateLocked(const ByteBuffer& bytes) const {
  return bytes == lastPublished_;
}

void VariableImpl::updateValue(const Payload& payload) {
  std::scoped_lock lock(mutex_);
  if (!disposed_) {
    latestValue_ = payload;
  }
}

}  // namespace kinopio::detail
