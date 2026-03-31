#include "kinopio/kinopio.hpp"

#include <utility>

#include "detail/hub_impl.hpp"
#include "detail/scope_impl.hpp"
#include "detail/variable_impl.hpp"

namespace kinopio {
namespace {

template <typename T>
const std::shared_ptr<T>& requireImpl(const std::shared_ptr<T>& impl, const char* owner) {
  if (!impl) {
    throw DisposedError(std::string(owner) + " handle is not initialized");
  }
  return impl;
}

}  // namespace

KinopioError::KinopioError(std::string message, std::optional<int> nativeStatus)
    : std::runtime_error(std::move(message)), nativeStatus_(nativeStatus) {}

const std::optional<int>& KinopioError::nativeStatus() const noexcept {
  return nativeStatus_;
}

Scope::Scope(std::shared_ptr<detail::ScopeImpl> impl) : impl_(std::move(impl)) {}

Variable Scope::getVariable(std::string_view name) const {
  return Variable(requireImpl(impl_, "Scope")->getVariable(std::string(name)));
}

bool Scope::valid() const noexcept {
  return static_cast<bool>(impl_);
}

KinopioHub::KinopioHub(KinopioOptions options) : impl_(detail::HubImpl::create(std::move(options))) {}

KinopioHub::KinopioHub(std::shared_ptr<detail::HubImpl> impl) : impl_(std::move(impl)) {}

KinopioHub::~KinopioHub() = default;

void KinopioHub::connected(std::chrono::milliseconds timeout) const {
  requireImpl(impl_, "KinopioHub")->connected(timeout);
}

void KinopioHub::reconnect() const {
  requireImpl(impl_, "KinopioHub")->reconnect();
}

Payload KinopioHub::request(std::string_view subject, const Payload& data, const RequestOptions& options) const {
  return requireImpl(impl_, "KinopioHub")->request(subject, data, options);
}

void KinopioHub::dispose() const noexcept {
  if (impl_) {
    impl_->dispose();
  }
}

Scope KinopioHub::getScope(std::string_view name) const {
  return Scope(requireImpl(impl_, "KinopioHub")->getScope(name));
}

StateListenerHandle KinopioHub::onStateChange(StateChangeListener listener) const {
  return requireImpl(impl_, "KinopioHub")->onStateChange(std::move(listener));
}

KinopioState KinopioHub::state() const noexcept {
  return impl_ ? impl_->state() : KinopioState::disconnected;
}

bool KinopioHub::isConnected() const noexcept {
  return impl_ && impl_->isConnected();
}

bool KinopioHub::valid() const noexcept {
  return static_cast<bool>(impl_);
}

Variable::Variable(std::shared_ptr<detail::VariableImpl> impl) : impl_(std::move(impl)) {}

const std::string& Variable::subject() const {
  return requireImpl(impl_, "Variable")->subject();
}

std::optional<Payload> Variable::value() const {
  return requireImpl(impl_, "Variable")->value();
}

void Variable::pub(const Payload& data, const PublishOptions& options) const {
  requireImpl(impl_, "Variable")->pub(data, options);
}

SubscriptionHandle Variable::sub(SubscriptionCallback callback, const SubscribeOptions& options) const {
  return requireImpl(impl_, "Variable")->sub(std::move(callback), options);
}

Payload Variable::req(const Payload& data, const RequestOptions& options) const {
  return requireImpl(impl_, "Variable")->req(data, options);
}

ServiceHandle Variable::serve(ServeHandler handler, const ServeOptions& options) const {
  return requireImpl(impl_, "Variable")->serve(std::move(handler), options);
}

void Variable::dispose() const noexcept {
  if (impl_) {
    impl_->dispose();
  }
}

bool Variable::valid() const noexcept {
  return static_cast<bool>(impl_);
}

}  // namespace kinopio
