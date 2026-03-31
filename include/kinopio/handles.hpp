#pragma once

#include <functional>
#include <utility>

namespace kinopio {

class StateListenerHandle final {
public:
  StateListenerHandle() = default;
  explicit StateListenerHandle(std::function<void()> cancelFn) : cancelFn_(std::move(cancelFn)), active_(static_cast<bool>(cancelFn_)) {}
  ~StateListenerHandle() { cancel(); }

  StateListenerHandle(const StateListenerHandle&) = delete;
  StateListenerHandle& operator=(const StateListenerHandle&) = delete;

  StateListenerHandle(StateListenerHandle&& other) noexcept
      : cancelFn_(std::move(other.cancelFn_)), active_(std::exchange(other.active_, false)) {}

  StateListenerHandle& operator=(StateListenerHandle&& other) noexcept {
    if (this != &other) {
      cancel();
      cancelFn_ = std::move(other.cancelFn_);
      active_ = std::exchange(other.active_, false);
    }
    return *this;
  }

  void cancel() noexcept {
    if (active_ && cancelFn_) {
      active_ = false;
      cancelFn_();
    }
  }

  [[nodiscard]] bool active() const noexcept { return active_; }
  explicit operator bool() const noexcept { return active_; }

private:
  std::function<void()> cancelFn_;
  bool active_{false};
};

class SubscriptionHandle final {
public:
  SubscriptionHandle() = default;
  explicit SubscriptionHandle(std::function<void()> unsubscribeFn)
      : unsubscribeFn_(std::move(unsubscribeFn)), active_(static_cast<bool>(unsubscribeFn_)) {}
  ~SubscriptionHandle() { unsubscribe(); }

  SubscriptionHandle(const SubscriptionHandle&) = delete;
  SubscriptionHandle& operator=(const SubscriptionHandle&) = delete;

  SubscriptionHandle(SubscriptionHandle&& other) noexcept
      : unsubscribeFn_(std::move(other.unsubscribeFn_)), active_(std::exchange(other.active_, false)) {}

  SubscriptionHandle& operator=(SubscriptionHandle&& other) noexcept {
    if (this != &other) {
      unsubscribe();
      unsubscribeFn_ = std::move(other.unsubscribeFn_);
      active_ = std::exchange(other.active_, false);
    }
    return *this;
  }

  void unsubscribe() noexcept {
    if (active_ && unsubscribeFn_) {
      active_ = false;
      unsubscribeFn_();
    }
  }

  [[nodiscard]] bool active() const noexcept { return active_; }
  explicit operator bool() const noexcept { return active_; }

private:
  std::function<void()> unsubscribeFn_;
  bool active_{false};
};

class ServiceHandle final {
public:
  ServiceHandle() = default;
  explicit ServiceHandle(std::function<void()> unsubscribeFn)
      : unsubscribeFn_(std::move(unsubscribeFn)), active_(static_cast<bool>(unsubscribeFn_)) {}
  ~ServiceHandle() { unsubscribe(); }

  ServiceHandle(const ServiceHandle&) = delete;
  ServiceHandle& operator=(const ServiceHandle&) = delete;

  ServiceHandle(ServiceHandle&& other) noexcept
      : unsubscribeFn_(std::move(other.unsubscribeFn_)), active_(std::exchange(other.active_, false)) {}

  ServiceHandle& operator=(ServiceHandle&& other) noexcept {
    if (this != &other) {
      unsubscribe();
      unsubscribeFn_ = std::move(other.unsubscribeFn_);
      active_ = std::exchange(other.active_, false);
    }
    return *this;
  }

  void unsubscribe() noexcept {
    if (active_ && unsubscribeFn_) {
      active_ = false;
      unsubscribeFn_();
    }
  }

  [[nodiscard]] bool active() const noexcept { return active_; }
  explicit operator bool() const noexcept { return active_; }

private:
  std::function<void()> unsubscribeFn_;
  bool active_{false};
};

}  // namespace kinopio
