#pragma once

#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

#include "kinopio/kinopio.hpp"
#include "transport/i_connection.hpp"

namespace kinopio::detail {

class HubImpl;

class VariableImpl final : public std::enable_shared_from_this<VariableImpl> {
public:
  static std::shared_ptr<VariableImpl> create(
      std::shared_ptr<HubImpl> hub,
      std::string scopeName,
      std::string variableName);

  ~VariableImpl();

  [[nodiscard]] const std::string& subject() const noexcept;
  [[nodiscard]] std::optional<Payload> value() const;
  void pub(const Payload& data, const PublishOptions& options);
  [[nodiscard]] SubscriptionHandle sub(SubscriptionCallback callback, const SubscribeOptions& options);
  [[nodiscard]] Payload req(const Payload& data, const RequestOptions& options) const;
  [[nodiscard]] ServiceHandle serve(ServeHandler handler, const ServeOptions& options);
  void dispose() noexcept;

private:
  struct SubscriptionRegistration;
  struct ServiceRegistration;

  VariableImpl(std::shared_ptr<HubImpl> hub, std::string scopeName, std::string variableName);

  void startValueTracking();
  void subscribeValueTrackerLocked(std::unique_lock<std::mutex>& lock);
  void removeSubscription(std::size_t id) noexcept;
  void removeService() noexcept;
  [[nodiscard]] bool isDuplicateLocked(const ByteBuffer& bytes) const;
  void updateValue(const Payload& payload);

  std::shared_ptr<HubImpl> hub_;
  std::string scopeName_;
  std::string variableName_;
  std::string subject_;

  mutable std::mutex mutex_;
  std::optional<Payload> latestValue_;
  ByteBuffer lastPublished_;
  bool disposed_{false};
  std::size_t nextSubscriptionId_{1};
  StateListenerHandle stateListener_;
  std::shared_ptr<transport::ISubscription> valueTracker_;
  std::unordered_map<std::size_t, std::shared_ptr<SubscriptionRegistration>> subscriptions_;
  std::shared_ptr<ServiceRegistration> service_;
};

}  // namespace kinopio::detail
