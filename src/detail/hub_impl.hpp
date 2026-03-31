#pragma once

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "kinopio/kinopio.hpp"
#include "transport/i_connection.hpp"

namespace kinopio::detail {

class ScopeImpl;
class VariableImpl;

class HubImpl final : public std::enable_shared_from_this<HubImpl> {
public:
  static std::shared_ptr<HubImpl> create(
      KinopioOptions options,
      std::shared_ptr<transport::IConnectionFactory> factory = {});

  ~HubImpl();

  void connected(std::chrono::milliseconds timeout) const;
  [[nodiscard]] Payload request(std::string_view subject, const Payload& data, const RequestOptions& options) const;
  void publish(std::string_view subject, const ByteBuffer& bytes) const;
  [[nodiscard]] ByteBuffer encode(const Payload& payload) const;
  [[nodiscard]] Payload decode(std::span<const std::uint8_t> bytes) const;
  [[nodiscard]] std::shared_ptr<transport::ISubscription> subscribe(
      const transport::SubscriptionSpec& spec,
      transport::MessageCallback callback) const;
  void reply(std::string_view replySubject, const ByteBuffer& bytes) const;
  void reconnect();
  void dispose() noexcept;

  [[nodiscard]] std::shared_ptr<ScopeImpl> getScope(std::string_view name);
  [[nodiscard]] StateListenerHandle onStateChange(StateChangeListener listener);
  [[nodiscard]] KinopioState state() const noexcept;
  [[nodiscard]] bool isConnected() const noexcept;
  [[nodiscard]] bool isDisposed() const noexcept;
  [[nodiscard]] const KinopioOptions& options() const noexcept;

private:
  explicit HubImpl(KinopioOptions options, std::shared_ptr<transport::IConnectionFactory> factory);

  void initialize();
  void handleTransportStateChange(KinopioState state);
  void handleTransportError(std::string message);
  [[nodiscard]] std::shared_ptr<transport::IConnection> requireConnection() const;
  [[nodiscard]] std::shared_ptr<const Codec> codec() const;

  mutable std::mutex mutex_;
  mutable std::condition_variable stateCv_;
  KinopioOptions options_;
  std::shared_ptr<const Codec> codec_;
  std::shared_ptr<transport::IConnectionFactory> connectionFactory_;
  std::shared_ptr<transport::IConnection> connection_;
  std::unordered_map<std::string, std::shared_ptr<ScopeImpl>> scopes_;
  std::unordered_map<std::size_t, StateChangeListener> listeners_;
  std::size_t nextListenerId_{1};
  KinopioState state_{KinopioState::disconnected};
  bool disposed_{false};
  std::string lastError_;
};

}  // namespace kinopio::detail
