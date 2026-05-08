#pragma once

#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>

#include <nats/nats.h>

#include "transport/i_connection.hpp"

namespace kinopio::transport {

class NatsCConnection final : public IConnection, public std::enable_shared_from_this<NatsCConnection> {
public:
  NatsCConnection(KinopioOptions options, StateCallback stateCallback, ErrorCallback errorCallback);
  ~NatsCConnection() override;

  void start() override;
  void waitForConnected(std::chrono::milliseconds timeout) override;
  void reconnect(std::chrono::milliseconds timeout) override;
  void shutdown(const ShutdownOptions& options) noexcept override;

  [[nodiscard]] KinopioState state() const noexcept override;
  [[nodiscard]] bool isConnected() const noexcept override;
  [[nodiscard]] ConnectionSnapshot snapshot() const noexcept override;
  [[nodiscard]] ConnectionSnapshot probe(std::chrono::milliseconds timeout) override;

  void publish(std::string_view subject, std::span<const std::uint8_t> data) override;
  [[nodiscard]] ByteBuffer request(
      std::string_view subject,
      std::span<const std::uint8_t> data,
      std::chrono::milliseconds timeout) override;
  [[nodiscard]] std::unique_ptr<ISubscription> subscribe(
      const SubscriptionSpec& spec,
      MessageCallback callback) override;
  void reply(std::string_view replySubject, std::span<const std::uint8_t> data) override;

private:
  class Subscription;

  static void onAsyncConnected(natsConnection* connection, void* closure);
  static void onDisconnected(natsConnection* connection, void* closure);
  static void onReconnected(natsConnection* connection, void* closure);
  static void onClosed(natsConnection* connection, void* closure);
  static void onError(natsConnection* connection, natsSubscription* subscription, natsStatus status, void* closure);

  void runConnect();
  void handleNativeState(KinopioState state, std::string message = {});
  [[nodiscard]] natsConnection* connectionOrThrow() const;
  [[nodiscard]] ConnectionSnapshot buildSnapshot(natsConnection* connection, KinopioState state) const noexcept;
  static void throwOnStatus(natsStatus status, const std::string& context);

  mutable std::mutex mutex_;
  std::condition_variable stateCv_;
  KinopioOptions options_;
  StateCallback stateCallback_;
  ErrorCallback errorCallback_;
  natsConnection* connection_{nullptr};
  KinopioState state_{KinopioState::disconnected};
  bool closed_{false};
  bool started_{false};
  std::string lastError_;
  std::thread connectThread_;
  std::atomic<bool> alive_{true};
  void* delayState_{nullptr};
};

class NatsCConnectionFactory final : public IConnectionFactory {
public:
  [[nodiscard]] std::shared_ptr<IConnection> create(
      const KinopioOptions& options,
      StateCallback stateCallback,
      ErrorCallback errorCallback) override;
};

}  // namespace kinopio::transport
