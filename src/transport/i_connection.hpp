#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>

#include "kinopio/types.hpp"

namespace kinopio::transport {

struct SubscriptionSpec final {
  std::string subject;
  std::string queue;
  std::optional<std::size_t> max;
};

using MessageCallback = std::function<void(ByteBuffer, MessageMetadata)>;
using StateCallback = std::function<void(KinopioState)>;
using ErrorCallback = std::function<void(std::string)>;

struct ConnectionSnapshot final {
  KinopioState state{KinopioState::disconnected};
  bool connected{false};
  std::optional<std::string> connectedUrl;
  std::optional<std::string> serverId;
  std::optional<std::chrono::nanoseconds> roundTripTime;
};

enum class ShutdownMode {
  immediate,
  graceful,
};

struct ShutdownOptions final {
  ShutdownMode mode{ShutdownMode::immediate};
  std::chrono::milliseconds timeout{30000};
};

class ISubscription {
public:
  virtual ~ISubscription() = default;
  virtual void unsubscribe() noexcept = 0;
};

class IConnection {
public:
  virtual ~IConnection() = default;

  virtual void start() = 0;
  virtual void waitForConnected(std::chrono::milliseconds timeout) = 0;
  virtual void reconnect(std::chrono::milliseconds timeout) = 0;
  virtual void shutdown(const ShutdownOptions& options) noexcept = 0;

  [[nodiscard]] virtual KinopioState state() const noexcept = 0;
  [[nodiscard]] virtual bool isConnected() const noexcept = 0;
  [[nodiscard]] virtual ConnectionSnapshot snapshot() const noexcept = 0;
  [[nodiscard]] virtual ConnectionSnapshot probe(std::chrono::milliseconds timeout) = 0;

  virtual void publish(std::string_view subject, std::span<const std::uint8_t> data) = 0;
  [[nodiscard]] virtual ByteBuffer request(
      std::string_view subject,
      std::span<const std::uint8_t> data,
      std::chrono::milliseconds timeout) = 0;
  [[nodiscard]] virtual std::unique_ptr<ISubscription> subscribe(
      const SubscriptionSpec& spec,
      MessageCallback callback) = 0;
  virtual void reply(std::string_view replySubject, std::span<const std::uint8_t> data) = 0;
};

class IConnectionFactory {
public:
  virtual ~IConnectionFactory() = default;

  [[nodiscard]] virtual std::shared_ptr<IConnection> create(
      const KinopioOptions& options,
      StateCallback stateCallback,
      ErrorCallback errorCallback) = 0;
};

[[nodiscard]] std::shared_ptr<IConnectionFactory> makeNatsCConnectionFactory();

}  // namespace kinopio::transport
