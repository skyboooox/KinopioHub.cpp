#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include <nlohmann/json.hpp>

namespace kinopio {

class Codec;

enum class KinopioState {
  disconnected,
  connecting,
  connected,
  error,
};

class Payload final : public std::variant<std::nullptr_t, nlohmann::json, std::string, std::vector<std::uint8_t>> {
public:
  using Base = std::variant<std::nullptr_t, nlohmann::json, std::string, std::vector<std::uint8_t>>;
  using Base::Base;
  using Base::operator=;
};

using ByteBuffer = std::vector<std::uint8_t>;

struct PublishOptions final {};

struct RequestOptions final {
  std::chrono::milliseconds timeout{5000};
};

struct SubscribeOptions final {
  std::string queue;
  std::optional<std::size_t> max;
};

struct ServeOptions final {
  std::string queue;
};

struct MessageMetadata final {
  std::string subject;
  std::optional<std::string> reply;
};

struct KinopioOptions final {
  bool debug{false};
  std::vector<std::string> servers{"nats://demo.nats.io:4222"};
  bool noEcho{false};
  bool noRandomize{true};
  int maxReconnectAttempts{-1};
  bool waitOnFirstConnect{true};
  std::chrono::milliseconds reconnectTimeout{5000};
  std::chrono::milliseconds reconnectTimeWait{500};
  std::chrono::milliseconds pingInterval{3000};
  int maxPingOut{3};
  std::chrono::milliseconds timeout{3000};
  bool autoRetry{true};
  std::chrono::milliseconds retryDelay{1000};
  std::chrono::milliseconds maxRetryDelay{30000};
  double retryBackoffFactor{1.5};
  std::shared_ptr<const Codec> codec;
  int deliveryThreadPoolSize{4};
};

using StateChangeListener = std::function<void(KinopioState)>;
using SubscriptionCallback = std::function<void(const Payload&, const MessageMetadata&)>;
using ServeHandler = std::function<Payload(const Payload&, const MessageMetadata&)>;

}  // namespace kinopio
