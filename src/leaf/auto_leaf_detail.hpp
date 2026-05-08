#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "kinopio/leaf.hpp"

namespace kinopio::leaf::detail {

struct DiscoveryAnnouncement final {
  std::string discoveryNamespace;
  std::string nodeId;
  AutoLeafState state{AutoLeafState::discovering};
  bool leader{false};
  int backboneScore{0};
  std::optional<std::string> leaderLeafUrl;
  std::optional<std::string> leaderMonitoringUrl;
};

[[nodiscard]] std::string toString(AutoLeafState state);
[[nodiscard]] std::optional<AutoLeafState> autoLeafStateFromString(std::string_view value);
[[nodiscard]] std::string serializeDiscoveryAnnouncement(const DiscoveryAnnouncement& announcement);
[[nodiscard]] std::optional<DiscoveryAnnouncement> parseDiscoveryAnnouncement(std::string_view jsonText);

struct DiscoveryPacket final {
  std::string payload;
};

class DiscoveryChannel {
public:
  virtual ~DiscoveryChannel() = default;

  virtual void publish(std::string_view payload) = 0;
  [[nodiscard]] virtual std::vector<DiscoveryPacket> drain() = 0;
};

class InMemoryDiscoveryBus final {
public:
  InMemoryDiscoveryBus() = default;

  [[nodiscard]] std::shared_ptr<DiscoveryChannel> openChannel();

private:
  class ChannelImpl;

  void attach(const std::shared_ptr<ChannelImpl>& channel);
  void broadcast(std::string payload, const ChannelImpl* sender);

  std::mutex mutex_;
  std::vector<std::weak_ptr<ChannelImpl>> channels_;
};

struct AutoLeafTestEnvironment final {
  std::shared_ptr<InMemoryDiscoveryBus> discoveryBus;
  std::function<LeafRuntimeSnapshot(const AutoLeafOptions&)> leafSnapshotFactory;
};

class AutoLeafFactory final {
public:
  [[nodiscard]] static AutoLeafHandle makeHandle(std::shared_ptr<AutoLeafImpl> impl);
  [[nodiscard]] static AutoLeafHandle startForTesting(
      const AutoLeafOptions& options,
      AutoLeafTestEnvironment environment);
};

}  // namespace kinopio::leaf::detail
