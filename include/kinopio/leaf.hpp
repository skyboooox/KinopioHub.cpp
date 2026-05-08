#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "kinopio/errors.hpp"

namespace kinopio::leaf {

namespace detail {
class LeafRuntimeImpl;
class AutoLeafImpl;
class AutoLeafFactory;
}

struct LeafTlsMaterial final {
  std::filesystem::path caCertificateFile;
  std::filesystem::path serverCertificateFile;
  std::filesystem::path serverPrivateKeyFile;
};

struct LeafRuntimeOptions final {
  std::filesystem::path natsServerBinary;
  std::filesystem::path cacheDirectory;
  std::filesystem::path runtimeDirectory;
  bool allowDownload{true};

  std::string serverName;
  std::string clientListenHost{"127.0.0.1"};
  std::uint16_t clientPort{0};
  std::string monitoringListenHost{"127.0.0.1"};
  std::uint16_t monitoringPort{0};
  std::string leafListenHost{"127.0.0.1"};
  std::uint16_t leafPort{0};

  std::vector<std::string> upstreamLeafUrls;
  std::filesystem::path upstreamCredentialsFile;
  std::filesystem::path upstreamCaFile;
  bool upstreamInsecure{false};
  std::chrono::seconds upstreamReconnectInterval{2};

  std::chrono::milliseconds localReadyTimeout{5000};
};

struct LeafRuntimeSnapshot final {
  bool processRunning{false};
  bool localReady{false};
  bool bridgeReady{false};
  std::optional<std::uint64_t> processId;
  std::optional<std::string> lastError;
  std::string version;

  std::filesystem::path resolvedBinary;
  std::filesystem::path cacheDirectory;
  std::filesystem::path runtimeDirectory;
  std::filesystem::path configFile;
  std::filesystem::path logFile;
  std::filesystem::path pidFile;
  std::filesystem::path stateFile;
  LeafTlsMaterial tls;

  std::string clientUrl;
  std::string monitoringUrl;
  std::string leafListenUrl;
};

class LeafRuntimeHandle final {
public:
  LeafRuntimeHandle() = default;
  ~LeafRuntimeHandle();

  LeafRuntimeHandle(const LeafRuntimeHandle&) = delete;
  LeafRuntimeHandle& operator=(const LeafRuntimeHandle&) = delete;
  LeafRuntimeHandle(LeafRuntimeHandle&&) noexcept;
  LeafRuntimeHandle& operator=(LeafRuntimeHandle&&) noexcept;

  [[nodiscard]] LeafRuntimeSnapshot snapshot() const;
  void stop(std::chrono::milliseconds timeout = std::chrono::seconds{5}) noexcept;
  [[nodiscard]] bool valid() const noexcept;

private:
  explicit LeafRuntimeHandle(std::shared_ptr<detail::LeafRuntimeImpl> impl);

  std::shared_ptr<detail::LeafRuntimeImpl> impl_;

  friend LeafRuntimeHandle startLeafNode(const LeafRuntimeOptions& options);
};

[[nodiscard]] std::filesystem::path defaultCacheDirectory();
[[nodiscard]] LeafRuntimeHandle startLeafNode(const LeafRuntimeOptions& options = {});

enum class AutoLeafState {
  discovering,
  followingLeader,
  leaderMissingGrace,
  electing,
  startingLeaf,
  leader,
  stopped,
};

class AutoLeafHandle;

struct AutoLeafOptions final {
  std::string discoveryNamespace{"default"};
  std::string nodeId;
  std::filesystem::path cacheDirectory;
  std::filesystem::path nodeIdentityFile;
  std::filesystem::path manifestFile;
  std::string advertiseHost;
  std::string discoveryBindHost{"0.0.0.0"};
  std::string discoveryBroadcastAddress{"255.255.255.255"};
  std::uint16_t discoveryPort{42884};
  std::optional<int> backboneScoreOverride;
  std::chrono::milliseconds heartbeatInterval{250};
  std::chrono::milliseconds initialDiscoveryWindow{500};
  std::chrono::milliseconds leaderTimeout{900};
  std::chrono::milliseconds leaderGracePeriod{1200};
  std::chrono::milliseconds electionHoldoff{300};
  std::chrono::milliseconds backboneProbeTimeout{200};
  LeafRuntimeOptions leafRuntime;
};

struct AutoLeafSnapshot final {
  AutoLeafState state{AutoLeafState::stopped};
  std::string nodeId;
  std::string discoveryNamespace;
  int backboneScore{0};
  std::optional<std::string> leaderNodeId;
  std::optional<std::string> leaderLeafUrl;
  std::optional<std::string> leaderMonitoringUrl;
  std::optional<std::string> lastError;
  std::filesystem::path nodeIdentityFile;
  std::filesystem::path manifestFile;
  std::optional<LeafRuntimeSnapshot> localLeaf;
};

class AutoLeafHandle final {
public:
  AutoLeafHandle() = default;
  ~AutoLeafHandle();

  AutoLeafHandle(const AutoLeafHandle&) = delete;
  AutoLeafHandle& operator=(const AutoLeafHandle&) = delete;
  AutoLeafHandle(AutoLeafHandle&&) noexcept;
  AutoLeafHandle& operator=(AutoLeafHandle&&) noexcept;

  [[nodiscard]] AutoLeafSnapshot snapshot() const;
  void stop(std::chrono::milliseconds timeout = std::chrono::seconds{5}) noexcept;
  [[nodiscard]] bool valid() const noexcept;

private:
  explicit AutoLeafHandle(std::shared_ptr<detail::AutoLeafImpl> impl);

  std::shared_ptr<detail::AutoLeafImpl> impl_;

  friend AutoLeafHandle startAutoLeaf(const AutoLeafOptions& options);
  friend class detail::AutoLeafFactory;
};

[[nodiscard]] AutoLeafHandle startAutoLeaf(const AutoLeafOptions& options = {});

}  // namespace kinopio::leaf
