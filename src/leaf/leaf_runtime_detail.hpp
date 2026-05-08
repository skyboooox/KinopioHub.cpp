#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json.hpp>

#include "kinopio/leaf.hpp"

namespace kinopio::leaf::detail {

struct ReleaseAsset final {
  std::string name;
  std::string downloadUrl;
};

struct LatestRelease final {
  std::string tagName;
  std::vector<ReleaseAsset> assets;
};

struct ResolvedLeafRuntimeSettings final {
  std::filesystem::path resolvedBinary;
  std::filesystem::path cacheDirectory;
  std::filesystem::path runtimeDirectory;
  std::filesystem::path configFile;
  std::filesystem::path logFile;
  std::filesystem::path pidFile;
  std::filesystem::path stateFile;
  LeafTlsMaterial tls;
  std::string serverName;
  std::string clientListenHost;
  std::uint16_t clientPort{0};
  std::string monitoringListenHost;
  std::uint16_t monitoringPort{0};
  std::string leafListenHost;
  std::uint16_t leafPort{0};
  std::vector<std::string> upstreamLeafUrls;
  std::filesystem::path upstreamCredentialsFile;
  std::filesystem::path upstreamCaFile;
  bool upstreamInsecure{false};
  std::int64_t upstreamReconnectSeconds{2};
};

[[nodiscard]] LatestRelease parseLatestReleaseJson(std::string_view jsonText);
[[nodiscard]] std::optional<ReleaseAsset> selectCurrentPlatformAsset(const LatestRelease& release);
[[nodiscard]] std::optional<std::string> parseReleaseTagFromRedirectUrl(std::string_view url);
[[nodiscard]] std::optional<std::string> parseNatsServerVersion(std::string_view versionText);
[[nodiscard]] std::string renderLeafConfig(const ResolvedLeafRuntimeSettings& settings);
[[nodiscard]] bool bridgeReadyFromVarz(const nlohmann::json& varz) noexcept;
[[nodiscard]] std::optional<std::string> versionFromVarz(const nlohmann::json& varz);

}  // namespace kinopio::leaf::detail
