#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <thread>

#include <nlohmann/json.hpp>

#include "leaf/auto_leaf_detail.hpp"

namespace {

[[nodiscard]] std::filesystem::path makeTempPath(std::string_view prefix) {
  const auto root = std::filesystem::temp_directory_path() / "kinopiohub-auto-leaf-tests";
  std::filesystem::create_directories(root);
  return root / (std::string(prefix) + "-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
}

[[nodiscard]] bool waitUntil(
    std::chrono::milliseconds timeout,
    const std::function<bool()>& predicate) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds{20});
  }
  return predicate();
}

[[nodiscard]] kinopio::leaf::LeafRuntimeSnapshot makeSnapshot(
    std::string_view advertiseHost,
    std::uint16_t leafPort,
    std::uint16_t monitoringPort = 8222) {
  kinopio::leaf::LeafRuntimeSnapshot snapshot;
  snapshot.processRunning = true;
  snapshot.localReady = true;
  snapshot.bridgeReady = true;
  snapshot.clientUrl = "nats://127.0.0.1:4223";
  snapshot.monitoringUrl = "http://127.0.0.1:" + std::to_string(monitoringPort);
  snapshot.leafListenUrl = "tls://" + std::string(advertiseHost) + ":" + std::to_string(leafPort);
  return snapshot;
}

}  // namespace

TEST_CASE("auto leaf discovery announcement round-trips through json") {
  kinopio::leaf::detail::DiscoveryAnnouncement announcement;
  announcement.discoveryNamespace = "demo";
  announcement.nodeId = "node-a";
  announcement.state = kinopio::leaf::AutoLeafState::leader;
  announcement.leader = true;
  announcement.backboneScore = 120;
  announcement.leaderLeafUrl = "tls://10.0.0.10:7422";
  announcement.leaderMonitoringUrl = "http://10.0.0.10:8222";

  const auto serialized = kinopio::leaf::detail::serializeDiscoveryAnnouncement(announcement);
  const auto parsed = kinopio::leaf::detail::parseDiscoveryAnnouncement(serialized);
  REQUIRE(parsed.has_value());
  CHECK(parsed->discoveryNamespace == "demo");
  CHECK(parsed->nodeId == "node-a");
  CHECK(parsed->state == kinopio::leaf::AutoLeafState::leader);
  CHECK(parsed->leader);
  CHECK(parsed->backboneScore == 120);
  REQUIRE(parsed->leaderLeafUrl.has_value());
  CHECK(*parsed->leaderLeafUrl == "tls://10.0.0.10:7422");
}

TEST_CASE("auto leaf elects a single leader and followers observe it") {
  auto bus = std::make_shared<kinopio::leaf::detail::InMemoryDiscoveryBus>();
  const auto tempRoot = makeTempPath("election");
  std::filesystem::create_directories(tempRoot);

  kinopio::leaf::AutoLeafOptions leaderOptions;
  leaderOptions.discoveryNamespace = "cluster-a";
  leaderOptions.nodeId = "node-a";
  leaderOptions.cacheDirectory = tempRoot / "node-a";
  leaderOptions.manifestFile = tempRoot / "node-a" / "manifest.json";
  leaderOptions.nodeIdentityFile = tempRoot / "node-a" / "node-id.txt";
  leaderOptions.advertiseHost = "10.0.0.1";
  leaderOptions.backboneScoreOverride = 200;
  leaderOptions.heartbeatInterval = std::chrono::milliseconds{50};
  leaderOptions.initialDiscoveryWindow = std::chrono::milliseconds{60};
  leaderOptions.leaderTimeout = std::chrono::milliseconds{180};
  leaderOptions.leaderGracePeriod = std::chrono::milliseconds{220};
  leaderOptions.electionHoldoff = std::chrono::milliseconds{80};
  leaderOptions.leafRuntime.leafPort = 7422;

  auto followerOptions = leaderOptions;
  followerOptions.nodeId = "node-b";
  followerOptions.cacheDirectory = tempRoot / "node-b";
  followerOptions.manifestFile = tempRoot / "node-b" / "manifest.json";
  followerOptions.nodeIdentityFile = tempRoot / "node-b" / "node-id.txt";
  followerOptions.advertiseHost = "10.0.0.2";
  followerOptions.backboneScoreOverride = 100;
  followerOptions.leafRuntime.leafPort = 7423;

  kinopio::leaf::detail::AutoLeafTestEnvironment environment;
  environment.discoveryBus = bus;
  environment.leafSnapshotFactory = [](const kinopio::leaf::AutoLeafOptions& options) {
    const auto leafPort = options.leafRuntime.leafPort == 0 ? static_cast<std::uint16_t>(7422) : options.leafRuntime.leafPort;
    return makeSnapshot(options.advertiseHost, leafPort);
  };

  auto leaderHandle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(leaderOptions, environment);
  auto followerHandle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(followerOptions, environment);

  REQUIRE(waitUntil(std::chrono::seconds{3}, [&]() {
    const auto leaderSnapshot = leaderHandle.snapshot();
    const auto followerSnapshot = followerHandle.snapshot();
    return leaderSnapshot.state == kinopio::leaf::AutoLeafState::leader &&
        followerSnapshot.state == kinopio::leaf::AutoLeafState::followingLeader;
  }));

  const auto leaderSnapshot = leaderHandle.snapshot();
  const auto followerSnapshot = followerHandle.snapshot();
  CHECK(leaderSnapshot.nodeId == "node-a");
  REQUIRE(leaderSnapshot.localLeaf.has_value());
  CHECK(followerSnapshot.leaderNodeId == std::optional<std::string>{"node-a"});
  CHECK(followerSnapshot.leaderLeafUrl == std::optional<std::string>{"tls://10.0.0.1:7422"});
}

TEST_CASE("auto leaf follower takes over after grace and recovered old leader does not flap back") {
  auto bus = std::make_shared<kinopio::leaf::detail::InMemoryDiscoveryBus>();
  const auto tempRoot = makeTempPath("takeover");
  std::filesystem::create_directories(tempRoot);

  kinopio::leaf::AutoLeafOptions firstOptions;
  firstOptions.discoveryNamespace = "cluster-b";
  firstOptions.nodeId = "node-a";
  firstOptions.cacheDirectory = tempRoot / "node-a";
  firstOptions.manifestFile = tempRoot / "node-a" / "manifest.json";
  firstOptions.nodeIdentityFile = tempRoot / "node-a" / "node-id.txt";
  firstOptions.advertiseHost = "10.0.0.11";
  firstOptions.backboneScoreOverride = 200;
  firstOptions.heartbeatInterval = std::chrono::milliseconds{50};
  firstOptions.initialDiscoveryWindow = std::chrono::milliseconds{60};
  firstOptions.leaderTimeout = std::chrono::milliseconds{180};
  firstOptions.leaderGracePeriod = std::chrono::milliseconds{220};
  firstOptions.electionHoldoff = std::chrono::milliseconds{80};
  firstOptions.leafRuntime.leafPort = 7522;

  auto secondOptions = firstOptions;
  secondOptions.nodeId = "node-b";
  secondOptions.cacheDirectory = tempRoot / "node-b";
  secondOptions.manifestFile = tempRoot / "node-b" / "manifest.json";
  secondOptions.nodeIdentityFile = tempRoot / "node-b" / "node-id.txt";
  secondOptions.advertiseHost = "10.0.0.12";
  secondOptions.backboneScoreOverride = 120;
  secondOptions.leafRuntime.leafPort = 7523;

  kinopio::leaf::detail::AutoLeafTestEnvironment environment;
  environment.discoveryBus = bus;
  environment.leafSnapshotFactory = [](const kinopio::leaf::AutoLeafOptions& options) {
    const auto leafPort = options.leafRuntime.leafPort == 0 ? static_cast<std::uint16_t>(7422) : options.leafRuntime.leafPort;
    return makeSnapshot(options.advertiseHost, leafPort, static_cast<std::uint16_t>(8200 + (leafPort % 100)));
  };

  auto firstHandle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(firstOptions, environment);
  auto secondHandle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(secondOptions, environment);

  REQUIRE(waitUntil(std::chrono::seconds{3}, [&]() {
    return firstHandle.snapshot().state == kinopio::leaf::AutoLeafState::leader &&
        secondHandle.snapshot().state == kinopio::leaf::AutoLeafState::followingLeader;
  }));

  firstHandle.stop();

  REQUIRE(waitUntil(std::chrono::seconds{3}, [&]() {
    return secondHandle.snapshot().state == kinopio::leaf::AutoLeafState::leader;
  }));
  CHECK(secondHandle.snapshot().leaderNodeId == std::optional<std::string>{"node-b"});

  auto recoveredHandle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(firstOptions, environment);
  REQUIRE(waitUntil(std::chrono::seconds{3}, [&]() {
    return secondHandle.snapshot().state == kinopio::leaf::AutoLeafState::leader &&
        recoveredHandle.snapshot().state == kinopio::leaf::AutoLeafState::followingLeader;
  }));

  CHECK(secondHandle.snapshot().leaderNodeId == std::optional<std::string>{"node-b"});
  CHECK(recoveredHandle.snapshot().leaderNodeId == std::optional<std::string>{"node-b"});
}

TEST_CASE("auto leaf persists node identity and writes a discovery manifest") {
  auto bus = std::make_shared<kinopio::leaf::detail::InMemoryDiscoveryBus>();
  const auto tempRoot = makeTempPath("identity");
  const auto manifestPath = tempRoot / "manifest.json";
  const auto nodeIdPath = tempRoot / "node-id.txt";
  std::filesystem::create_directories(tempRoot);

  kinopio::leaf::AutoLeafOptions options;
  options.discoveryNamespace = "cluster-c";
  options.cacheDirectory = tempRoot;
  options.manifestFile = manifestPath;
  options.nodeIdentityFile = nodeIdPath;
  options.advertiseHost = "10.0.0.21";
  options.backboneScoreOverride = 1;
  options.heartbeatInterval = std::chrono::milliseconds{40};
  options.initialDiscoveryWindow = std::chrono::milliseconds{40};
  options.leaderTimeout = std::chrono::milliseconds{120};
  options.leaderGracePeriod = std::chrono::milliseconds{160};
  options.electionHoldoff = std::chrono::milliseconds{60};
  options.leafRuntime.leafPort = 7622;

  kinopio::leaf::detail::AutoLeafTestEnvironment environment;
  environment.discoveryBus = bus;
  environment.leafSnapshotFactory = [](const kinopio::leaf::AutoLeafOptions& autoLeafOptions) {
    return makeSnapshot(autoLeafOptions.advertiseHost, autoLeafOptions.leafRuntime.leafPort);
  };

  std::string firstNodeId;
  {
    auto handle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(options, environment);
    REQUIRE(waitUntil(std::chrono::seconds{2}, [&]() {
      return handle.snapshot().state == kinopio::leaf::AutoLeafState::leader;
    }));

    const auto snapshot = handle.snapshot();
    firstNodeId = snapshot.nodeId;
    REQUIRE_FALSE(firstNodeId.empty());

    std::ifstream manifestInput(manifestPath);
    REQUIRE(manifestInput.good());
    nlohmann::json manifest;
    manifestInput >> manifest;
    CHECK(manifest.at("state").get<std::string>() == "leader");
    CHECK(manifest.at("nodeId").get<std::string>() == firstNodeId);
    CHECK(manifest.at("leaderNodeId").get<std::string>() == firstNodeId);
  }

  auto restartedHandle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(options, environment);
  REQUIRE(waitUntil(std::chrono::seconds{2}, [&]() {
    return restartedHandle.snapshot().state == kinopio::leaf::AutoLeafState::leader;
  }));
  CHECK(restartedHandle.snapshot().nodeId == firstNodeId);
}

TEST_CASE("auto leaf stop is idempotent and clears leader metadata from snapshot and manifest") {
  auto bus = std::make_shared<kinopio::leaf::detail::InMemoryDiscoveryBus>();
  const auto tempRoot = makeTempPath("stop");
  const auto manifestPath = tempRoot / "manifest.json";
  std::filesystem::create_directories(tempRoot);

  kinopio::leaf::AutoLeafOptions options;
  options.discoveryNamespace = "cluster-stop";
  options.nodeId = "node-stop";
  options.cacheDirectory = tempRoot;
  options.manifestFile = manifestPath;
  options.nodeIdentityFile = tempRoot / "node-id.txt";
  options.advertiseHost = "10.0.0.31";
  options.backboneScoreOverride = 10;
  options.heartbeatInterval = std::chrono::milliseconds{40};
  options.initialDiscoveryWindow = std::chrono::milliseconds{40};
  options.leaderTimeout = std::chrono::milliseconds{120};
  options.leaderGracePeriod = std::chrono::milliseconds{160};
  options.electionHoldoff = std::chrono::milliseconds{60};
  options.leafRuntime.leafPort = 7722;

  kinopio::leaf::detail::AutoLeafTestEnvironment environment;
  environment.discoveryBus = bus;
  environment.leafSnapshotFactory = [](const kinopio::leaf::AutoLeafOptions& autoLeafOptions) {
    return makeSnapshot(autoLeafOptions.advertiseHost, autoLeafOptions.leafRuntime.leafPort, 8322);
  };

  auto handle = kinopio::leaf::detail::AutoLeafFactory::startForTesting(options, environment);
  REQUIRE(waitUntil(std::chrono::seconds{2}, [&]() {
    return handle.snapshot().state == kinopio::leaf::AutoLeafState::leader;
  }));

  handle.stop();
  handle.stop();

  const auto snapshot = handle.snapshot();
  CHECK_FALSE(handle.valid());
  CHECK(snapshot.state == kinopio::leaf::AutoLeafState::stopped);
  CHECK_FALSE(snapshot.localLeaf.has_value());
  CHECK_FALSE(snapshot.leaderNodeId.has_value());
  CHECK_FALSE(snapshot.leaderLeafUrl.has_value());
  CHECK_FALSE(snapshot.leaderMonitoringUrl.has_value());
  CHECK_FALSE(snapshot.lastError.has_value());

  std::ifstream manifestInput(manifestPath);
  REQUIRE(manifestInput.good());
  nlohmann::json manifest;
  manifestInput >> manifest;
  CHECK(manifest.at("state").get<std::string>() == "stopped");
  CHECK(manifest.at("leaderNodeId").is_null());
  CHECK(manifest.at("leaderLeafUrl").is_null());
  CHECK(manifest.at("leaderMonitoringUrl").is_null());
  CHECK(manifest.at("localLeaf").is_null());
}
