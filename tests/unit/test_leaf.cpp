#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "leaf/leaf_runtime_detail.hpp"

TEST_CASE("leaf release parser keeps stable tag and assets") {
  const auto release = kinopio::leaf::detail::parseLatestReleaseJson(R"json(
    {
      "tag_name": "v2.14.0",
      "assets": [
        {
          "name": "nats-server-v2.14.0-darwin-arm64.tar.gz",
          "browser_download_url": "https://example.test/darwin-arm64"
        },
        {
          "name": "nats-server-v2.14.0-linux-amd64.tar.gz",
          "browser_download_url": "https://example.test/linux-amd64"
        }
      ]
    }
  )json");

  CHECK(release.tagName == "v2.14.0");
  REQUIRE(release.assets.size() == 2);
  CHECK(release.assets.front().downloadUrl == "https://example.test/darwin-arm64");
}

TEST_CASE("leaf asset selection chooses the current platform archive") {
  kinopio::leaf::detail::LatestRelease release;
  release.tagName = "v2.14.0";
  release.assets = {
      {"nats-server-v2.14.0-darwin-arm64.tar.gz", "https://example.test/darwin-arm64"},
      {"nats-server-v2.14.0-darwin-amd64.tar.gz", "https://example.test/darwin-amd64"},
      {"nats-server-v2.14.0-linux-arm64.tar.gz", "https://example.test/linux-arm64"},
      {"nats-server-v2.14.0-linux-amd64.tar.gz", "https://example.test/linux-amd64"},
      {"nats-server-v2.14.0-windows-amd64.zip", "https://example.test/windows-amd64"},
      {"nats-server-v2.14.0-windows-arm64.zip", "https://example.test/windows-arm64"},
  };

  const auto asset = kinopio::leaf::detail::selectCurrentPlatformAsset(release);
  REQUIRE(asset.has_value());

#if defined(_WIN32) && (defined(__aarch64__) || defined(_M_ARM64) || defined(__arm64__))
  CHECK(asset->name.find("windows-arm64") != std::string::npos);
#elif defined(_WIN32)
  CHECK(asset->name.find("windows-amd64") != std::string::npos);
#elif defined(__APPLE__) && (defined(__aarch64__) || defined(__arm64__))
  CHECK(asset->name.find("darwin-arm64") != std::string::npos);
#elif defined(__APPLE__)
  CHECK(asset->name.find("darwin-amd64") != std::string::npos);
#elif defined(__linux__) && (defined(__aarch64__) || defined(__arm64__))
  CHECK(asset->name.find("linux-arm64") != std::string::npos);
#else
  CHECK(asset->name.find("linux-amd64") != std::string::npos);
#endif
}

TEST_CASE("leaf redirect tag parser extracts the latest release tag from GitHub URLs") {
  const auto parsed = kinopio::leaf::detail::parseReleaseTagFromRedirectUrl(
      "https://github.com/nats-io/nats-server/releases/tag/v2.14.0");
  REQUIRE(parsed.has_value());
  CHECK(*parsed == "v2.14.0");
}

TEST_CASE("leaf config rendering includes runtime tls and optional upstream remotes") {
  kinopio::leaf::detail::ResolvedLeafRuntimeSettings settings;
  settings.serverName = "kinopio-leaf";
  settings.clientListenHost = "127.0.0.1";
  settings.clientPort = 4223;
  settings.monitoringListenHost = "127.0.0.1";
  settings.monitoringPort = 8223;
  settings.leafListenHost = "127.0.0.1";
  settings.leafPort = 7423;
  settings.tls.caCertificateFile = "/tmp/ca.pem";
  settings.tls.serverCertificateFile = "/tmp/server-cert.pem";
  settings.tls.serverPrivateKeyFile = "/tmp/server-key.pem";
  settings.upstreamLeafUrls = {"tls://backbone-a:7422", "tls://backbone-b:7422"};
  settings.upstreamCredentialsFile = "/tmp/upstream.creds";
  settings.upstreamCaFile = "/tmp/upstream-ca.pem";
  settings.upstreamInsecure = false;
  settings.upstreamReconnectSeconds = 3;

  const auto rendered = kinopio::leaf::detail::renderLeafConfig(settings);
  CHECK(rendered.find("server_name: \"kinopio-leaf\"") != std::string::npos);
  CHECK(rendered.find("listen: \"127.0.0.1:4223\"") != std::string::npos);
  CHECK(rendered.find("http: \"127.0.0.1:8223\"") != std::string::npos);
  CHECK(rendered.find("reconnect: 3s") != std::string::npos);
  CHECK(rendered.find("cert_file: \"/tmp/server-cert.pem\"") != std::string::npos);
  CHECK(rendered.find("urls: [") != std::string::npos);
  CHECK(rendered.find("\"tls://backbone-a:7422\"") != std::string::npos);
  CHECK(rendered.find("credentials: \"/tmp/upstream.creds\"") != std::string::npos);
  CHECK(rendered.find("ca_file: \"/tmp/upstream-ca.pem\"") != std::string::npos);
}

TEST_CASE("leaf monitoring helpers separate local readiness from bridge readiness") {
  const auto disconnected = nlohmann::json{
      {"version", "2.14.0"},
      {"leafnodes", 0},
  };
  const auto connected = nlohmann::json{
      {"version", "2.14.0"},
      {"leafnodes", 1},
  };

  CHECK_FALSE(kinopio::leaf::detail::bridgeReadyFromVarz(disconnected));
  CHECK(kinopio::leaf::detail::bridgeReadyFromVarz(connected));
  REQUIRE(kinopio::leaf::detail::versionFromVarz(connected).has_value());
  CHECK(*kinopio::leaf::detail::versionFromVarz(connected) == "2.14.0");
}

TEST_CASE("leaf version parser extracts nats-server semantic version output") {
  const auto parsed = kinopio::leaf::detail::parseNatsServerVersion("nats-server: v2.14.0\n");
  REQUIRE(parsed.has_value());
  CHECK(*parsed == "v2.14.0");
}
