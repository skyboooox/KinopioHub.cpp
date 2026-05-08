#include "kinopio/leaf.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fstream>
#include <mutex>
#include <optional>
#include <random>
#include <sstream>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>

#include <nlohmann/json.hpp>

#include "leaf/auto_leaf_detail.hpp"

#if defined(_WIN32)
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#pragma comment(lib, "Ws2_32.lib")
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#endif

namespace kinopio::leaf {
namespace {

constexpr std::chrono::milliseconds kWorkerSleep{50};

[[nodiscard]] std::string trim(std::string value) {
  auto first = value.begin();
  while (first != value.end() && std::isspace(static_cast<unsigned char>(*first)) != 0) {
    ++first;
  }

  auto last = value.end();
  while (last != first && std::isspace(static_cast<unsigned char>(*(last - 1))) != 0) {
    --last;
  }
  return std::string(first, last);
}

[[nodiscard]] std::string pathString(const std::filesystem::path& path) {
  if (path.empty()) {
    return {};
  }
  return path.lexically_normal().string();
}

void writeTextFile(const std::filesystem::path& path, std::string_view text) {
  if (!path.parent_path().empty()) {
    std::filesystem::create_directories(path.parent_path());
  }
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output) {
    throw LeafRuntimeError("Failed to write file: " + pathString(path));
  }
  output.write(text.data(), static_cast<std::streamsize>(text.size()));
}

[[nodiscard]] std::string readTextFile(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    return {};
  }
  std::ostringstream buffer;
  buffer << input.rdbuf();
  return buffer.str();
}

[[nodiscard]] std::string sanitizeNamespace(std::string value) {
  if (value.empty()) {
    return "default";
  }
  for (char& ch : value) {
    if (std::isalnum(static_cast<unsigned char>(ch)) == 0 && ch != '-' && ch != '_') {
      ch = '_';
    }
  }
  return value;
}

[[nodiscard]] std::string generateNodeId() {
  std::mt19937_64 engine{std::random_device{}()};
  std::uniform_int_distribution<std::uint64_t> distribution;
  std::ostringstream output;
  output << std::hex << distribution(engine) << distribution(engine);
  return output.str();
}

struct ParsedUrl final {
  std::string scheme;
  std::string host;
  std::uint16_t port{0};
};

[[nodiscard]] std::optional<ParsedUrl> parseUrl(std::string_view url) {
  const auto schemeSeparator = url.find("://");
  if (schemeSeparator == std::string_view::npos) {
    return std::nullopt;
  }

  ParsedUrl parsed;
  parsed.scheme = std::string(url.substr(0, schemeSeparator));
  const auto remainder = url.substr(schemeSeparator + 3);
  if (remainder.empty()) {
    return std::nullopt;
  }

  if (remainder.front() == '[') {
    const auto closing = remainder.find(']');
    if (closing == std::string_view::npos || closing + 2 > remainder.size() || remainder[closing + 1] != ':') {
      return std::nullopt;
    }
    parsed.host = std::string(remainder.substr(1, closing - 1));
    parsed.port = static_cast<std::uint16_t>(std::stoi(std::string(remainder.substr(closing + 2))));
    return parsed;
  }

  const auto portSeparator = remainder.rfind(':');
  if (portSeparator == std::string_view::npos || portSeparator + 1 >= remainder.size()) {
    return std::nullopt;
  }
  parsed.host = std::string(remainder.substr(0, portSeparator));
  parsed.port = static_cast<std::uint16_t>(std::stoi(std::string(remainder.substr(portSeparator + 1))));
  return parsed;
}

[[nodiscard]] std::string buildUrl(std::string_view scheme, std::string_view host, std::uint16_t port) {
  if (host.find(':') != std::string_view::npos && host.find(']') == std::string_view::npos) {
    return std::string(scheme) + "://[" + std::string(host) + "]:" + std::to_string(port);
  }
  return std::string(scheme) + "://" + std::string(host) + ":" + std::to_string(port);
}

[[nodiscard]] std::string rewriteUrlHost(std::string_view url, std::string_view hostOverride) {
  if (hostOverride.empty()) {
    return std::string(url);
  }
  const auto parsed = parseUrl(url);
  if (!parsed.has_value()) {
    return std::string(url);
  }
  return buildUrl(parsed->scheme, hostOverride, parsed->port);
}

struct ResolvedAutoLeafPaths final {
  std::filesystem::path cacheDirectory;
  std::filesystem::path nodeIdentityFile;
  std::filesystem::path manifestFile;
};

[[nodiscard]] ResolvedAutoLeafPaths resolvePaths(const AutoLeafOptions& options) {
  ResolvedAutoLeafPaths paths;
  paths.cacheDirectory = options.cacheDirectory.empty() ? defaultCacheDirectory() / "auto" : options.cacheDirectory;
  std::filesystem::create_directories(paths.cacheDirectory);

  const auto namespaceDirectory = paths.cacheDirectory / sanitizeNamespace(options.discoveryNamespace);
  std::filesystem::create_directories(namespaceDirectory);

  paths.nodeIdentityFile = options.nodeIdentityFile.empty() ? namespaceDirectory / "node-id.txt" : options.nodeIdentityFile;
  paths.manifestFile = options.manifestFile.empty() ? namespaceDirectory / "discovery-manifest.json" : options.manifestFile;
  return paths;
}

[[nodiscard]] std::string resolveNodeId(const AutoLeafOptions& options, const std::filesystem::path& nodeIdentityFile) {
  if (!options.nodeId.empty()) {
    return options.nodeId;
  }

  const auto existing = trim(readTextFile(nodeIdentityFile));
  if (!existing.empty()) {
    return existing;
  }

  const auto generated = generateNodeId();
  writeTextFile(nodeIdentityFile, generated + "\n");
  return generated;
}

[[nodiscard]] nlohmann::json leafSnapshotToJson(const LeafRuntimeSnapshot& snapshot) {
  return nlohmann::json{
      {"processRunning", snapshot.processRunning},
      {"localReady", snapshot.localReady},
      {"bridgeReady", snapshot.bridgeReady},
      {"processId", snapshot.processId ? nlohmann::json(*snapshot.processId) : nlohmann::json(nullptr)},
      {"lastError", snapshot.lastError ? nlohmann::json(*snapshot.lastError) : nlohmann::json(nullptr)},
      {"version", snapshot.version},
      {"resolvedBinary", pathString(snapshot.resolvedBinary)},
      {"cacheDirectory", pathString(snapshot.cacheDirectory)},
      {"runtimeDirectory", pathString(snapshot.runtimeDirectory)},
      {"configFile", pathString(snapshot.configFile)},
      {"logFile", pathString(snapshot.logFile)},
      {"pidFile", pathString(snapshot.pidFile)},
      {"stateFile", pathString(snapshot.stateFile)},
      {"clientUrl", snapshot.clientUrl},
      {"monitoringUrl", snapshot.monitoringUrl},
      {"leafListenUrl", snapshot.leafListenUrl},
  };
}

[[nodiscard]] nlohmann::json autoLeafSnapshotToJson(const AutoLeafSnapshot& snapshot) {
  nlohmann::json json = {
      {"state", detail::toString(snapshot.state)},
      {"nodeId", snapshot.nodeId},
      {"discoveryNamespace", snapshot.discoveryNamespace},
      {"backboneScore", snapshot.backboneScore},
      {"leaderNodeId", snapshot.leaderNodeId ? nlohmann::json(*snapshot.leaderNodeId) : nlohmann::json(nullptr)},
      {"leaderLeafUrl", snapshot.leaderLeafUrl ? nlohmann::json(*snapshot.leaderLeafUrl) : nlohmann::json(nullptr)},
      {"leaderMonitoringUrl",
       snapshot.leaderMonitoringUrl ? nlohmann::json(*snapshot.leaderMonitoringUrl) : nlohmann::json(nullptr)},
      {"lastError", snapshot.lastError ? nlohmann::json(*snapshot.lastError) : nlohmann::json(nullptr)},
      {"nodeIdentityFile", pathString(snapshot.nodeIdentityFile)},
      {"manifestFile", pathString(snapshot.manifestFile)},
  };
  if (snapshot.localLeaf.has_value()) {
    json["localLeaf"] = leafSnapshotToJson(*snapshot.localLeaf);
  } else {
    json["localLeaf"] = nullptr;
  }
  return json;
}

[[nodiscard]] bool betterCandidate(int lhsScore, std::string_view lhsNodeId, int rhsScore, std::string_view rhsNodeId) {
  if (lhsScore != rhsScore) {
    return lhsScore > rhsScore;
  }
  return lhsNodeId < rhsNodeId;
}

#if defined(_WIN32)
class WinsockRuntime final {
public:
  WinsockRuntime() {
    WSADATA data{};
    if (WSAStartup(MAKEWORD(2, 2), &data) != 0) {
      throw LeafRuntimeError("Failed to initialize WinSock for auto leaf discovery");
    }
  }

  ~WinsockRuntime() {
    WSACleanup();
  }
};
#endif

class SocketRuntime final {
public:
  SocketRuntime() {
#if defined(_WIN32)
    static const WinsockRuntime runtime;
    (void) runtime;
#endif
  }
};

class ScopedSocket final {
public:
#if defined(_WIN32)
  using Handle = SOCKET;
  static constexpr SOCKET invalid = INVALID_SOCKET;
#else
  using Handle = int;
  static constexpr int invalid = -1;
#endif

  explicit ScopedSocket(Handle handle = invalid) : handle_(handle) {}
  ScopedSocket(const ScopedSocket&) = delete;
  ScopedSocket& operator=(const ScopedSocket&) = delete;
  ScopedSocket(ScopedSocket&& other) noexcept : handle_(std::exchange(other.handle_, invalid)) {}
  ScopedSocket& operator=(ScopedSocket&& other) noexcept {
    if (this != &other) {
      close();
      handle_ = std::exchange(other.handle_, invalid);
    }
    return *this;
  }
  ~ScopedSocket() {
    close();
  }

  [[nodiscard]] Handle get() const noexcept { return handle_; }
  [[nodiscard]] bool valid() const noexcept { return handle_ != invalid; }
  [[nodiscard]] Handle release() noexcept { return std::exchange(handle_, invalid); }

private:
  void close() noexcept {
    if (!valid()) {
      return;
    }
#if defined(_WIN32)
    closesocket(handle_);
#else
    ::close(handle_);
#endif
    handle_ = invalid;
  }

  Handle handle_{invalid};
};

void setSocketNonBlocking(ScopedSocket::Handle handle) {
#if defined(_WIN32)
  u_long enabled = 1;
  if (ioctlsocket(handle, FIONBIO, &enabled) != 0) {
    throw LeafRuntimeError("Failed to configure non-blocking discovery socket");
  }
#else
  const auto currentFlags = fcntl(handle, F_GETFL, 0);
  if (currentFlags < 0 || fcntl(handle, F_SETFL, currentFlags | O_NONBLOCK) < 0) {
    throw LeafRuntimeError("Failed to configure non-blocking discovery socket");
  }
#endif
}

[[nodiscard]] bool probeSocketReady(ScopedSocket::Handle handle, std::chrono::milliseconds timeout) {
  fd_set writeSet;
  FD_ZERO(&writeSet);
  FD_SET(handle, &writeSet);

  timeval waitTime{};
  waitTime.tv_sec = static_cast<long>(timeout.count() / 1000);
  waitTime.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);

#if defined(_WIN32)
  const auto result = select(0, nullptr, &writeSet, nullptr, &waitTime);
#else
  const auto result = select(handle + 1, nullptr, &writeSet, nullptr, &waitTime);
#endif
  return result > 0 && FD_ISSET(handle, &writeSet) != 0;
}

[[nodiscard]] std::optional<int> probeTcpEndpoint(
    std::string_view host,
    std::uint16_t port,
    std::chrono::milliseconds timeout) {
  SocketRuntime runtime;

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;

  addrinfo* addresses = nullptr;
  const auto portString = std::to_string(port);
  if (getaddrinfo(std::string(host).c_str(), portString.c_str(), &hints, &addresses) != 0) {
    return std::nullopt;
  }

  const auto startedAt = std::chrono::steady_clock::now();
  for (auto* address = addresses; address != nullptr; address = address->ai_next) {
    ScopedSocket socket(::socket(address->ai_family, address->ai_socktype, address->ai_protocol));
    if (!socket.valid()) {
      continue;
    }

    try {
      setSocketNonBlocking(socket.get());
    } catch (...) {
      continue;
    }

    const auto connectResult = ::connect(socket.get(), address->ai_addr, static_cast<int>(address->ai_addrlen));
    if (connectResult == 0) {
      freeaddrinfo(addresses);
      return static_cast<int>(
          std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - startedAt)
              .count());
    }

#if defined(_WIN32)
    const auto inProgress = WSAGetLastError() == WSAEWOULDBLOCK;
#else
    const auto inProgress = errno == EINPROGRESS;
#endif
    if (!inProgress || !probeSocketReady(socket.get(), timeout)) {
      continue;
    }

    int socketError = 0;
#if defined(_WIN32)
    int errorLength = sizeof(socketError);
#else
    socklen_t errorLength = sizeof(socketError);
#endif
    if (getsockopt(socket.get(), SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&socketError), &errorLength) != 0 ||
        socketError != 0) {
      continue;
    }

    freeaddrinfo(addresses);
    return static_cast<int>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - startedAt).count());
  }

  freeaddrinfo(addresses);
  return std::nullopt;
}

[[nodiscard]] int evaluateBackboneScore(const AutoLeafOptions& options) {
  if (options.backboneScoreOverride.has_value()) {
    return *options.backboneScoreOverride;
  }

  if (options.leafRuntime.upstreamLeafUrls.empty()) {
    return 0;
  }

  int reachableCount = 0;
  int failedCount = 0;
  int totalRttMs = 0;
  for (const auto& url : options.leafRuntime.upstreamLeafUrls) {
    const auto parsed = parseUrl(url);
    if (!parsed.has_value()) {
      ++failedCount;
      continue;
    }

    const auto rtt = probeTcpEndpoint(parsed->host, parsed->port, options.backboneProbeTimeout);
    if (!rtt.has_value()) {
      ++failedCount;
      continue;
    }

    ++reachableCount;
    totalRttMs += *rtt;
  }

  return reachableCount * 100000 - failedCount * 1000 - totalRttMs;
}

class UdpDiscoveryChannel final : public detail::DiscoveryChannel {
public:
  UdpDiscoveryChannel(std::string bindHost, std::string broadcastAddress, std::uint16_t port)
      : bindHost_(std::move(bindHost)),
        broadcastAddress_(std::move(broadcastAddress)),
        port_(port) {
    SocketRuntime runtime;

    ScopedSocket socket(::socket(AF_INET, SOCK_DGRAM, 0));
    if (!socket.valid()) {
      throw LeafRuntimeError("Failed to create auto leaf discovery socket");
    }

    int enabled = 1;
    setsockopt(socket.get(), SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&enabled), sizeof(enabled));
#if defined(SO_REUSEPORT)
    setsockopt(socket.get(), SOL_SOCKET, SO_REUSEPORT, reinterpret_cast<const char*>(&enabled), sizeof(enabled));
#endif
    setsockopt(socket.get(), SOL_SOCKET, SO_BROADCAST, reinterpret_cast<const char*>(&enabled), sizeof(enabled));

    sockaddr_in bindAddress{};
    bindAddress.sin_family = AF_INET;
    bindAddress.sin_port = htons(port_);
    const auto effectiveBindHost = bindHost_.empty() ? std::string("0.0.0.0") : bindHost_;
    if (inet_pton(AF_INET, effectiveBindHost.c_str(), &bindAddress.sin_addr) != 1) {
      throw LeafRuntimeError("Invalid discovery bind host for auto leaf");
    }

    if (::bind(socket.get(), reinterpret_cast<const sockaddr*>(&bindAddress), sizeof(bindAddress)) != 0) {
      throw LeafRuntimeError("Failed to bind auto leaf discovery socket");
    }

    setSocketNonBlocking(socket.get());
    socket_ = socket.release();
  }

  ~UdpDiscoveryChannel() override {
    ScopedSocket socket(socket_);
    socket_ = ScopedSocket::invalid;
  }

  void publish(std::string_view payload) override {
    sockaddr_in destination{};
    destination.sin_family = AF_INET;
    destination.sin_port = htons(port_);
    if (inet_pton(AF_INET, broadcastAddress_.c_str(), &destination.sin_addr) != 1) {
      throw LeafRuntimeError("Invalid discovery broadcast address for auto leaf");
    }

    const auto sent = ::sendto(
        socket_,
        payload.data(),
        static_cast<int>(payload.size()),
        0,
        reinterpret_cast<const sockaddr*>(&destination),
        sizeof(destination));
    if (sent < 0) {
      throw LeafRuntimeError("Failed to publish auto leaf discovery heartbeat");
    }
  }

  [[nodiscard]] std::vector<detail::DiscoveryPacket> drain() override {
    std::vector<detail::DiscoveryPacket> packets;
    while (true) {
      std::array<char, 4096> buffer{};
      sockaddr_in source{};
#if defined(_WIN32)
      int sourceLength = sizeof(source);
#else
      socklen_t sourceLength = sizeof(source);
#endif
      const auto received = ::recvfrom(
          socket_,
          buffer.data(),
          static_cast<int>(buffer.size()),
          0,
          reinterpret_cast<sockaddr*>(&source),
          &sourceLength);
      if (received <= 0) {
#if defined(_WIN32)
        if (received < 0 && WSAGetLastError() == WSAEWOULDBLOCK) {
          break;
        }
#else
        if (received < 0 && (errno == EWOULDBLOCK || errno == EAGAIN)) {
          break;
        }
#endif
        break;
      }
      packets.push_back(detail::DiscoveryPacket{std::string(buffer.data(), static_cast<std::size_t>(received))});
    }
    return packets;
  }

private:
  std::string bindHost_;
  std::string broadcastAddress_;
  std::uint16_t port_{0};
  ScopedSocket::Handle socket_{ScopedSocket::invalid};
};

class ILeafSession {
public:
  virtual ~ILeafSession() = default;

  [[nodiscard]] virtual LeafRuntimeSnapshot snapshot() const = 0;
  virtual void stop(std::chrono::milliseconds timeout) noexcept = 0;
  [[nodiscard]] virtual bool valid() const noexcept = 0;
};

class RealLeafSession final : public ILeafSession {
public:
  explicit RealLeafSession(LeafRuntimeHandle handle) : handle_(std::move(handle)) {}

  [[nodiscard]] LeafRuntimeSnapshot snapshot() const override { return handle_.snapshot(); }
  void stop(std::chrono::milliseconds timeout) noexcept override { handle_.stop(timeout); }
  [[nodiscard]] bool valid() const noexcept override { return handle_.valid(); }

private:
  LeafRuntimeHandle handle_;
};

class TestLeafSession final : public ILeafSession {
public:
  explicit TestLeafSession(LeafRuntimeSnapshot snapshot) : snapshot_(std::move(snapshot)) {}

  [[nodiscard]] LeafRuntimeSnapshot snapshot() const override {
    std::scoped_lock lock(mutex_);
    return snapshot_;
  }

  void stop(std::chrono::milliseconds) noexcept override {
    std::scoped_lock lock(mutex_);
    snapshot_.processRunning = false;
    snapshot_.localReady = false;
    snapshot_.bridgeReady = false;
  }

  [[nodiscard]] bool valid() const noexcept override {
    std::scoped_lock lock(mutex_);
    return snapshot_.processRunning;
  }

private:
  mutable std::mutex mutex_;
  mutable LeafRuntimeSnapshot snapshot_;
};

using LeafSessionFactory = std::function<std::unique_ptr<ILeafSession>(const AutoLeafOptions&)>;

[[nodiscard]] LeafRuntimeSnapshot makeDefaultTestLeafSnapshot(const AutoLeafOptions& options) {
  LeafRuntimeSnapshot snapshot;
  snapshot.processRunning = true;
  snapshot.localReady = true;
  snapshot.bridgeReady = true;
  snapshot.clientUrl = "nats://127.0.0.1:4223";
  snapshot.monitoringUrl = "http://127.0.0.1:8223";
  snapshot.leafListenUrl = buildUrl("tls", options.advertiseHost.empty() ? "127.0.0.1" : options.advertiseHost, 7422);
  return snapshot;
}

}  // namespace

namespace detail {

std::string toString(AutoLeafState state) {
  switch (state) {
    case AutoLeafState::discovering:
      return "discovering";
    case AutoLeafState::followingLeader:
      return "following-leader";
    case AutoLeafState::leaderMissingGrace:
      return "leader-missing-grace";
    case AutoLeafState::electing:
      return "electing";
    case AutoLeafState::startingLeaf:
      return "starting-leaf";
    case AutoLeafState::leader:
      return "leader";
    case AutoLeafState::stopped:
      return "stopped";
  }
  return "stopped";
}

std::optional<AutoLeafState> autoLeafStateFromString(std::string_view value) {
  if (value == "discovering") {
    return AutoLeafState::discovering;
  }
  if (value == "following-leader") {
    return AutoLeafState::followingLeader;
  }
  if (value == "leader-missing-grace") {
    return AutoLeafState::leaderMissingGrace;
  }
  if (value == "electing") {
    return AutoLeafState::electing;
  }
  if (value == "starting-leaf") {
    return AutoLeafState::startingLeaf;
  }
  if (value == "leader") {
    return AutoLeafState::leader;
  }
  if (value == "stopped") {
    return AutoLeafState::stopped;
  }
  return std::nullopt;
}

std::string serializeDiscoveryAnnouncement(const DiscoveryAnnouncement& announcement) {
  return nlohmann::json{
      {"discoveryNamespace", announcement.discoveryNamespace},
      {"nodeId", announcement.nodeId},
      {"state", toString(announcement.state)},
      {"leader", announcement.leader},
      {"backboneScore", announcement.backboneScore},
      {"leaderLeafUrl",
       announcement.leaderLeafUrl ? nlohmann::json(*announcement.leaderLeafUrl) : nlohmann::json(nullptr)},
      {"leaderMonitoringUrl",
       announcement.leaderMonitoringUrl ? nlohmann::json(*announcement.leaderMonitoringUrl) : nlohmann::json(nullptr)},
  }.dump();
}

std::optional<DiscoveryAnnouncement> parseDiscoveryAnnouncement(std::string_view jsonText) {
  const auto parsed = nlohmann::json::parse(jsonText.begin(), jsonText.end(), nullptr, false);
  if (parsed.is_discarded()) {
    return std::nullopt;
  }

  DiscoveryAnnouncement announcement;
  announcement.discoveryNamespace = parsed.value("discoveryNamespace", "");
  announcement.nodeId = parsed.value("nodeId", "");
  const auto state = autoLeafStateFromString(parsed.value("state", ""));
  if (!state.has_value() || announcement.discoveryNamespace.empty() || announcement.nodeId.empty()) {
    return std::nullopt;
  }
  announcement.state = *state;
  announcement.leader = parsed.value("leader", false);
  announcement.backboneScore = parsed.value("backboneScore", 0);
  if (const auto leafUrl = parsed.find("leaderLeafUrl"); leafUrl != parsed.end() && leafUrl->is_string()) {
    announcement.leaderLeafUrl = leafUrl->get<std::string>();
  }
  if (const auto monitoringUrl = parsed.find("leaderMonitoringUrl");
      monitoringUrl != parsed.end() && monitoringUrl->is_string()) {
    announcement.leaderMonitoringUrl = monitoringUrl->get<std::string>();
  }
  return announcement;
}

class InMemoryDiscoveryBus::ChannelImpl final : public DiscoveryChannel {
public:
  explicit ChannelImpl(InMemoryDiscoveryBus* bus) : bus_(bus) {}

  void publish(std::string_view payload) override {
    bus_->broadcast(std::string(payload), this);
  }

  [[nodiscard]] std::vector<DiscoveryPacket> drain() override {
    std::scoped_lock lock(mutex_);
    std::vector<DiscoveryPacket> drained;
    drained.reserve(queue_.size());
    while (!queue_.empty()) {
      drained.push_back(DiscoveryPacket{std::move(queue_.front())});
      queue_.pop_front();
    }
    return drained;
  }

  void enqueue(std::string payload) {
    std::scoped_lock lock(mutex_);
    queue_.push_back(std::move(payload));
  }

private:
  InMemoryDiscoveryBus* bus_{nullptr};
  std::mutex mutex_;
  std::deque<std::string> queue_;
};

void InMemoryDiscoveryBus::attach(const std::shared_ptr<ChannelImpl>& channel) {
  std::scoped_lock lock(mutex_);
  channels_.push_back(channel);
}

void InMemoryDiscoveryBus::broadcast(std::string payload, const ChannelImpl* sender) {
  std::scoped_lock lock(mutex_);
  std::erase_if(channels_, [](const auto& weakChannel) { return weakChannel.expired(); });
  for (const auto& weakChannel : channels_) {
    if (const auto channel = weakChannel.lock(); channel && channel.get() != sender) {
      channel->enqueue(payload);
    }
  }
}

std::shared_ptr<DiscoveryChannel> InMemoryDiscoveryBus::openChannel() {
  auto channel = std::make_shared<ChannelImpl>(this);
  attach(channel);
  return channel;
}

class AutoLeafImpl final : public std::enable_shared_from_this<AutoLeafImpl> {
public:
  static std::shared_ptr<AutoLeafImpl> start(
      AutoLeafOptions options,
      std::shared_ptr<DiscoveryChannel> channel,
      LeafSessionFactory leafFactory) {
    auto impl = std::shared_ptr<AutoLeafImpl>(new AutoLeafImpl(
        std::move(options),
        std::move(channel),
        std::move(leafFactory)));
    impl->startWorker();
    return impl;
  }

  ~AutoLeafImpl() {
    stop(std::chrono::seconds{2});
  }

  [[nodiscard]] AutoLeafSnapshot snapshot() const {
    std::scoped_lock lock(mutex_);
    return snapshot_;
  }

  void stop(std::chrono::milliseconds timeout) noexcept {
    std::thread worker;
    std::unique_ptr<ILeafSession> leafToStop;
    {
      std::scoped_lock lock(mutex_);
      if (stopped_) {
        return;
      }
      stopped_ = true;
      stopRequested_ = true;
      worker = std::move(worker_);
      leafToStop = std::move(localLeaf_);
      snapshot_.state = AutoLeafState::stopped;
      snapshot_.leaderNodeId.reset();
      snapshot_.leaderLeafUrl.reset();
      snapshot_.leaderMonitoringUrl.reset();
      snapshot_.lastError.reset();
      snapshot_.localLeaf.reset();
      dirty_ = true;
    }

    if (worker.joinable()) {
      worker.join();
    }
    if (leafToStop) {
      leafToStop->stop(timeout);
    }
    flushManifestNoThrow();
  }

  [[nodiscard]] bool valid() const noexcept {
    std::scoped_lock lock(mutex_);
    return !stopped_;
  }

private:
  struct PeerRecord final {
    DiscoveryAnnouncement announcement;
    std::chrono::steady_clock::time_point lastSeenAt;
  };

  AutoLeafImpl(
      AutoLeafOptions options,
      std::shared_ptr<DiscoveryChannel> channel,
      LeafSessionFactory leafFactory)
      : options_(std::move(options)),
        resolvedPaths_(resolvePaths(options_)),
        nodeId_(resolveNodeId(options_, resolvedPaths_.nodeIdentityFile)),
        channel_(std::move(channel)),
        leafFactory_(std::move(leafFactory)),
        startedAt_(std::chrono::steady_clock::now()),
        stateSince_(startedAt_),
        lastBroadcastAt_(startedAt_ - options_.heartbeatInterval),
        lastScoreAt_(startedAt_ - options_.heartbeatInterval) {
    options_.discoveryNamespace = options_.discoveryNamespace.empty() ? "default" : options_.discoveryNamespace;
    snapshot_.state = AutoLeafState::discovering;
    snapshot_.nodeId = nodeId_;
    snapshot_.discoveryNamespace = options_.discoveryNamespace;
    snapshot_.nodeIdentityFile = resolvedPaths_.nodeIdentityFile;
    snapshot_.manifestFile = resolvedPaths_.manifestFile;
  }

  void startWorker() {
    worker_ = std::thread([this]() { run(); });
  }

  void run() {
    while (true) {
      {
        std::scoped_lock lock(mutex_);
        if (stopRequested_) {
          break;
        }
      }

      const auto now = std::chrono::steady_clock::now();
      drainAnnouncements(now);
      refreshBackboneScore(now);
      refreshLeaderRuntime(now);
      step(now);
      publishHeartbeatIfDue(now);
      flushManifestIfChanged();
      std::this_thread::sleep_for(kWorkerSleep);
    }
  }

  void drainAnnouncements(std::chrono::steady_clock::time_point now) {
    const auto packets = channel_->drain();
    if (packets.empty()) {
      return;
    }

    std::scoped_lock lock(mutex_);
    for (const auto& packet : packets) {
      const auto announcement = parseDiscoveryAnnouncement(packet.payload);
      if (!announcement.has_value() || announcement->discoveryNamespace != options_.discoveryNamespace ||
          announcement->nodeId == nodeId_) {
        continue;
      }
      peers_[announcement->nodeId] = PeerRecord{*announcement, now};
    }
  }

  void refreshBackboneScore(std::chrono::steady_clock::time_point now) {
    if (now - lastScoreAt_ < options_.heartbeatInterval) {
      return;
    }
    lastScoreAt_ = now;

    const auto score = evaluateBackboneScore(options_);
    std::scoped_lock lock(mutex_);
    if (snapshot_.backboneScore != score) {
      snapshot_.backboneScore = score;
      dirty_ = true;
    }
  }

  void refreshLeaderRuntime(std::chrono::steady_clock::time_point) {
    std::scoped_lock lock(mutex_);
    if (snapshot_.state != AutoLeafState::leader || !localLeaf_) {
      return;
    }

    const auto localSnapshot = localLeaf_->snapshot();
    if (!localSnapshot.processRunning) {
      snapshot_.lastError = "Local leaf runtime stopped unexpectedly";
      snapshot_.localLeaf.reset();
      localLeaf_.reset();
      snapshot_.leaderLeafUrl.reset();
      snapshot_.leaderMonitoringUrl.reset();
      transitionLocked(AutoLeafState::electing);
      return;
    }

    snapshot_.localLeaf = localSnapshot;
    snapshot_.leaderNodeId = nodeId_;
    snapshot_.leaderLeafUrl = rewriteUrlHost(
        localSnapshot.leafListenUrl,
        options_.advertiseHost.empty() ? std::string_view{} : std::string_view{options_.advertiseHost});
    snapshot_.leaderMonitoringUrl = rewriteUrlHost(
        localSnapshot.monitoringUrl,
        options_.advertiseHost.empty() ? std::string_view{} : std::string_view{options_.advertiseHost});
    dirty_ = true;
  }

  [[nodiscard]] std::optional<DiscoveryAnnouncement> bestLiveLeaderLocked(
      std::chrono::steady_clock::time_point now) const {
    std::optional<DiscoveryAnnouncement> best;
    for (const auto& [nodeId, peer] : peers_) {
      if (!peer.announcement.leader || now - peer.lastSeenAt > options_.leaderTimeout) {
        continue;
      }
      if (!best.has_value() ||
          betterCandidate(peer.announcement.backboneScore, nodeId, best->backboneScore, best->nodeId)) {
        best = peer.announcement;
      }
    }
    return best;
  }

  [[nodiscard]] bool selfWinsElectionLocked(std::chrono::steady_clock::time_point now) const {
    int bestScore = snapshot_.backboneScore;
    std::string bestNodeId = nodeId_;
    for (const auto& [nodeId, peer] : peers_) {
      if (now - peer.lastSeenAt > options_.leaderTimeout) {
        continue;
      }
      if (betterCandidate(peer.announcement.backboneScore, nodeId, bestScore, bestNodeId)) {
        bestScore = peer.announcement.backboneScore;
        bestNodeId = nodeId;
      }
    }
    return bestNodeId == nodeId_;
  }

  void step(std::chrono::steady_clock::time_point now) {
    std::optional<DiscoveryAnnouncement> liveLeader;
    std::unique_ptr<ILeafSession> leafToStop;
    {
      std::scoped_lock lock(mutex_);
      liveLeader = bestLiveLeaderLocked(now);
      if (snapshot_.state == AutoLeafState::leader && liveLeader.has_value() && liveLeader->nodeId != nodeId_ &&
          betterCandidate(liveLeader->backboneScore, liveLeader->nodeId, snapshot_.backboneScore, nodeId_)) {
        snapshot_.leaderNodeId = liveLeader->nodeId;
        snapshot_.leaderLeafUrl = liveLeader->leaderLeafUrl;
        snapshot_.leaderMonitoringUrl = liveLeader->leaderMonitoringUrl;
        snapshot_.localLeaf.reset();
        transitionLocked(AutoLeafState::followingLeader);
        leafToStop = std::move(localLeaf_);
      }
    }
    if (leafToStop) {
      leafToStop->stop(std::chrono::seconds{2});
      return;
    }

    if (liveLeader.has_value()) {
      std::scoped_lock lock(mutex_);
      lastLeaderSeenAt_ = now;
      leaderMissingSince_.reset();
      snapshot_.leaderNodeId = liveLeader->nodeId;
      snapshot_.leaderLeafUrl = liveLeader->leaderLeafUrl;
      snapshot_.leaderMonitoringUrl = liveLeader->leaderMonitoringUrl;
      snapshot_.lastError.reset();
      if (snapshot_.state != AutoLeafState::leader) {
        transitionLocked(AutoLeafState::followingLeader);
      }
      return;
    }

    {
      std::scoped_lock lock(mutex_);
      if (snapshot_.state == AutoLeafState::leader) {
        return;
      }

      if (!lastLeaderSeenAt_.has_value()) {
        if (now - startedAt_ < options_.initialDiscoveryWindow) {
          transitionLocked(AutoLeafState::discovering);
          return;
        }
      } else {
        if (!leaderMissingSince_.has_value()) {
          leaderMissingSince_ = now;
        }
        if (now - *leaderMissingSince_ < options_.leaderGracePeriod) {
          transitionLocked(AutoLeafState::leaderMissingGrace);
          return;
        }
        lastLeaderSeenAt_.reset();
        leaderMissingSince_.reset();
      }

      if (snapshot_.state != AutoLeafState::electing && snapshot_.state != AutoLeafState::startingLeaf) {
        transitionLocked(AutoLeafState::electing);
      }
      if (now - stateSince_ < options_.electionHoldoff || !selfWinsElectionLocked(now)) {
        return;
      }
      transitionLocked(AutoLeafState::startingLeaf);
    }

    attemptStartLeaf(now);
  }

  void attemptStartLeaf(std::chrono::steady_clock::time_point now) {
    std::unique_ptr<ILeafSession> session;
    try {
      session = leafFactory_(options_);
    } catch (const std::exception& error) {
      std::scoped_lock lock(mutex_);
      snapshot_.lastError = error.what();
      transitionLocked(AutoLeafState::electing);
      return;
    }

    const auto localSnapshot = session->snapshot();
    {
      std::scoped_lock lock(mutex_);
      if (stopRequested_) {
        session->stop(std::chrono::seconds{2});
        return;
      }
      localLeaf_ = std::move(session);
      snapshot_.localLeaf = localSnapshot;
      snapshot_.leaderNodeId = nodeId_;
      snapshot_.leaderLeafUrl = rewriteUrlHost(
          localSnapshot.leafListenUrl,
          options_.advertiseHost.empty() ? std::string_view{} : std::string_view{options_.advertiseHost});
      snapshot_.leaderMonitoringUrl = rewriteUrlHost(
          localSnapshot.monitoringUrl,
          options_.advertiseHost.empty() ? std::string_view{} : std::string_view{options_.advertiseHost});
      snapshot_.lastError.reset();
      lastLeaderSeenAt_ = now;
      leaderMissingSince_.reset();
      transitionLocked(AutoLeafState::leader);
    }
  }

  void publishHeartbeatIfDue(std::chrono::steady_clock::time_point now) {
    if (now - lastBroadcastAt_ < options_.heartbeatInterval) {
      return;
    }
    lastBroadcastAt_ = now;

    DiscoveryAnnouncement announcement;
    {
      std::scoped_lock lock(mutex_);
      announcement.discoveryNamespace = options_.discoveryNamespace;
      announcement.nodeId = nodeId_;
      announcement.state = snapshot_.state;
      announcement.leader = snapshot_.state == AutoLeafState::leader;
      announcement.backboneScore = snapshot_.backboneScore;
      announcement.leaderLeafUrl = snapshot_.state == AutoLeafState::leader ? snapshot_.leaderLeafUrl : std::nullopt;
      announcement.leaderMonitoringUrl =
          snapshot_.state == AutoLeafState::leader ? snapshot_.leaderMonitoringUrl : std::nullopt;
    }

    try {
      channel_->publish(serializeDiscoveryAnnouncement(announcement));
    } catch (const std::exception& error) {
      std::scoped_lock lock(mutex_);
      snapshot_.lastError = error.what();
      dirty_ = true;
    }
  }

  void transitionLocked(AutoLeafState nextState) {
    if (snapshot_.state == nextState) {
      return;
    }
    snapshot_.state = nextState;
    stateSince_ = std::chrono::steady_clock::now();
    dirty_ = true;
  }

  void flushManifestIfChanged() {
    AutoLeafSnapshot snapshot;
    std::string manifestText;
    {
      std::scoped_lock lock(mutex_);
      if (!dirty_) {
        return;
      }
      snapshot = snapshot_;
      manifestText = autoLeafSnapshotToJson(snapshot).dump(2);
      if (manifestText == lastManifestText_) {
        dirty_ = false;
        return;
      }
      lastManifestText_ = manifestText;
      dirty_ = false;
    }

    writeTextFile(snapshot.manifestFile, manifestText);
  }

  void flushManifestNoThrow() noexcept {
    try {
      flushManifestIfChanged();
    } catch (...) {
    }
  }

  mutable std::mutex mutex_;
  AutoLeafOptions options_;
  ResolvedAutoLeafPaths resolvedPaths_;
  std::string nodeId_;
  std::shared_ptr<DiscoveryChannel> channel_;
  LeafSessionFactory leafFactory_;
  std::thread worker_;
  std::unique_ptr<ILeafSession> localLeaf_;
  AutoLeafSnapshot snapshot_;
  std::unordered_map<std::string, PeerRecord> peers_;
  std::optional<std::chrono::steady_clock::time_point> lastLeaderSeenAt_;
  std::optional<std::chrono::steady_clock::time_point> leaderMissingSince_;
  std::chrono::steady_clock::time_point startedAt_;
  std::chrono::steady_clock::time_point stateSince_;
  std::chrono::steady_clock::time_point lastBroadcastAt_;
  std::chrono::steady_clock::time_point lastScoreAt_;
  std::string lastManifestText_;
  bool stopRequested_{false};
  bool stopped_{false};
  bool dirty_{true};
};

AutoLeafHandle AutoLeafFactory::makeHandle(std::shared_ptr<AutoLeafImpl> impl) {
  return AutoLeafHandle(std::move(impl));
}

AutoLeafHandle AutoLeafFactory::startForTesting(const AutoLeafOptions& options, AutoLeafTestEnvironment environment) {
  auto bus = environment.discoveryBus ? std::move(environment.discoveryBus) : std::make_shared<InMemoryDiscoveryBus>();
  auto channel = bus->openChannel();
  auto snapshotFactory = environment.leafSnapshotFactory;
  LeafSessionFactory leafFactory = [snapshotFactory](const AutoLeafOptions& autoLeafOptions) -> std::unique_ptr<ILeafSession> {
    auto snapshot = snapshotFactory ? snapshotFactory(autoLeafOptions) : makeDefaultTestLeafSnapshot(autoLeafOptions);
    return std::make_unique<TestLeafSession>(std::move(snapshot));
  };
  return makeHandle(AutoLeafImpl::start(options, std::move(channel), std::move(leafFactory)));
}

}  // namespace detail

AutoLeafHandle::AutoLeafHandle(std::shared_ptr<detail::AutoLeafImpl> impl) : impl_(std::move(impl)) {}

AutoLeafHandle::~AutoLeafHandle() {
  stop();
}

AutoLeafHandle::AutoLeafHandle(AutoLeafHandle&& other) noexcept = default;

AutoLeafHandle& AutoLeafHandle::operator=(AutoLeafHandle&& other) noexcept = default;

AutoLeafSnapshot AutoLeafHandle::snapshot() const {
  if (!impl_) {
    return {};
  }
  return impl_->snapshot();
}

void AutoLeafHandle::stop(std::chrono::milliseconds timeout) noexcept {
  if (impl_) {
    impl_->stop(timeout);
  }
}

bool AutoLeafHandle::valid() const noexcept {
  return impl_ && impl_->valid();
}

AutoLeafHandle startAutoLeaf(const AutoLeafOptions& options) {
  auto channel = std::make_shared<UdpDiscoveryChannel>(
      options.discoveryBindHost,
      options.discoveryBroadcastAddress,
      options.discoveryPort);
  LeafSessionFactory leafFactory = [](const AutoLeafOptions& autoLeafOptions) -> std::unique_ptr<ILeafSession> {
    return std::make_unique<RealLeafSession>(startLeafNode(autoLeafOptions.leafRuntime));
  };
  return detail::AutoLeafFactory::makeHandle(
      detail::AutoLeafImpl::start(options, std::move(channel), std::move(leafFactory)));
}

}  // namespace kinopio::leaf
