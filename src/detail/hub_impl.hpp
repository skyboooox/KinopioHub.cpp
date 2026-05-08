#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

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
  struct ConnectionPlan final {
    ServerSelectionMode selectionMode{ServerSelectionMode::latency};
    std::vector<std::string> servers;
    bool noRandomize{true};
  };

  struct ProbeResult final {
    std::string server;
    std::size_t originalIndex{0};
    bool healthy{false};
    std::optional<std::chrono::nanoseconds> roundTripTime;
  };

  struct ManagedConnection final {
    std::size_t generation{0};
    ConnectionPlan plan;
    std::shared_ptr<transport::IConnection> transport;
    transport::ConnectionSnapshot snapshot;
  };

  struct LogicalSubscriptionRegistration final {
    std::size_t id{0};
    transport::SubscriptionSpec spec;
    transport::MessageCallback callback;
    std::shared_ptr<transport::ISubscription> transportSubscription;
  };

  explicit HubImpl(KinopioOptions options, std::shared_ptr<transport::IConnectionFactory> factory);

  void initialize();
  void bootstrapInitialConnection();
  [[nodiscard]] ServerSelectionMode resolveServerSelectionMode(const KinopioOptions& options) const noexcept;
  [[nodiscard]] ConnectionPlan buildConnectionPlan(const KinopioOptions& options);
  [[nodiscard]] std::vector<std::string> buildOrderedServerCycle(
      const std::vector<std::string>& servers,
      ServerSelectionMode selectionMode);
  [[nodiscard]] std::vector<std::string> shuffleServersForCycle(std::vector<std::string> servers);
  [[nodiscard]] std::vector<ProbeResult> collectLatencyProbeResults(const std::vector<std::string>& servers);
  [[nodiscard]] std::vector<std::string> orderServersByLatency(
      const std::vector<std::string>& servers,
      std::vector<ProbeResult> results) const;
  [[nodiscard]] std::vector<std::string> rankServersByLatency(const std::vector<std::string>& servers);
  [[nodiscard]] ProbeResult probeServer(std::string server, std::size_t originalIndex);
  [[nodiscard]] std::shared_ptr<transport::IConnectionFactory> ensureConnectionFactory();
  [[nodiscard]] KinopioOptions makeTransportOptions(const ConnectionPlan& plan) const;
  [[nodiscard]] std::shared_ptr<ManagedConnection> createManagedConnection(const ConnectionPlan& plan);
  void updateManagedConnectionSnapshot(std::size_t generation, transport::ConnectionSnapshot snapshot) noexcept;
  [[nodiscard]] std::shared_ptr<ManagedConnection> findManagedConnectionLocked(std::size_t generation) const;
  [[nodiscard]] std::shared_ptr<ManagedConnection> requireActiveConnection() const;
  void switchToConnectionPlan(const ConnectionPlan& plan, transport::ShutdownOptions shutdownOptions);
  [[nodiscard]] std::shared_ptr<transport::ISubscription> bindLogicalSubscription(
      const std::shared_ptr<LogicalSubscriptionRegistration>& registration,
      const std::shared_ptr<ManagedConnection>& connection) const;
  [[nodiscard]] std::size_t addLogicalSubscription(
      const transport::SubscriptionSpec& spec,
      transport::MessageCallback callback);
  void removeLogicalSubscription(std::size_t id) noexcept;
  [[nodiscard]] bool shouldRunLatencyMaintenanceLocked() const noexcept;
  void runLatencyMonitor();
  void maybeHotSwitchToLowerLatencyConnection();
  void notifyLatencyMonitorWake() noexcept;
  void notifyLatencyMonitorScheduleReset() noexcept;
  void handleTransportStateChange(std::size_t generation, KinopioState state);
  void handleTransportError(std::size_t generation, std::string message);
  void replaceActiveConnectionForTesting(const KinopioOptions& replacementOptions);
  void setRandomSeedForTesting(std::uint64_t seed);
  void setLatencyMaintenanceConfigForTesting(
      std::chrono::milliseconds interval,
      std::chrono::nanoseconds threshold);
  void requestLatencyMaintenanceForTesting();
  void setBeforePromoteCandidateHookForTesting(std::function<void()> hook);
  [[nodiscard]] transport::ConnectionSnapshot activeConnectionSnapshotForTesting() const;
  [[nodiscard]] std::shared_ptr<const Codec> codec() const;

  mutable std::mutex mutex_;
  mutable std::mutex switchMutex_;
  mutable std::condition_variable stateCv_;
  mutable std::condition_variable latencyMonitorCv_;
  KinopioOptions options_;
  std::shared_ptr<const Codec> codec_;
  std::shared_ptr<transport::IConnectionFactory> connectionFactory_;
  std::thread bootstrapThread_;
  std::thread latencyMonitorThread_;
  std::mt19937_64 randomEngine_{std::random_device{}()};
  ConnectionPlan currentPlan_;
  std::shared_ptr<ManagedConnection> activeConnection_;
  std::shared_ptr<ManagedConnection> candidateConnection_;
  std::unordered_map<std::string, std::shared_ptr<ScopeImpl>> scopes_;
  std::unordered_map<std::size_t, std::shared_ptr<LogicalSubscriptionRegistration>> logicalSubscriptions_;
  std::unordered_map<std::size_t, StateChangeListener> listeners_;
  std::size_t nextConnectionGeneration_{1};
  std::size_t nextLogicalSubscriptionId_{1};
  std::size_t nextListenerId_{1};
  std::chrono::milliseconds latencyMonitorInterval_{std::chrono::seconds{30}};
  std::chrono::nanoseconds latencySwitchThreshold_{std::chrono::milliseconds{30}};
  bool latencyMonitorWakeRequested_{false};
  bool latencyMonitorScheduleReset_{false};
  KinopioState state_{KinopioState::disconnected};
  bool disposed_{false};
  std::string lastError_;
  std::function<void()> beforePromoteCandidateHook_;

  friend class TestFactory;
  friend class VariableImpl;
};

}  // namespace kinopio::detail
