#include "detail/hub_impl.hpp"

#include <algorithm>
#include <iostream>
#include <limits>
#include <utility>
#include <vector>

#include "detail/default_json_codec.hpp"
#include "detail/scope_impl.hpp"
#include "kinopio/errors.hpp"
#include "transport/nats_c_connection.hpp"

namespace kinopio::detail {

std::shared_ptr<HubImpl> HubImpl::create(
    KinopioOptions options,
    std::shared_ptr<transport::IConnectionFactory> factory) {
  auto impl = std::shared_ptr<HubImpl>(new HubImpl(std::move(options), std::move(factory)));
  impl->initialize();
  return impl;
}

HubImpl::HubImpl(KinopioOptions options, std::shared_ptr<transport::IConnectionFactory> factory)
    : options_(std::move(options)),
      codec_(options_.codec ? options_.codec : std::make_shared<DefaultJsonCodec>()),
      connectionFactory_(std::move(factory)) {}

HubImpl::~HubImpl() {
  dispose();
}

void HubImpl::initialize() {
  {
    std::scoped_lock lock(mutex_);
    state_ = KinopioState::connecting;
  }

  auto weakSelf = weak_from_this();
  bootstrapThread_ = std::thread([weakSelf]() {
    if (const auto self = weakSelf.lock()) {
      self->bootstrapInitialConnection();
    }
  });
  latencyMonitorThread_ = std::thread([weakSelf]() {
    if (const auto self = weakSelf.lock()) {
      self->runLatencyMonitor();
    }
  });
}

void HubImpl::bootstrapInitialConnection() {
  std::shared_ptr<ManagedConnection> active;

  try {
    auto plan = buildConnectionPlan(options_);
    active = createManagedConnection(plan);

    {
      std::scoped_lock lock(mutex_);
      if (disposed_) {
        active.reset();
      } else {
        currentPlan_ = plan;
        activeConnection_ = active;
      }
    }
  } catch (const std::exception& error) {
    std::vector<StateChangeListener> listeners;
    {
      std::scoped_lock lock(mutex_);
      if (disposed_) {
        return;
      }
      state_ = KinopioState::error;
      lastError_ = error.what();
      listeners.reserve(listeners_.size());
      for (const auto& [_, listener] : listeners_) {
        listeners.push_back(listener);
      }
    }

    stateCv_.notify_all();
    for (const auto& listener : listeners) {
      try {
        listener(KinopioState::error);
      } catch (...) {
        std::cerr << "ERROR: State change listener threw exception" << std::endl;
      }
    }
    return;
  }

  if (!active) {
    return;
  }

  active->transport->start();
}

void HubImpl::connected(std::chrono::milliseconds timeout) const {
  std::unique_lock lock(mutex_);
  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }

  const auto predicate = [this]() {
    return disposed_ || state_ == KinopioState::connected || state_ == KinopioState::error;
  };

  if (!stateCv_.wait_for(lock, timeout, predicate)) {
    throw TimeoutError("Timed out waiting for KinopioHub to connect");
  }

  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }

  if (state_ == KinopioState::error) {
    throw ConnectionError(lastError_.empty() ? "Connection failed" : lastError_);
  }
}

Payload HubImpl::request(std::string_view subject, const Payload& data, const RequestOptions& options) const {
  connected(options.timeout);
  const auto bytes = encode(data);
  std::shared_ptr<ManagedConnection> connection;
  {
    std::scoped_lock switchLock(switchMutex_);
    connection = requireActiveConnection();
  }
  return decode(connection->transport->request(subject, bytes, options.timeout));
}

void HubImpl::publish(std::string_view subject, const ByteBuffer& bytes) const {
  connected(options_.timeout);
  std::shared_ptr<ManagedConnection> connection;
  {
    std::scoped_lock switchLock(switchMutex_);
    connection = requireActiveConnection();
  }
  connection->transport->publish(subject, bytes);
}

ByteBuffer HubImpl::encode(const Payload& payload) const {
  return codec()->encode(payload);
}

Payload HubImpl::decode(std::span<const std::uint8_t> bytes) const {
  return codec()->decode(bytes);
}

std::shared_ptr<transport::ISubscription> HubImpl::subscribe(
    const transport::SubscriptionSpec& spec,
    transport::MessageCallback callback) const {
  connected(options_.timeout);
  std::shared_ptr<ManagedConnection> active;
  {
    std::scoped_lock switchLock(switchMutex_);
    active = requireActiveConnection();
  }
  auto uniqueSubscription = active->transport->subscribe(spec, std::move(callback));
  return std::shared_ptr<transport::ISubscription>(std::move(uniqueSubscription));
}

void HubImpl::reply(std::string_view replySubject, const ByteBuffer& bytes) const {
  std::shared_ptr<ManagedConnection> connection;
  {
    std::scoped_lock switchLock(switchMutex_);
    connection = requireActiveConnection();
  }
  connection->transport->reply(replySubject, bytes);
}

void HubImpl::reconnect() {
  if (options_.servers.size() <= 1) {
    requireActiveConnection()->transport->reconnect(options_.reconnectTimeout);
    return;
  }

  switchToConnectionPlan(
      buildConnectionPlan(options_),
      transport::ShutdownOptions{
          transport::ShutdownMode::graceful,
          options_.timeout,
      });
}

void HubImpl::dispose() noexcept {
  std::shared_ptr<ManagedConnection> active;
  std::shared_ptr<ManagedConnection> candidate;
  std::vector<std::shared_ptr<transport::ISubscription>> registrations;
  std::thread bootstrapThread;
  std::thread latencyMonitorThread;

  {
    std::scoped_lock switchLock(switchMutex_);
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      return;
    }

    disposed_ = true;
    listeners_.clear();
    scopes_.clear();

    for (auto& [_, registration] : logicalSubscriptions_) {
      registrations.push_back(std::move(registration->transportSubscription));
    }
    logicalSubscriptions_.clear();

    active = std::move(activeConnection_);
    candidate = std::move(candidateConnection_);
    bootstrapThread = std::move(bootstrapThread_);
    latencyMonitorThread = std::move(latencyMonitorThread_);
    state_ = KinopioState::disconnected;
    latencyMonitorWakeRequested_ = true;
    latencyMonitorScheduleReset_ = false;
  }
  stateCv_.notify_all();
  notifyLatencyMonitorWake();

  for (const auto& registration : registrations) {
    if (registration) {
      registration->unsubscribe();
    }
  }

  const auto shutdownOptions = transport::ShutdownOptions{
      transport::ShutdownMode::immediate,
      options_.timeout,
  };
  if (candidate) {
    candidate->transport->shutdown(shutdownOptions);
  }
  if (active) {
    active->transport->shutdown(shutdownOptions);
  }

  if (bootstrapThread.joinable()) {
    bootstrapThread.join();
  }
  if (latencyMonitorThread.joinable()) {
    latencyMonitorThread.join();
  }
}

std::shared_ptr<ScopeImpl> HubImpl::getScope(std::string_view name) {
  std::scoped_lock lock(mutex_);
  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }

  const auto key = std::string(name);
  const auto it = scopes_.find(key);
  if (it != scopes_.end()) {
    return it->second;
  }

  auto scope = std::make_shared<ScopeImpl>(shared_from_this(), key);
  scopes_.emplace(key, scope);
  return scope;
}

StateListenerHandle HubImpl::onStateChange(StateChangeListener listener) {
  std::size_t id = 0;
  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      throw DisposedError("KinopioHub has been disposed");
    }
    id = nextListenerId_++;
    listeners_.emplace(id, listener);
  }

  auto weakSelf = weak_from_this();
  return StateListenerHandle([weakSelf, id]() noexcept {
    if (const auto self = weakSelf.lock()) {
      std::scoped_lock lock(self->mutex_);
      self->listeners_.erase(id);
    }
  });
}

KinopioState HubImpl::state() const noexcept {
  std::scoped_lock lock(mutex_);
  return state_;
}

bool HubImpl::isConnected() const noexcept {
  std::scoped_lock lock(mutex_);
  return state_ == KinopioState::connected;
}

bool HubImpl::isDisposed() const noexcept {
  std::scoped_lock lock(mutex_);
  return disposed_;
}

const KinopioOptions& HubImpl::options() const noexcept {
  return options_;
}

ServerSelectionMode HubImpl::resolveServerSelectionMode(const KinopioOptions& options) const noexcept {
  if (options.serverSelectionMode.has_value()) {
    return *options.serverSelectionMode;
  }
  if (options.noRandomize.configured()) {
    return options.noRandomize.value() ? ServerSelectionMode::ordered : ServerSelectionMode::random;
  }
  return ServerSelectionMode::latency;
}

HubImpl::ConnectionPlan HubImpl::buildConnectionPlan(const KinopioOptions& options) {
  ConnectionPlan plan;
  plan.selectionMode = resolveServerSelectionMode(options);
  plan.noRandomize = true;
  plan.servers = buildOrderedServerCycle(options.servers, plan.selectionMode);
  return plan;
}

std::vector<std::string> HubImpl::buildOrderedServerCycle(
    const std::vector<std::string>& servers,
    ServerSelectionMode selectionMode) {
  if (servers.size() <= 1) {
    return servers;
  }

  switch (selectionMode) {
    case ServerSelectionMode::ordered:
      return servers;
    case ServerSelectionMode::random:
      return shuffleServersForCycle(servers);
    case ServerSelectionMode::latency:
      return rankServersByLatency(servers);
  }

  return servers;
}

std::vector<std::string> HubImpl::shuffleServersForCycle(std::vector<std::string> servers) {
  std::scoped_lock lock(mutex_);
  std::shuffle(servers.begin(), servers.end(), randomEngine_);
  return servers;
}

std::vector<HubImpl::ProbeResult> HubImpl::collectLatencyProbeResults(const std::vector<std::string>& servers) {
  std::vector<std::future<ProbeResult>> probes;
  probes.reserve(servers.size());

  for (std::size_t index = 0; index < servers.size(); ++index) {
    probes.push_back(std::async(
        std::launch::async,
        [this, server = servers[index], index]() mutable {
          return probeServer(std::move(server), index);
        }));
  }

  std::vector<ProbeResult> results;
  results.reserve(servers.size());
  for (std::size_t index = 0; index < probes.size(); ++index) {
    try {
      results.push_back(probes[index].get());
    } catch (...) {
      // Defensive fallback: a failed probe should not abort the whole cycle.
      ProbeResult failed;
      failed.server = servers[index];
      failed.originalIndex = index;
      results.push_back(std::move(failed));
    }
  }
  return results;
}

std::vector<std::string> HubImpl::orderServersByLatency(
    const std::vector<std::string>& servers,
    std::vector<ProbeResult> results) const {
  if (results.empty()) {
    return servers;
  }

  const auto healthyCount = static_cast<std::size_t>(
      std::count_if(results.begin(), results.end(), [](const ProbeResult& result) { return result.healthy; }));

  if (healthyCount == 0) {
    return servers;
  }

  std::stable_sort(
      results.begin(),
      results.end(),
      [](const ProbeResult& lhs, const ProbeResult& rhs) {
        if (lhs.healthy != rhs.healthy) {
          return lhs.healthy && !rhs.healthy;
        }

        if (!lhs.healthy && !rhs.healthy) {
          return lhs.originalIndex < rhs.originalIndex;
        }

        const auto lhsRtt = lhs.roundTripTime.value_or(std::chrono::nanoseconds::max());
        const auto rhsRtt = rhs.roundTripTime.value_or(std::chrono::nanoseconds::max());
        if (lhsRtt != rhsRtt) {
          return lhsRtt < rhsRtt;
        }
        return lhs.originalIndex < rhs.originalIndex;
      });

  std::vector<std::string> orderedServers;
  orderedServers.reserve(results.size());
  for (const auto& result : results) {
    orderedServers.push_back(result.server);
  }
  return orderedServers;
}

std::vector<std::string> HubImpl::rankServersByLatency(const std::vector<std::string>& servers) {
  return orderServersByLatency(servers, collectLatencyProbeResults(servers));
}

HubImpl::ProbeResult HubImpl::probeServer(std::string server, std::size_t originalIndex) {
  ProbeResult result;
  result.server = std::move(server);
  result.originalIndex = originalIndex;

  auto probeOptions = options_;
  probeOptions.servers = {result.server};
  probeOptions.noRandomize = true;
  probeOptions.serverSelectionMode.reset();
  probeOptions.autoRetry = false;
  probeOptions.maxReconnectAttempts = 0;
  probeOptions.retryBackoffFactor = 0.0;
  probeOptions.reconnectTimeWait = std::chrono::milliseconds{0};

  auto connection = ensureConnectionFactory()->create(
      probeOptions,
      [](KinopioState) {},
      [](std::string) {});

  connection->start();
  try {
    connection->waitForConnected(options_.reconnectTimeout);
    const auto snapshot = connection->probe(options_.timeout);
    result.healthy = snapshot.connected;
    result.roundTripTime = snapshot.roundTripTime;
  } catch (...) {
    result.healthy = false;
  }

  connection->shutdown(transport::ShutdownOptions{
      transport::ShutdownMode::immediate,
      options_.timeout,
  });
  return result;
}

std::shared_ptr<transport::IConnectionFactory> HubImpl::ensureConnectionFactory() {
  std::scoped_lock lock(mutex_);
  if (!connectionFactory_) {
    connectionFactory_ = transport::makeNatsCConnectionFactory();
  }
  return connectionFactory_;
}

KinopioOptions HubImpl::makeTransportOptions(const ConnectionPlan& plan) const {
  auto transportOptions = options_;
  transportOptions.servers = plan.servers;
  transportOptions.noRandomize = plan.noRandomize;
  transportOptions.serverSelectionMode = plan.selectionMode;
  return transportOptions;
}

std::shared_ptr<HubImpl::ManagedConnection> HubImpl::createManagedConnection(const ConnectionPlan& plan) {
  auto factory = ensureConnectionFactory();

  std::size_t generation = 0;
  {
    std::scoped_lock lock(mutex_);
    connectionFactory_ = factory;
    generation = nextConnectionGeneration_++;
  }

  auto weakSelf = weak_from_this();
  auto transportOptions = makeTransportOptions(plan);
  auto managed = std::make_shared<ManagedConnection>();
  managed->generation = generation;
  managed->plan = plan;
  managed->transport = factory->create(
      transportOptions,
      [weakSelf, generation](KinopioState state) {
        if (const auto self = weakSelf.lock()) {
          self->handleTransportStateChange(generation, state);
        }
      },
      [weakSelf, generation](std::string message) {
        if (const auto self = weakSelf.lock()) {
          self->handleTransportError(generation, std::move(message));
        }
      });
  managed->snapshot.state = KinopioState::disconnected;
  managed->snapshot.connected = false;
  return managed;
}

void HubImpl::updateManagedConnectionSnapshot(std::size_t generation, transport::ConnectionSnapshot snapshot) noexcept {
  std::scoped_lock lock(mutex_);
  if (const auto connection = findManagedConnectionLocked(generation)) {
    connection->snapshot = std::move(snapshot);
  }
}

std::shared_ptr<HubImpl::ManagedConnection> HubImpl::findManagedConnectionLocked(std::size_t generation) const {
  if (activeConnection_ && activeConnection_->generation == generation) {
    return activeConnection_;
  }
  if (candidateConnection_ && candidateConnection_->generation == generation) {
    return candidateConnection_;
  }
  return {};
}

std::shared_ptr<HubImpl::ManagedConnection> HubImpl::requireActiveConnection() const {
  std::scoped_lock lock(mutex_);
  if (disposed_) {
    throw DisposedError("KinopioHub has been disposed");
  }
  if (!activeConnection_ || !activeConnection_->transport) {
    throw ConnectionError("NATS connection is not available");
  }
  return activeConnection_;
}

void HubImpl::switchToConnectionPlan(const ConnectionPlan& plan, transport::ShutdownOptions shutdownOptions) {
  std::scoped_lock switchLock(switchMutex_);

  auto candidate = createManagedConnection(plan);
  std::shared_ptr<ManagedConnection> staleCandidate;
  std::vector<std::shared_ptr<LogicalSubscriptionRegistration>> registrations;
  std::vector<std::shared_ptr<transport::ISubscription>> reboundSubscriptions;
  std::vector<std::shared_ptr<transport::ISubscription>> oldSubscriptions;
  std::shared_ptr<ManagedConnection> oldActive;
  std::shared_ptr<ManagedConnection> rejectedCandidate;
  std::function<void()> beforePromoteHook;

  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      throw DisposedError("KinopioHub has been disposed");
    }
    staleCandidate = std::move(candidateConnection_);
    candidateConnection_ = candidate;
  }

  if (staleCandidate) {
    staleCandidate->transport->shutdown(transport::ShutdownOptions{
        transport::ShutdownMode::immediate,
        options_.timeout,
    });
  }

  candidate->transport->start();

  try {
    candidate->transport->waitForConnected(options_.reconnectTimeout);
    const auto snapshot = candidate->transport->probe(options_.timeout);
    updateManagedConnectionSnapshot(candidate->generation, snapshot);

    {
      std::scoped_lock lock(mutex_);
      if (disposed_) {
        throw DisposedError("KinopioHub has been disposed");
      }
      if (!candidateConnection_ || candidateConnection_->generation != candidate->generation) {
        throw ConnectionError("Candidate connection is no longer current");
      }
      registrations.reserve(logicalSubscriptions_.size());
      for (const auto& [_, registration] : logicalSubscriptions_) {
        registrations.push_back(registration);
      }
      oldActive = activeConnection_;
      beforePromoteHook = beforePromoteCandidateHook_;
    }

    reboundSubscriptions.reserve(registrations.size());
    for (const auto& registration : registrations) {
      reboundSubscriptions.push_back(bindLogicalSubscription(registration, candidate));
    }

    if (beforePromoteHook) {
      beforePromoteHook();
    }

    {
      std::scoped_lock lock(mutex_);
      if (disposed_) {
        throw DisposedError("KinopioHub has been disposed");
      }
      if (!candidateConnection_ || candidateConnection_->generation != candidate->generation) {
        throw ConnectionError("Candidate connection is no longer current");
      }

      currentPlan_ = candidate->plan;
      activeConnection_ = candidate;
      candidateConnection_.reset();
      state_ = candidate->snapshot.state;
      lastError_.clear();

      oldSubscriptions.reserve(registrations.size());
      for (std::size_t index = 0; index < registrations.size(); ++index) {
        oldSubscriptions.push_back(std::move(registrations[index]->transportSubscription));
        registrations[index]->transportSubscription = reboundSubscriptions[index];
      }
    }
  } catch (...) {
    for (const auto& subscription : reboundSubscriptions) {
      if (subscription) {
        subscription->unsubscribe();
      }
    }

    {
      std::scoped_lock lock(mutex_);
      if (candidateConnection_ && candidateConnection_->generation == candidate->generation) {
        rejectedCandidate = std::move(candidateConnection_);
      }
    }
    if (rejectedCandidate) {
      rejectedCandidate->transport->shutdown(transport::ShutdownOptions{
          transport::ShutdownMode::immediate,
          options_.timeout,
      });
    }
    throw;
  }

  for (const auto& subscription : oldSubscriptions) {
    if (subscription) {
      subscription->unsubscribe();
    }
  }

  if (oldActive) {
    oldActive->transport->shutdown(shutdownOptions);
  }
  stateCv_.notify_all();
  notifyLatencyMonitorScheduleReset();
}

std::shared_ptr<transport::ISubscription> HubImpl::bindLogicalSubscription(
    const std::shared_ptr<LogicalSubscriptionRegistration>& registration,
    const std::shared_ptr<ManagedConnection>& connection) const {
  auto uniqueSubscription = connection->transport->subscribe(registration->spec, registration->callback);
  return std::shared_ptr<transport::ISubscription>(std::move(uniqueSubscription));
}

std::size_t HubImpl::addLogicalSubscription(
    const transport::SubscriptionSpec& spec,
    transport::MessageCallback callback) {
  connected(options_.timeout);

  auto registration = std::make_shared<LogicalSubscriptionRegistration>();
  registration->spec = spec;
  registration->callback = std::move(callback);

  {
    std::scoped_lock switchLock(switchMutex_);
    std::shared_ptr<ManagedConnection> active;
    {
      std::scoped_lock lock(mutex_);
      if (disposed_) {
        throw DisposedError("KinopioHub has been disposed");
      }
      registration->id = nextLogicalSubscriptionId_++;
      active = activeConnection_;
    }

    if (!active) {
      throw ConnectionError("NATS connection is not available");
    }

    registration->transportSubscription = bindLogicalSubscription(registration, active);

    std::scoped_lock lock(mutex_);
    if (disposed_) {
      if (registration->transportSubscription) {
        registration->transportSubscription->unsubscribe();
      }
      throw DisposedError("KinopioHub has been disposed");
    }
    logicalSubscriptions_.emplace(registration->id, registration);
  }

  return registration->id;
}

void HubImpl::removeLogicalSubscription(std::size_t id) noexcept {
  std::shared_ptr<transport::ISubscription> subscription;
  {
    std::scoped_lock switchLock(switchMutex_);
    std::scoped_lock lock(mutex_);
    const auto it = logicalSubscriptions_.find(id);
    if (it == logicalSubscriptions_.end()) {
      return;
    }
    subscription = std::move(it->second->transportSubscription);
    logicalSubscriptions_.erase(it);
  }

  if (subscription) {
    subscription->unsubscribe();
  }
}

bool HubImpl::shouldRunLatencyMaintenanceLocked() const noexcept {
  return !disposed_ && state_ == KinopioState::connected && activeConnection_ != nullptr &&
         candidateConnection_ == nullptr && currentPlan_.selectionMode == ServerSelectionMode::latency &&
         options_.servers.size() > 1;
}

void HubImpl::runLatencyMonitor() {
  std::unique_lock lock(mutex_);
  while (!disposed_) {
    const auto interval = latencyMonitorInterval_;
    const auto awakened = latencyMonitorCv_.wait_for(lock, interval, [this]() {
      return disposed_ || latencyMonitorWakeRequested_ || latencyMonitorScheduleReset_;
    });

    if (disposed_) {
      return;
    }

    if (latencyMonitorScheduleReset_) {
      latencyMonitorScheduleReset_ = false;
      continue;
    }

    const bool runImmediately = latencyMonitorWakeRequested_;
    latencyMonitorWakeRequested_ = false;
    if (!runImmediately && !awakened) {
      if (!shouldRunLatencyMaintenanceLocked()) {
        continue;
      }
    } else if (!shouldRunLatencyMaintenanceLocked()) {
      continue;
    }

    lock.unlock();
    try {
      maybeHotSwitchToLowerLatencyConnection();
    } catch (...) {
      // Background maintenance must never tear down the hub.
    }
    lock.lock();
  }
}

void HubImpl::maybeHotSwitchToLowerLatencyConnection() {
  std::optional<std::string> activeServer;
  std::chrono::nanoseconds switchThreshold{0};

  {
    std::scoped_lock lock(mutex_);
    if (!shouldRunLatencyMaintenanceLocked()) {
      return;
    }

    if (activeConnection_ && activeConnection_->snapshot.connectedUrl) {
      activeServer = activeConnection_->snapshot.connectedUrl;
    } else if (activeConnection_ && !activeConnection_->plan.servers.empty()) {
      activeServer = activeConnection_->plan.servers.front();
    }
    switchThreshold = latencySwitchThreshold_;
  }

  const auto probeResults = collectLatencyProbeResults(options_.servers);
  const auto orderedServers = orderServersByLatency(options_.servers, probeResults);
  if (orderedServers.empty()) {
    return;
  }

  const auto bestHealthy = std::find_if(
      probeResults.begin(),
      probeResults.end(),
      [&orderedServers](const ProbeResult& result) {
        return result.healthy && result.server == orderedServers.front();
      });
  if (bestHealthy == probeResults.end()) {
    return;
  }

  auto currentProbe = probeResults.end();
  if (activeServer) {
    currentProbe = std::find_if(
        probeResults.begin(),
        probeResults.end(),
        [&activeServer](const ProbeResult& result) { return result.server == *activeServer; });
  }

  if (activeServer && bestHealthy->server == *activeServer) {
    return;
  }

  bool shouldSwitch = false;
  if (currentProbe == probeResults.end() || !currentProbe->healthy) {
    shouldSwitch = true;
  } else if (currentProbe->roundTripTime && bestHealthy->roundTripTime) {
    shouldSwitch = *currentProbe->roundTripTime >= *bestHealthy->roundTripTime + switchThreshold;
  }

  if (!shouldSwitch) {
    return;
  }

  ConnectionPlan plan;
  plan.selectionMode = ServerSelectionMode::latency;
  plan.noRandomize = true;
  plan.servers = orderedServers;
  switchToConnectionPlan(
      plan,
      transport::ShutdownOptions{
          transport::ShutdownMode::graceful,
          options_.timeout,
      });
}

void HubImpl::notifyLatencyMonitorWake() noexcept {
  {
    std::scoped_lock lock(mutex_);
    latencyMonitorWakeRequested_ = true;
  }
  latencyMonitorCv_.notify_all();
}

void HubImpl::notifyLatencyMonitorScheduleReset() noexcept {
  {
    std::scoped_lock lock(mutex_);
    latencyMonitorScheduleReset_ = true;
    latencyMonitorWakeRequested_ = false;
  }
  latencyMonitorCv_.notify_all();
}

void HubImpl::handleTransportStateChange(std::size_t generation, KinopioState state) {
  std::vector<StateChangeListener> listeners;
  std::shared_ptr<ManagedConnection> connection;
  bool notifyListeners = false;
  bool resetLatencySchedule = false;

  {
    std::scoped_lock lock(mutex_);
    if (disposed_) {
      return;
    }

    connection = findManagedConnectionLocked(generation);
    if (!connection) {
      return;
    }

    connection->snapshot.state = state;
    connection->snapshot.connected = state == KinopioState::connected;

    if (activeConnection_ && activeConnection_->generation == generation) {
      state_ = state;
      if (state == KinopioState::connected) {
        lastError_.clear();
        resetLatencySchedule = true;
      }

      listeners.reserve(listeners_.size());
      for (const auto& [_, listener] : listeners_) {
        listeners.push_back(listener);
      }
      notifyListeners = true;
    }
  }

  if (state == KinopioState::connected && connection) {
    updateManagedConnectionSnapshot(generation, connection->transport->snapshot());
  }

  if (resetLatencySchedule) {
    notifyLatencyMonitorScheduleReset();
  }

  if (!notifyListeners) {
    return;
  }

  stateCv_.notify_all();
  for (const auto& listener : listeners) {
    try {
      listener(state);
    } catch (...) {
      std::cerr << "ERROR: State change listener threw exception" << std::endl;
    }
  }
}

void HubImpl::handleTransportError(std::size_t generation, std::string message) {
  std::scoped_lock lock(mutex_);
  if (disposed_) {
    return;
  }

  if (activeConnection_ && activeConnection_->generation == generation) {
    lastError_ = std::move(message);
    return;
  }
  if (candidateConnection_ && candidateConnection_->generation == generation) {
    candidateConnection_->snapshot.state = KinopioState::error;
    candidateConnection_->snapshot.connected = false;
  }
}

void HubImpl::replaceActiveConnectionForTesting(const KinopioOptions& replacementOptions) {
  switchToConnectionPlan(
      buildConnectionPlan(replacementOptions),
      transport::ShutdownOptions{
          transport::ShutdownMode::graceful,
          replacementOptions.timeout,
      });
}

void HubImpl::setRandomSeedForTesting(std::uint64_t seed) {
  std::scoped_lock lock(mutex_);
  randomEngine_.seed(seed);
}

void HubImpl::setLatencyMaintenanceConfigForTesting(
    std::chrono::milliseconds interval,
    std::chrono::nanoseconds threshold) {
  {
    std::scoped_lock lock(mutex_);
    latencyMonitorInterval_ = interval;
    latencySwitchThreshold_ = threshold;
    latencyMonitorScheduleReset_ = true;
    latencyMonitorWakeRequested_ = false;
  }
  latencyMonitorCv_.notify_all();
}

void HubImpl::requestLatencyMaintenanceForTesting() {
  notifyLatencyMonitorWake();
}

void HubImpl::setBeforePromoteCandidateHookForTesting(std::function<void()> hook) {
  std::scoped_lock lock(mutex_);
  beforePromoteCandidateHook_ = std::move(hook);
}

transport::ConnectionSnapshot HubImpl::activeConnectionSnapshotForTesting() const {
  std::scoped_lock lock(mutex_);
  if (!activeConnection_) {
    return {};
  }
  return activeConnection_->snapshot;
}

std::shared_ptr<const Codec> HubImpl::codec() const {
  std::scoped_lock lock(mutex_);
  return codec_;
}

}  // namespace kinopio::detail
