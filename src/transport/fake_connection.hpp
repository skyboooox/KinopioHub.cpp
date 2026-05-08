#pragma once

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "transport/i_connection.hpp"

namespace kinopio::transport {

class FakeBus;
class FakeConnection;

class FakeController final : public std::enable_shared_from_this<FakeController> {
public:
  enum class InitialMode {
    connected,
    connecting,
    error,
  };

  FakeController();

  void setInitialMode(InitialMode mode);
  void setServerInitialMode(std::string server, InitialMode mode, std::string errorMessage = {});
  void setServerRoundTripTime(std::string server, std::chrono::nanoseconds roundTripTime);
  void triggerConnected();
  void triggerError(std::string message);
  void triggerDisconnected();
  void triggerReconnect();
  void triggerGracefulClose();
  void setFailNextRequest(bool fail);
  void setNoRespondersNextRequest(bool fail);

private:
  friend class FakeConnection;

  struct ServerProfile final {
    InitialMode initialMode{InitialMode::connected};
    std::chrono::nanoseconds roundTripTime{std::chrono::milliseconds{1}};
    std::string errorMessage;
  };

  mutable std::mutex mutex_;
  std::vector<std::weak_ptr<FakeConnection>> connections_;
  std::unordered_map<std::string, ServerProfile> serverProfiles_;
  InitialMode initialMode_{InitialMode::connected};
  bool failNextRequest_{false};
  bool noRespondersNextRequest_{false};
};

class FakeConnectionFactory final : public IConnectionFactory {
public:
  explicit FakeConnectionFactory(std::shared_ptr<FakeController> controller = {});

  [[nodiscard]] std::shared_ptr<IConnection> create(
      const KinopioOptions& options,
      StateCallback stateCallback,
      ErrorCallback errorCallback) override;

  [[nodiscard]] std::shared_ptr<FakeController> controller() const noexcept;
  [[nodiscard]] std::vector<std::vector<std::string>> createdServerLists() const;
  void resetCreateLog();

private:
  mutable std::mutex mutex_;
  std::shared_ptr<FakeController> controller_;
  std::shared_ptr<FakeBus> bus_;
  std::vector<std::vector<std::string>> createdServerLists_;
};

}  // namespace kinopio::transport
