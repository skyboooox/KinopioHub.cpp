#pragma once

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
  void triggerConnected();
  void triggerError(std::string message);
  void triggerDisconnected();
  void triggerReconnect();
  void setFailNextRequest(bool fail);
  void setNoRespondersNextRequest(bool fail);

private:
  friend class FakeConnection;

  mutable std::mutex mutex_;
  std::vector<std::weak_ptr<FakeConnection>> connections_;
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

private:
  std::shared_ptr<FakeController> controller_;
  std::shared_ptr<FakeBus> bus_;
};

}  // namespace kinopio::transport
