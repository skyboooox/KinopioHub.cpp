#pragma once
#include <kinopio/kinopio.hpp>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
namespace kinopio::detail {
class ManagedBroker {
public:
  std::string url, websocket_url;
  int port = 0, ws_port = 0, pid = 0;
  bool upstream_connected();
  void close();
  ~ManagedBroker();
  std::mutex mutex;
  int control_fd = -1, watchdog_pid = -1;
  std::string directory, monitor;
};
std::shared_ptr<ManagedBroker> start_managed_broker(const Json &options,
                                                    std::stop_token stop = {});
} // namespace kinopio::detail
