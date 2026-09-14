#pragma once
#include "mesh.hpp"
#include "messaging.hpp"
#include "protocol.hpp"
#include "transport.hpp"
#include <condition_variable>
#include <map>
#include <mutex>
#include <set>
#include <thread>
namespace kinopio::detail {
struct State : std::enable_shared_from_this<State> {
  mutable std::mutex mutex;
  std::recursive_mutex dispatch;
  std::timed_mutex io;
  std::mutex worker_join;
  std::mutex writes;
  std::condition_variable cv;
  std::thread worker;
  const std::string namespace_name;
  Json options, records = Json::object(), pending = Json::object(),
                reports = Json::object();
  std::string writer = uuid(), instance = uuid(), clock = "0", base,
              connection = "starting", url, reason;
  Json current_error = nullptr, last_error = nullptr;
  std::shared_ptr<Transport> transport;
  std::shared_ptr<Messaging> messaging;
  bool draining = false;
  std::shared_ptr<MeshHandle> mesh;
  bool closed = false, discovered = false, ever = false;
  size_t memory = 0, next_listener = 1;
  long long started = monotonic(), sent = 0, received = 0, sent_bytes = 0,
            received_bytes = 0, reconnects = 0;
  int wait_timeout = 3000;
  double rtt = 0;
  long long last_switch = 0, sync_until = 0;
  std::string better, trusted;
  std::map<std::string, long long> requests;
  std::set<std::string> references;
  struct Listener {
    std::string key;
    std::function<void()> callback;
  };
  std::map<size_t, Listener> listeners;
  State(std::string, Json);
  ~State();
  void start();
  void run();
  void close(bool wait = true);
  void open() const;
  Json status() const;
  Json meta(const std::string &) const;
  std::pair<std::optional<Json>, Json> snapshot(const std::string &) const;
  std::optional<Json> value(const std::string &) const;
  Json instances() const;
  void notify(const std::string &key = "*");
  void error(const std::exception &);
  void commit(const Json &, bool);
  void write(const std::string &, const Json &, bool);
  void wait_connected(int);
  void flush(int, bool all = true);
  void publish(const std::shared_ptr<Transport> &, const std::string &,
               const Json &, const std::string &reply = "");
  void consume(const Message &);
  void report();
  void connect_cycle();
  Stop watch(std::function<void()>, std::string key = "");
  int timeout(int requested = 0) const;
  int option(const char *k) const { return options.at(k).get<int>(); }
};
} // namespace kinopio::detail
