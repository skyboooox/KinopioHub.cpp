#include "endpoint.hpp"
#include "state.hpp"
#include <cmath>
namespace kinopio::detail {
thread_local int callback_depth = 0;
State::State(std::string ns, Json opts) : namespace_name(std::move(ns)), options(std::move(opts)) {
  if (!options.is_object() || options.contains("namespace") || options.contains("name"))
    throw Error("INVALID_OPTIONS", "Options must be an object without namespace or name");
  const Json defaults{{"healthInterval", 5000},
                      {"probeInterval", 15000}, {"timeout", 3000},
                      {"maxVariables", 10000},  {"maxMemoryBytes", 16777216},
                      {"maxInstances", 1024},   {"peerTimeout", 2400}};
  bool explicit_timeout = options.contains("timeout");
  bool explicit_peer = options.contains("peerTimeout");
  for (auto [k, v] : defaults.items())
    if (!options.contains(k))
      options[k] = v;
  for (auto k : {"healthInterval", "probeInterval", "timeout", "maxVariables",
                 "maxMemoryBytes", "maxInstances", "peerTimeout"})
    if (!options[k].is_number_integer() || options[k].get<int64_t>() <= 0 ||
        options[k].get<int64_t>() > 2147483647)
      throw Error("INVALID_OPTIONS", "Limits must be positive integers");
  if (!explicit_peer)
    options["peerTimeout"] =
        std::max<int64_t>(1, options["timeout"].get<int64_t>() * 8 / 10);
  wait_timeout = explicit_timeout                         ? option("timeout")
                 : options.value("mesh", Json()) == false ? option("timeout")
                                                          : 60000;
  if (options.contains("mesh") && !options["mesh"].is_boolean() &&
      !options["mesh"].is_object())
    throw Error("INVALID_OPTIONS", "mesh must be boolean or an object");
  if (options.contains("selection")) {
    const auto &selection = options["selection"];
    if (!selection.is_object())
      throw Error("INVALID_OPTIONS", "selection must be an object");
    for (auto k : {"improvementMs", "improvementRatio", "cooldownMs"})
      if (selection.contains(k) &&
          (!selection[k].is_number() ||
           !std::isfinite(selection[k].get<double>()) ||
           selection[k].get<double>() < 0))
        throw Error("INVALID_OPTIONS",
                    "selection values must be finite and nonnegative");
  }
  if (options.contains("servers")) {
    auto servers = options["servers"];
    if (servers.is_string())
      servers = Json::array({servers});
    if (!servers.is_array())
      throw Error("INVALID_OPTIONS", "servers must be URL strings");
    for (auto &server : servers) {
      if (!server.is_string())
        throw Error("INVALID_OPTIONS", "servers must be URL strings");
      auto address = server.get<std::string>();
      if (address.rfind("ws://", 0) == 0 || address.rfind("wss://", 0) == 0)
        throw Error("UNSUPPORTED_TRANSPORT",
                    "Official nats.c supports direct TCP/TLS, not WebSocket");
      endpoint(address);
    }
  }
  base = prefix(namespace_name);
}
State::~State() {
  if (worker.joinable()) {
    if (worker.get_id() == std::this_thread::get_id())
      worker.detach();
    else
      worker.join();
  }
}
void State::start() {
  messaging = std::make_shared<Messaging>(namespace_name);
  messaging->state = shared_from_this();
  messaging->start();
  worker = std::thread([self = shared_from_this()] { self->run(); });
}
void State::open() const {
  if (closed)
    throw Error("CLOSED", "SDK is closed");
}
int State::timeout(int t) const {
  if (t < 0)
    throw Error("INVALID_OPTIONS", "Timeout must be positive");
  return t ? t : wait_timeout;
}
Stop State::watch(std::function<void()> cb, std::string key) {
  size_t id;
  {
    std::lock_guard l(mutex);
    open();
    id = next_listener++;
    listeners[id] = {std::move(key), cb};
  }
  {
    std::lock_guard serial(dispatch);
    callback_depth++;
    try {
      cb();
    } catch (...) {
    }
    callback_depth--;
  }
  return [weak = weak_from_this(), id] {
    if (auto s = weak.lock()) {
      std::lock_guard l(s->mutex);
      s->listeners.erase(id);
    }
  };
}
void State::notify(const std::string &key) {
  std::vector<std::function<void()>> calls;
  {
    std::lock_guard l(mutex);
    for (auto &[id, listener] : listeners)
      if (key == "*" || listener.key.empty() || listener.key == key)
        calls.push_back(listener.callback);
    cv.notify_all();
  }
  std::lock_guard serial(dispatch);
  callback_depth++;
  for (auto &cb : calls)
    try {
      cb();
    } catch (...) {
    }
  callback_depth--;
}
void State::error(const std::exception &e) {
  {
    std::lock_guard l(mutex);
    if (closed)
      return;
    current_error = safe_error(e, options);
    last_error = current_error;
  }
  notify();
}
void State::close(bool wait) {
  if (messaging) messaging->close();
  std::shared_ptr<Transport> t;
  bool first;
  {
    std::lock_guard l(mutex);
    first = !closed;
    if (first) {
      closed = true;
      connection = "closed";
      t = std::move(transport);
      records = Json::object(); pending = Json::object(); reports = Json::object();
      memory = 0; cv.notify_all();
    }
  }
  if (t) t->close();
  if (first) notify();
  bool callback = false;
  try { check_message_wait(); } catch (...) { callback = true; }
  if (wait && !callback && worker.get_id() != std::this_thread::get_id()) {
    std::lock_guard join_lock(worker_join);
    if (worker.joinable()) worker.join();
  }
  if (first) { std::lock_guard l(mutex); listeners.clear(); }
}
Json State::status() const {
  std::lock_guard l(mutex);
  size_t bytes = 0;
  for (auto i = pending.begin(); i != pending.end(); ++i)
    if (records.contains(i.key()))
      bytes += json_stringify(records[i.key()]).size();
  return {{"instanceId", instance},
          {"namespace", namespace_name},
          {"sdk", "cpp"},
          {"version", VERSION},
          {"runtime", "native / nats.c " + nats_client_version()},
          {"uptimeMs", monotonic() - started},
          {"connection", connection},
          {"mesh", mesh ? mesh->status()
                        : Json{{"role", options.value("mesh", Json()) == false
                                            ? "disabled"
                                            : "discovering"},
                               {"leaderId", nullptr},
                               {"members", 0},
                               {"reason", "initializing"},
                               {"upstreamConnected", nullptr}}},
          {"server", url.empty() ? Json(nullptr) : Json(url)},
          {"rttMs", url.empty() ? Json(nullptr) : Json(rtt)},
          {"lastSwitchReason", reason.empty() ? Json(nullptr) : Json(reason)},
          {"pendingVariables", pending.size()},
          {"pendingBytes", bytes},
          {"variables", references.size()},
          {"subscriptions", listeners.size()},
          {"reconnects", reconnects},
          {"sentMessages", sent},
          {"receivedMessages", received},
          {"sentBytes", sent_bytes},
          {"receivedBytes", received_bytes},
          {"health", !current_error.is_null()    ? "error"
                     : connection == "connected" ? "ok"
                                                 : "warning"},
          {"messaging", messaging ? messaging->status() : Json::object()},
          {"currentError", current_error},
          {"lastError", last_error}};
}
void State::wait_connected(int t) {
  auto until =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout(t));
  std::unique_lock l(mutex);
  open();
  if (!cv.wait_until(l, until,
                     [&] { return closed || connection == "connected"; }))
    throw Error("TIMEOUT", "Connection timed out");
  open();
}
} // namespace kinopio::detail
namespace kinopio {
Hub::Hub() : Hub(detail::uuid()) {}
Hub::Hub(std::nullopt_t, Json o) : Hub(detail::uuid(), std::move(o)) {}
Hub::Hub(const std::string &ns, Json o)
    : state_(std::make_shared<detail::State>(ns, std::move(o))), instances(state_) {
  state_->start();
}
Hub::~Hub() { close(); }
void Hub::close() { state_->close(); }
Hub &Hub::ready() {
  std::lock_guard l(state_->mutex);
  state_->open();
  return *this;
}
Hub &Hub::connected(int t) {
  detail::check_message_wait();
  state_->wait_connected(t);
  return *this;
}
void Hub::flush(int t) {
  detail::check_message_wait();
  state_->wait_connected(t);
  state_->flush(state_->timeout(t));
}
Json Hub::status() const { return state_->status(); }
Stop Hub::watch(std::function<void(Json)> cb) const {
  auto s = state_;
  return s->watch([s, cb] { cb(s->status()); });
}
const std::string &Hub::namespaceName() const { return state_->namespace_name; }
} // namespace kinopio
