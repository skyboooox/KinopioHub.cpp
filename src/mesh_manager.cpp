#include "broker.hpp"
#include "mesh_internal.hpp"
#include "protocol.hpp"
#include <algorithm>
#include <condition_variable>
#include <future>
namespace kinopio::detail {
struct MeshManager {
  Json config;
  std::string id = uuid(), host = mesh_host_id();
  std::mutex mutex;
  std::stop_source stop;
  std::atomic<bool> closed{false};
  std::thread worker;
  std::condition_variable wake;
  std::unique_ptr<MeshTransport> transport;
  std::shared_ptr<ManagedBroker> broker;
  MeshElection election;
  MeshLoad sampler;
  Json peers = Json::object(), hints = Json::object(),
       observations = Json::object();
  Json load = {{"cpu", 0}, {"memory", 0}},
       uplink = {{"reachable", nullptr}, {"rtt", nullptr}}, vote = nullptr,
       upstream = nullptr;
  Json current = {{"role", "discovering"},
                  {"leaderId", nullptr},
                  {"members", 1},
                  {"reason", "Discovering LAN candidates"},
                  {"upstreamConnected", nullptr}},
       leader = nullptr;
  uint64_t seq = 0;
  int port = 0;
  double started = mesh_now(), retry = 0, drain = 0, next_uplink = 0;
  std::string broker_error;
  explicit MeshManager(Json c)
      : config(std::move(c)), election(id, config["minimumTermMs"].get<int>()) {
  }
  ~MeshManager() { close(); }
  Json envelope(Json extra) {
    Json p = {{"protocol", PROTOCOL}, {"domain", config["domain"]}};
    p.update(extra);
    return mesh_sign(p, config["key"]);
  }
  Json advertisement() {
    Json b = nullptr;
    if (broker)
      b = {{"port", broker->port},
           {"wsPort", broker->ws_port},
           {"upstreamConnected", upstream}};
    return {
        {"id", id},         {"hostId", host},
        {"seq", ++seq},     {"port", port},
        {"vote", vote},     {"load", load},
        {"uplink", uplink}, {"observations", observations},
        {"broker", b},      {"retryAfterMs", std::max(0., retry - mesh_now())}};
  }
  void hint(const std::string &who, const std::string &address, int p,
            uint64_t sequence) {
    auto old = hints.value(who, Json());
    if ((!old.is_null() && sequence < old["seq"].get<uint64_t>()) ||
        (old.is_null() && hints.size() >= 32))
      return;
    Json addresses = old.is_null() ? Json::array() : old["addresses"];
    if (std::find(addresses.begin(), addresses.end(), address) ==
        addresses.end())
      addresses.push_back(address);
    if (addresses.size() > 4)
      addresses.erase(addresses.begin());
    hints[who] = {{"id", who},
                  {"port", p},
                  {"address", old.is_null() ? Json(address) : old["address"]},
                  {"addresses", addresses},
                  {"seq", sequence},
                  {"seen", mesh_now()}};
  }
  Json receive(const Json &message, const std::string &address, bool request) {
    std::lock_guard lock(mutex);
    if (closed)
      return nullptr;
    auto p = mesh_verify(message, config);
    if (p.is_null())
      return nullptr;
    try {
      if (request) {
        if (p.value("kind", "") == "discover" &&
            mesh_valid_id(p.at("challenge")))
          return envelope({{"kind", "discovery"},
                           {"challenge", p["challenge"]},
                           {"member", advertisement()}});
        if (p.value("kind", "") != "probe" ||
            !mesh_valid_id(p.at("challenge")) ||
            !mesh_valid_member(p.at("member")) || p["member"]["id"] == id)
          return nullptr;
        auto m = p["member"];
        hint(m["id"], address, m["port"], m["seq"]);
        return envelope({{"kind", "reply"},
                         {"challenge", p["challenge"]},
                         {"member", advertisement()}});
      }
      if (p.value("kind", "") != "hint" || !mesh_valid_id(p.at("id")) ||
          p["id"] == id || !p.at("port").is_number_integer() ||
          p["port"].get<int>() < 1 || p["port"].get<int>() > 65535 ||
          !p.at("seq").is_number_integer() || p["seq"].get<double>() < 0 ||
          p["seq"].get<double>() > 9007199254740991.)
        return nullptr;
      auto old = hints.value(p["id"].get<std::string>(), Json());
      if (!old.is_null() && p["seq"] == old["seq"] &&
          std::find(old["addresses"].begin(), old["addresses"].end(),
                    address) != old["addresses"].end())
        return nullptr;
      hint(p["id"], address, p["port"], p["seq"]);
    } catch (...) {
    }
    return nullptr;
  }
  void start() {
    transport = std::make_unique<MeshTransport>(
        config, [this](auto &m, auto &a, bool request) {
          return receive(m, a, request);
        });
    {
      std::lock_guard lock(mutex);
      port = transport->port;
      load = sampler.sample();
    }
    worker = std::thread([this] {
      while (!closed) {
        try {
          tick();
        } catch (const std::exception &e) {
          std::lock_guard lock(mutex);
          current["error"] = e.what();
        }
        std::unique_lock lock(mutex);
        wake.wait_for(
            lock, std::chrono::milliseconds(config["heartbeatMs"].get<int>()),
            [this] { return closed.load(); });
      }
    });
  }
  void probe(Json h) {
    auto who = h["id"].get<std::string>();
    double start = mesh_now();
    Json member;
    std::string address;
    try {
      std::vector<std::string> addresses{h["address"].get<std::string>()};
      for (auto &a : h["addresses"])
        if (a != h["address"])
          addresses.push_back(a.get<std::string>());
      for (auto &a : addresses) {
        if (closed)
          return;
        try {
          auto challenge = uuid();
          Json message;
          {
            std::lock_guard lock(mutex);
            message = envelope({{"kind", "probe"},
                                {"challenge", challenge},
                                {"member", advertisement()}});
          }
          auto p = mesh_verify(
              mesh_probe(a, h["port"], message, config["probeTimeoutMs"]),
              config);
          if (p.is_null() || p.value("kind", "") != "reply" ||
              p.at("challenge") != challenge ||
              !mesh_valid_member(p.at("member")) || p["member"]["id"] != who)
            continue;
          {
            std::lock_guard lock(mutex);
            if (peers.contains(who) && p["member"]["seq"] <= peers[who]["seq"])
              continue;
          }
          member = p["member"];
          address = a;
          break;
        } catch (...) {
        }
      }
      if (member.is_null())
        throw Error("MESH_CONTROL", "No reachable peer interface");
      bool failed = !member["broker"].is_null() &&
                    !mesh_reachable(address, member["broker"]["port"],
                                    config["probeTimeoutMs"]);
      std::lock_guard lock(mutex);
      if (closed)
        return;
      auto sample = observations.value(who, Json());
      double rtt = std::clamp(mesh_now() - start, 0., 60000.);
      observations[who] = {
          {"rtt", sample.is_null()
                      ? rtt
                      : sample["rtt"].get<double>() * .7 + rtt * .3},
          {"loss", sample.is_null() ? 0. : sample["loss"].get<double>() * .7}};
      if (hints.contains(who)) {
        hints[who]["address"] = address;
        hints[who]["seen"] = mesh_now();
      }
      member["address"] = address;
      member["brokerFailed"] = failed;
      member["lastSeen"] = mesh_now();
      member["unavailableUntil"] =
          mesh_now() + member.value("retryAfterMs", 0.);
      peers[who] = member;
    } catch (...) {
      std::lock_guard lock(mutex);
      if (closed)
        return;
      auto sample = observations.value(who, Json::object());
      observations[who] = {
          {"rtt", sample.value("rtt", config["probeTimeoutMs"].get<double>())},
          {"loss", sample.value("loss", 0.) * .7 + .3}};
    }
  }
  void tick() {
    Json announcement;
    std::vector<Json> work;
    {
      std::lock_guard lock(mutex);
      load = sampler.sample();
      auto now = mesh_now();
      for (auto it = hints.begin(); it != hints.end();) {
        if (now - it.value()["seen"].get<double>() >
            config["expiryMs"].get<int>()) {
          observations.erase(it.key());
          it = hints.erase(it);
        } else {
          work.push_back(it.value());
          ++it;
        }
      }
      for (auto it = peers.begin(); it != peers.end();)
        if (now - it.value()["lastSeen"].get<double>() >
            config["expiryMs"].get<int>())
          it = peers.erase(it);
        else
          ++it;
      announcement = envelope(
          {{"kind", "hint"}, {"id", id}, {"port", port}, {"seq", ++seq}});
    }
    transport->announce(announcement);
    std::vector<std::future<void>> requests;
    for (auto &h : work)
      requests.push_back(
          std::async(std::launch::async, [this, h] { probe(h); }));
    for (auto &f : requests)
      f.get();
    if (closed)
      return;
    if (!config["upstreams"].empty() && mesh_now() >= next_uplink) {
      next_uplink =
          mesh_now() + std::max(5000, config["heartbeatMs"].get<int>() * 3);
      auto u = mesh_uplink(config["upstreams"], config["probeTimeoutMs"]);
      std::lock_guard lock(mutex);
      uplink = u;
    }
    std::shared_ptr<ManagedBroker> local;
    {
      std::lock_guard lock(mutex);
      local = broker;
    }
    if (local) {
      Json connected = config["upstreams"].empty()
                           ? Json()
                           : Json(local->upstream_connected());
      bool alive =
          mesh_reachable("127.0.0.1", local->port, config["probeTimeoutMs"]);
      {
        std::lock_guard lock(mutex);
        upstream = connected;
        if (!alive) {
          broker.reset();
          retry = mesh_now() + config["retryMs"].get<int>();
          broker_error = "Managed LAN broker stopped responding";
        }
      }
      if (!alive)
        local->close();
    }
    bool launch = false;
    std::shared_ptr<ManagedBroker> retire;
    {
      std::lock_guard lock(mutex);
      if (closed)
        return;
      auto self = advertisement();
      self["address"] = "127.0.0.1";
      self["unavailableUntil"] = retry;
      std::vector<Json> members{self};
      for (auto &m : peers)
        members.push_back(m);
      auto decision = election.evaluate(members, mesh_now());
      vote = decision["vote"];
      Json elected, selected;
      std::vector<Json> reachable;
      for (auto &m : members) {
        if (m["id"] == decision["winner"])
          elected = m;
        if (!m["broker"].is_null() && !m.value("brokerFailed", false))
          reachable.push_back(m);
      }
      std::sort(reachable.begin(), reachable.end(),
                [](auto &a, auto &b) { return a["id"] < b["id"]; });
      if (!elected.is_null() && !elected["broker"].is_null() &&
          !elected.value("brokerFailed", false))
        selected = elected;
      else if (!reachable.empty())
        selected = reachable.front();
      leader = nullptr;
      if (!selected.is_null()) {
        auto a = selected["address"].get<std::string>();
        leader = {
            {"url", "nats://" + a + ":" +
                        std::to_string(selected["broker"]["port"].get<int>())},
            {"upstreamConnected", selected["broker"]["upstreamConnected"]}};
        if (selected["id"] != id)
          broker_error.clear();
      }
      bool settled = mesh_now() - started >= config["settleMs"].get<int>();
      launch =
          settled && decision["winner"] == id && !broker && mesh_now() >= retry;
      if (broker && !selected.is_null() && selected["id"] != id &&
          decision["winner"] != id) {
        if (!drain)
          drain = mesh_now();
        if (mesh_now() - drain >= config["drainMs"].get<int>()) {
          retire = std::move(broker);
          drain = 0;
        }
      } else
        drain = 0;
      std::string role = broker                  ? "leader"
                         : !selected.is_null()   ? "follower"
                         : !broker_error.empty() ? "error"
                         : settled               ? "candidate"
                                                 : "discovering";
      current = {
          {"role", role},
          {"leaderId", selected.is_null() ? Json() : selected["id"]},
          {"members", members.size()},
          {"reason", role == "error"
                         ? "Managed LAN broker unavailable; retrying"
                     : drain               ? "Handing off to elected LAN node"
                     : !selected.is_null() ? "Using elected LAN node"
                     : launch              ? "Starting elected LAN node"
                                           : "Collecting LAN member votes"},
          {"upstreamConnected", selected.is_null()
                                    ? Json()
                                    : selected["broker"]["upstreamConnected"]}};
      if (!broker_error.empty())
        current["error"] = broker_error;
    }
    if (retire)
      retire->close();
    if (launch && !closed) {
      try {
        auto b = start_managed_broker(config, stop.get_token());
        if (closed) {
          b->close();
          return;
        }
        Json connected = config["upstreams"].empty()
                             ? Json()
                             : Json(b->upstream_connected());
        std::lock_guard lock(mutex);
        broker = b;
        upstream = connected;
        retry = 0;
        broker_error.clear();
      } catch (const std::exception &e) {
        std::lock_guard lock(mutex);
        retry = mesh_now() + config["retryMs"].get<int>();
        broker_error = e.what();
        current["role"] = "error";
        current["reason"] = "Managed LAN broker startup failed";
        current["error"] = broker_error;
      }
    }
  }
  void close() {
    if (closed.exchange(true))
      return;
    stop.request_stop();
    wake.notify_all();
    if (worker.joinable())
      worker.join();
    if (transport)
      transport->close();
    std::shared_ptr<ManagedBroker> local;
    {
      std::lock_guard lock(mutex);
      local = std::move(broker);
    }
    if (local)
      local->close();
  }
};
MeshHandle::MeshHandle(std::shared_ptr<MeshManager> m)
    : manager_(std::move(m)) {}
MeshHandle::~MeshHandle() { close(); }
Json MeshHandle::status() const {
  auto m = std::atomic_load(&manager_);
  if (!m)
    return {{"role", "closed"},
            {"leaderId", nullptr},
            {"members", 0},
            {"reason", "Closed"},
            {"upstreamConnected", nullptr}};
  std::lock_guard lock(m->mutex);
  return m->current;
}
Json MeshHandle::leader() const {
  auto m = std::atomic_load(&manager_);
  if (!m)
    return nullptr;
  std::lock_guard lock(m->mutex);
  return m->leader;
}
void MeshHandle::close() {
  std::atomic_store(&manager_, std::shared_ptr<MeshManager>());
}
std::shared_ptr<MeshHandle> acquire_mesh(const Json &options) {
  static std::mutex cache_mutex;
  static std::map<std::string, std::weak_ptr<MeshManager>> cache;
  auto config = mesh_config(options);
  auto key = config["cacheKey"].get<std::string>();
  std::lock_guard lock(cache_mutex);
  for (auto it = cache.begin(); it != cache.end();)
    if (it->second.expired())
      it = cache.erase(it);
    else
      ++it;
  auto m = cache[key].lock();
  if (!m) {
    m = std::make_shared<MeshManager>(config);
    m->start();
    cache[key] = m;
  }
  return std::make_shared<MeshHandle>(m);
}
} // namespace kinopio::detail
