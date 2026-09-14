#include "state.hpp"
#include <algorithm>
#include <future>
namespace kinopio::detail {
void State::publish(const std::shared_ptr<Transport> &t,
                    const std::string &subject, const Json &v,
                    const std::string &reply) {
  auto data = json_stringify(v);
  if (data.size() > size_t(t->max_payload()))
    throw Error("MESSAGE_TOO_LARGE", "Broker payload limit exceeded");
  t->publish(subject, data, reply);
  std::lock_guard l(mutex);
  sent++;
  sent_bytes += data.size();
}
void State::flush(int ms, bool all) {
  const auto deadline = monotonic() + ms;
  std::unique_lock serial(io, std::defer_lock);
  if (!serial.try_lock_for(std::chrono::milliseconds(ms))) throw Error("TIMEOUT", "Flush lock deadline exceeded");
  std::shared_ptr<Transport> t;
  Json snapshot = Json::object();
  {
    // Include state writes already accepted before drain selected its snapshot.
    std::lock_guard accepted_writes(writes);
    std::lock_guard l(mutex);
    open();
    t = transport;
    if (!t || connection != "connected")
      throw Error("DISCONNECTED", "No active connection");
    if (all)
      snapshot = records;
    else
      for (auto i = pending.begin(); i != pending.end(); ++i)
        snapshot[i.key()] = records[i.key()];
  }
  for (auto i = snapshot.begin(); i != snapshot.end(); ++i)
    publish(t, token(namespace_name) + "." + i.key(), i.value());
  const auto remaining = deadline - monotonic();
  if (remaining <= 0) throw Error("TIMEOUT", "Flush deadline exceeded");
  t->flush(static_cast<int>(remaining));
  {
    std::lock_guard l(mutex);
    open();
    if (t != transport)
      throw Error("DISCONNECTED", "Connection changed");
    for (auto i = snapshot.begin(); i != snapshot.end(); ++i)
      if (pending.contains(i.key()) &&
          compare_versions(pending[i.key()], i.value()["version"]) == 0)
        pending.erase(i.key());
  }
}
void State::connect_cycle() {
  struct Candidate {
    std::string url;
    std::shared_ptr<Transport> t;
    double rtt;
  };
  std::vector<std::string> urls;
  std::string preferred;
  std::shared_ptr<Transport> active;
  std::string active_url;
  Json leader;
  auto servers = options.value("servers", Json::array());
  if (servers.is_string())
    servers = Json::array({servers});
  if (!servers.is_array())
    throw Error("INVALID_OPTIONS", "servers must be URLs");
  {
    std::lock_guard l(mutex);
    if (closed || draining)
      return;
    active = transport;
    active_url = url;
    if (mesh)
      leader = mesh->leader();
    if (leader.is_object() && leader.contains("url")) {
      std::string elected = leader["url"];
      if ((leader.value("upstreamConnected", Json()) == true))
        trusted = elected;
      if (servers.empty() ||
          (leader.value("upstreamConnected", Json()) == true) ||
          trusted == elected)
        preferred = elected;
    }
  }
  if (!preferred.empty())
    urls.push_back(preferred);
  if (!active_url.empty() && active_url != preferred)
    urls.push_back(active_url);
  for (auto &s : servers) {
    auto u = s.get<std::string>();
    if (std::find(urls.begin(), urls.end(), u) == urls.end() &&
        urls.size() < 32)
      urls.push_back(u);
  }
  if (urls.empty() && options.value("mesh", Json()) == false &&
      !options.contains("servers"))
    urls.push_back("nats://127.0.0.1:4222");
  std::vector<Candidate> candidates;
  for (size_t offset = 0; offset < urls.size(); offset += 4) {
    std::vector<std::future<std::optional<Candidate>>> futures;
    for (size_t j = offset; j < std::min(offset + 4, urls.size()); j++)
      futures.push_back(std::async(
          std::launch::async, [&, u = urls[j]]() -> std::optional<Candidate> {
            auto t = u == active_url && active ? active
                                               : std::make_shared<Transport>();
            try {
              if (t != active)
                t->connect(u, options, option("timeout"));
              auto before = std::chrono::steady_clock::now();
              t->flush(option("timeout"));
              return Candidate{u, t,
                               std::chrono::duration<double, std::milli>(
                                   std::chrono::steady_clock::now() - before)
                                   .count()};
            } catch (...) {
              if (t != active)
                t->close();
              return {};
            }
          }));
    for (auto &f : futures)
      if (auto c = f.get())
        candidates.push_back(*c);
  }
  std::sort(candidates.begin(), candidates.end(),
            [](auto &a, auto &b) { return a.rtt < b.rtt; });
  auto current = std::find_if(candidates.begin(), candidates.end(),
                              [&](auto &c) { return c.t == active; });
  auto best = std::find_if(candidates.begin(), candidates.end(),
                           [&](auto &c) { return c.url == preferred; });
  if (best == candidates.end())
    best = candidates.begin();
  if (best == candidates.end()) {
    messaging->retire(0);
    if (active)
      active->close();
    {
      std::lock_guard l(mutex);
      transport.reset();
      url.clear();
      connection = "offline";
    }
    notify();
    return;
  }
  bool activate = current == candidates.end();
  if (!activate && best->t != active) {
    auto selection = options.value("selection", Json::object());
    bool elected = best->url == preferred;
    bool worthwhile =
        monotonic() - last_switch >= selection.value("cooldownMs", 30000.0) &&
        current->rtt - best->rtt >=
            std::max(selection.value("improvementMs", 10.0),
                     current->rtt * selection.value("improvementRatio", 0.2));
    activate = elected || (worthwhile && better == best->url);
    better = worthwhile ? best->url : "";
  }
  if (activate) {
    auto candidate = best->t;
    try {
      candidate->subscribe(token(namespace_name) + ".*");
      candidate->subscribe(base + ".sync");
      candidate->subscribe(base + ".health.*");
      auto inbox = base + ".inbox." + instance;
      candidate->subscribe(inbox);
      candidate->flush(option("timeout"));
      Json snapshot;
      {
        std::lock_guard l(mutex);
        open();
        snapshot = records;
      }
      for (auto i = snapshot.begin(); i != snapshot.end(); ++i)
        publish(candidate, token(namespace_name) + "." + i.key(), i.value());
      candidate->flush(option("timeout"));
      { std::lock_guard l(mutex); open(); if (draining) throw Error("DRAINING", "Hub is draining"); }
      messaging->retire(active && active->connected() ? 5000 : 0);
      if (active) active->close();
      messaging->activate(candidate);
      {
        std::lock_guard serial(io);
        std::lock_guard l(mutex);
        open();
        if (draining) throw Error("DRAINING", "Hub is draining");
        transport = candidate;
        url = best->url;
        rtt = best->rtt;
        connection = "connected";
        reason = best->url == preferred ? "elected-lan-node"
                 : active               ? "lower-latency"
                                        : "available-server";
        last_switch = monotonic();
        if (ever)
          reconnects++;
        ever = true;
        current_error = nullptr;
        sync_until = monotonic() + option("peerTimeout");
        for (auto i = snapshot.begin(); i != snapshot.end(); ++i)
          if (pending.contains(i.key()) &&
              compare_versions(pending[i.key()], i.value()["version"]) == 0)
            pending.erase(i.key());
      }
      if (active)
        active->close();
      publish(candidate, base + ".sync", {{"instanceId", instance}}, inbox);
      notify();
      report();
    } catch (const std::exception &e) {
      candidate->close();
      error(e);
    }
  } else if (current != candidates.end()) {
    std::lock_guard l(mutex);
    rtt = (rtt * 2 + current->rtt) / 3;
  }
  std::shared_ptr<Transport> retained;
  {
    std::lock_guard l(mutex);
    retained = transport;
  }
  for (auto &c : candidates)
    if (c.t != retained)
      c.t->close();
}
void State::run() {
  try {
    if (options.value("mesh", Json()) != false) {
      auto acquired = acquire_mesh(options);
      std::lock_guard l(mutex);
      mesh = std::move(acquired);
    }
  } catch (const std::exception &e) {
    error(e);
  }
  long long next_connect = 0, next_report = 0, next_sync = 0;
  while (true) {
    bool became_known = false;
    std::shared_ptr<Transport> t;
    {
      std::lock_guard l(mutex);
      if (closed)
        break;
      t = transport;
      if (!discovered && monotonic() - started >= option("peerTimeout")) {
        discovered = true;
        became_known = true;
      }
    }
    if (became_known)
      notify();
    try {
      auto now = monotonic();
      if (t && !t->connected()) {
        messaging->retire(0);
        std::lock_guard l(mutex);
        transport.reset();
        connection = "offline";
        next_connect = 0;
        t.reset();
      }
      if (now >= next_connect) {
        connect_cycle();
        next_connect = now + (t ? option("probeInterval") : 1000);
        std::lock_guard l(mutex);
        t = transport;
      }
      if (t) {
        while (auto m = t->next(0)) {
          try {
            consume(*m);
          } catch (const std::exception &e) {
            error(e);
          }
          std::lock_guard l(mutex);
          if (closed)
            break;
        }
        bool dirty;
        {
          std::lock_guard l(mutex);
          dirty = !pending.empty();
        }
        if (dirty) {
          flush(option("timeout"), false);
          notify();
        }
        if (now >= next_report) {
          report();
          next_report = now + option("healthInterval");
        }
        if (now >= next_sync) {
          {
            std::lock_guard l(mutex);
            sync_until = monotonic() + option("peerTimeout");
          }
          publish(t, base + ".sync", {{"instanceId", instance}},
                  base + ".inbox." + instance);
          next_sync = now + option("probeInterval");
        }
      }
    } catch (const std::exception &e) {
      error(e);
    }
    std::unique_lock l(mutex);
    cv.wait_for(l, std::chrono::milliseconds(25), [&] { return closed; });
  }
  if (mesh)
    mesh->close();
}
} // namespace kinopio::detail
