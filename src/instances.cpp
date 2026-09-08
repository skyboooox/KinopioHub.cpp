#include "state.hpp"
namespace kinopio::detail {
Json State::instances() const {
  std::lock_guard l(mutex);
  Json rows = Json::array();
  for (auto &r : reports) {
    auto row = r["status"];
    bool fresh =
        connection == "connected" && monotonic() - r["seen"].get<long long>() <
                                         r["interval"].get<long long>() * 3;
    row["lastSeen"] = r["lastSeen"];
    row["fresh"] = fresh;
    row["online"] = connection != "connected" ? "unknown"
                    : fresh                   ? "online"
                                              : "offline";
    rows.push_back(row);
  }
  return rows;
}
void State::report() {
  std::shared_ptr<Transport> t;
  {
    std::lock_guard l(mutex);
    if (closed || connection != "connected")
      return;
    t = transport;
  }
  publish(t, base + ".health." + instance,
          {{"status", status()}, {"interval", option("healthInterval")}});
}
void State::consume(const Message &m) {
  if (m.data.size() > 1048576)
    throw Error("MESSAGE_TOO_LARGE", "Protocol message too large");
  auto v = Json::parse(m.data);
  {
    std::lock_guard l(mutex);
    received++;
    received_bytes += m.data.size();
  }
  if (m.subject == base + ".sync") {
    if (!v.is_object() || !v.contains("instanceId") ||
        !v["instanceId"].is_string() || v["instanceId"] == instance ||
        m.reply.rfind(base + ".inbox.", 0) != 0)
      return;
    Json snapshot;
    std::shared_ptr<Transport> t;
    {
      std::lock_guard l(mutex);
      auto id = v["instanceId"].get<std::string>();
      if (monotonic() - requests[id] < option("peerTimeout"))
        return;
      if (requests.size() > size_t(option("maxInstances")))
        requests.erase(requests.begin());
      requests[id] = monotonic();
      snapshot = records;
      t = transport;
    }
    if (t) {
      for (auto &r : snapshot)
        publish(t, m.reply, r);
      report();
    }
  } else if (m.subject.rfind(base + ".health.", 0) == 0) {
    auto id = m.subject.substr((base + ".health.").size());
    if (!v.contains("interval") || !v["interval"].is_number_integer() ||
        v["interval"].get<long long>() < 1 ||
        v["interval"].get<long long>() > 2147483647)
      throw Error("INVALID_REPORT", "Invalid interval");
    auto s = status_of(v.at("status"), id);
    {
      std::lock_guard l(mutex);
      if (!reports.contains(id) &&
          reports.size() >= size_t(option("maxInstances")))
        reports.erase(reports.begin());
      reports[id] = {{"status", s},
                     {"seen", monotonic()},
                     {"lastSeen", timestamp()},
                     {"interval", v["interval"]}};
    }
  } else {
    if (m.subject.rfind(base + ".inbox.", 0) == 0) {
      std::lock_guard l(mutex);
      if (monotonic() > sync_until)
        return;
    }
    commit(record_of(v), false);
  }
  notify(m.subject.rfind(base + ".health.", 0) == 0 ? ""
         : v.contains("scope") && v.contains("name")
             ? token(v["scope"]) + "." + token(v["name"])
             : "");
}
} // namespace kinopio::detail
namespace kinopio {
Instances::Instances(std::shared_ptr<detail::State> s) : state_(std::move(s)) {}
Json Instances::list() const { return state_->instances(); }
Stop Instances::watch(std::function<void(Json)> cb) const {
  auto s = state_;
  return s->watch([s, cb] { cb(s->instances()); });
}
} // namespace kinopio
