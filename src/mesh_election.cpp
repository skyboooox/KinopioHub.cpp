#include "mesh_internal.hpp"
#include <algorithm>
#include <map>
namespace kinopio::detail {
static std::string id(const Json &m) { return m.at("id").get<std::string>(); }
static std::vector<Json> hosts(std::vector<Json> members) {
  std::sort(members.begin(), members.end(),
            [](auto &a, auto &b) { return id(a) < id(b); });
  std::set<std::string> seen;
  std::vector<Json> out;
  for (auto &m : members)
    if (seen.insert(m.at("hostId")).second)
      out.push_back(m);
  return out;
}
Json MeshElection::evaluate(std::vector<Json> members, double now) {
  auto delegates = hosts(members);
  std::map<std::string, double> scores;
  std::map<std::string, Json> byid;
  for (auto &c : members) {
    byid[id(c)] = c;
    double latency = 0, loss = 0;
    for (auto &v : delegates) {
      if (id(v) == id(c))
        continue;
      auto observations = v.value("observations", Json::object());
      if (observations.contains(id(c))) {
        auto s = observations[id(c)];
        latency += std::clamp(s.at("rtt").template get<double>() / 100, 0., 1.);
        loss += std::clamp(s.at("loss").template get<double>(), 0., 1.);
      } else {
        latency += 1;
        loss += 1;
      }
    }
    auto u = c.value("uplink", Json::object()),
         l = c.value("load", Json::object());
    double uplink = 0;
    if (u.value("reachable", Json()) == false)
      uplink = .3;
    else if (u.value("reachable", Json()) == true)
      uplink = std::min(1., u.value("rtt", Json()).is_number()
                                ? u["rtt"].get<double>() / 150
                                : 0.) *
               .1;
    auto count = std::max<size_t>(1, delegates.size());
    scores[id(c)] = uplink + loss / count * .5 + latency / count * .3 +
                    std::clamp(l.value("cpu", 0.), 0., 1.) * .12 +
                    std::clamp(l.value("memory", 0.), 0., 1.) * .08;
  }
  auto coverage = [&](const Json &m) {
    int count = 0;
    for (auto &v : delegates) {
      auto o = v.value("observations", Json::object());
      if (id(v) == id(m) ||
          (o.contains(id(m)) && o[id(m)].value("loss", 1.) < .5))
        ++count;
    }
    return count;
  };
  auto uplink = [](const Json &m) {
    auto b = m.value("broker", Json());
    auto u = m.value("uplink", Json::object());
    return (b.is_object() && b.value("upstreamConnected", Json()) == true) ||
           u.value("reachable", Json()) == true;
  };
  std::vector<Json> eligible, leaders;
  for (auto &m : members) {
    if (!m.value("brokerFailed", false) &&
        m.value("unavailableUntil", 0.) <= now)
      eligible.push_back(m);
    if (!m.at("broker").is_null() && !m.value("brokerFailed", false))
      leaders.push_back(m);
  }
  eligible = hosts(eligible);
  std::sort(eligible.begin(), eligible.end(), [&](auto &a, auto &b) {
    if (coverage(a) != coverage(b))
      return coverage(a) > coverage(b);
    if (uplink(a) != uplink(b))
      return uplink(a) > uplink(b);
    if (scores[id(a)] != scores[id(b)])
      return scores[id(a)] < scores[id(b)];
    return id(a) < id(b);
  });
  std::sort(leaders.begin(), leaders.end(),
            [](auto &a, auto &b) { return id(a) < id(b); });
  std::string incumbent = leaders.empty() ? "" : id(leaders.front()),
              best = eligible.empty() ? "" : id(eligible.front());
  if (incumbent_ != incumbent) {
    incumbent_ = incumbent;
    since_ = now;
    challenger_.clear();
    rounds_ = 0;
  }
  std::string vote = incumbent.empty() ? best : incumbent;
  if (!incumbent.empty() && !best.empty() && incumbent != best &&
      now - since_ >= minimum_ &&
      (coverage(byid[best]) > coverage(byid[incumbent]) ||
       scores[incumbent] - scores[best] >= .08)) {
    rounds_ = challenger_ == best ? rounds_ + 1 : 1;
    challenger_ = best;
    if (rounds_ >= 3)
      vote = best;
  } else {
    challenger_.clear();
    rounds_ = 0;
  }
  std::set<std::string> allowed;
  for (auto &m : eligible)
    allowed.insert(id(m));
  for (auto &m : leaders)
    allowed.insert(id(m));
  std::map<std::string, int> votes;
  for (auto &m : delegates) {
    auto choice = id(m) == id_ ? vote
                  : m.value("vote", Json()).is_string()
                      ? m["vote"].get<std::string>()
                      : "";
    if (allowed.count(choice))
      ++votes[choice];
  }
  std::string top;
  for (auto &[key, n] : votes)
    if (top.empty() || n > votes[top])
      top = key;
  auto winner = !top.empty() && votes[top] > delegates.size() / 2. ? top
                : !incumbent.empty()                               ? incumbent
                : !top.empty()                                     ? top
                                                                   : best;
  return {{"vote", vote.empty() ? Json() : Json(vote)},
          {"winner", winner.empty() ? Json() : Json(winner)},
          {"votes", votes}};
}
} // namespace kinopio::detail
