#include "mesh_internal.hpp"
#include "protocol.hpp"
#include <cassert>
#include <iostream>
using namespace kinopio;
using namespace kinopio::detail;
static Json member(std::string id, std::string host) {
  return {{"id", id},
          {"hostId", host},
          {"port", 1234},
          {"seq", 1},
          {"vote", nullptr},
          {"load", {{"cpu", 0}, {"memory", 0}}},
          {"uplink", {{"reachable", nullptr}, {"rtt", nullptr}}},
          {"observations", Json::object()},
          {"broker", nullptr},
          {"retryAfterMs", 0}};
}
int main() {
  auto c = mesh_config(Json::object());
  assert(c["domain"] ==
         "69832bf6b8fce738fc7ac919469bd16a58d6bad519f951cd48b6262cf8388421");
  assert(c["key"] ==
         "f193b2cfd976cd7f9749989dbe55d50a3f5ea6bf6f5d8e0dac5c070978e034ca");
  assert(mesh_config({{"namespace", "other"}})["domain"] == c["domain"]);
  assert(mesh_config({{"token", "secret"}})["domain"] != c["domain"]);
  assert(mesh_config({{"mesh", {{"heartbeatMs", 500}}}})["domain"] ==
         c["domain"]);
  assert(mesh_config({{"mesh", {{"heartbeatMs", 500}}}})["cacheKey"] !=
         c["cacheKey"]);
  auto fixture = Json::parse(
      R"({"protocol":4,"domain":"69832bf6b8fce738fc7ac919469bd16a58d6bad519f951cd48b6262cf8388421","kind":"fixture","load":0.000001,"value":1e21,"negative":0})");
  auto signed_message = mesh_sign(fixture, c["key"]);
  assert(signed_message["signature"] ==
         "77e9270d9c5c6120e84b89be1106303d7357fd3059b5c1da46494ad6f627b9a0");
  assert(mesh_verify(signed_message, c) == fixture);
  signed_message["payload"]["kind"] = "tampered";
  assert(mesh_verify(signed_message, c).is_null());
  auto a = member("a", "host"), b = member("b", "host");
  assert(mesh_valid_member(a));
  b["observations"]["__proto__"] = {{"rtt", 0}, {"loss", 0}};
  assert(!mesh_valid_member(b));
  b = member("b", "host");
  MeshElection election("a", 0);
  auto decision = election.evaluate({b, a}, 0);
  assert(decision["winner"] == "a");
  assert(decision["votes"]["a"] == 1);
  b["hostId"] = "other";
  a["broker"] = {
      {"port", 4222}, {"wsPort", 8080}, {"upstreamConnected", nullptr}};
  b["broker"] = a["broker"];
  a["vote"] = "a";
  b["vote"] = "b";
  assert(election.evaluate({b, a}, 1)["winner"] == "a");
  a["brokerFailed"] = true;
  a["broker"] = nullptr;
  b["broker"] = nullptr;
  b["hostId"] = "host";
  a["vote"] = nullptr;
  b["vote"] = nullptr;
  assert(election.evaluate({a, b}, 2)["winner"] == "b");
  // Better load must survive both the minimum term and three improvement
  // rounds.
  auto x = member("a", "h1"), y = member("b", "h2"), z = member("c", "h3");
  x["broker"] = {
      {"port", 4222}, {"wsPort", 8080}, {"upstreamConnected", nullptr}};
  x["load"] = {{"cpu", 1}, {"memory", 1}};
  for (auto *m : {&x, &y, &z}) {
    (*m)["vote"] = "a";
    for (auto name : {"a", "b", "c"})
      (*m)["observations"][name] = {{"rtt", 0}, {"loss", 0}};
  }
  MeshElection delayed("b", 1000);
  assert(delayed.evaluate({x, y, z}, 0)["vote"] == "a");
  assert(delayed.evaluate({x, y, z}, 999)["vote"] == "a");
  assert(delayed.evaluate({x, y, z}, 1000)["vote"] == "a");
  assert(delayed.evaluate({x, y, z}, 1001)["vote"] == "a");
  assert(delayed.evaluate({x, y, z}, 1002)["vote"] == "b");
  bool failed = false;
  try {
    mesh_config({{"user", "one"}});
  } catch (const Error &) {
    failed = true;
  }
  assert(failed);
  assert(mesh_host_id().size() == 32);
  auto transport_config = c;
  transport_config["discoveryPort"] = 49181;
  MeshTransport server(
      transport_config, [&](const Json &m, const std::string &, bool request) {
        return request ? mesh_sign(mesh_verify(m, c), c["key"]) : Json();
      });
  auto response =
      mesh_probe("127.0.0.1", server.port, mesh_sign(fixture, c["key"]), 750);
  assert(mesh_verify(response, c) == fixture);
  server.close();
  std::cout
      << "mesh protocol, election, host identity and HTTP checks passed\n";
}
