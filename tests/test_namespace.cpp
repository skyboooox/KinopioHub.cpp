#include "state.hpp"
#include <cassert>
#include <fstream>
#include <regex>
#include <type_traits>
using namespace kinopio;
using namespace kinopio::detail;
static_assert(!std::is_constructible_v<Hub, Json>);
static_assert(std::is_same_v<decltype(std::declval<Hub>().namespaceName()), const std::string &>);
int main() {
  Json vectors; std::ifstream(KINOPIO_NAME_FIXTURE) >> vectors;
  assert(PROTOCOL == vectors["protocol"]);
  for (auto &row : vectors["valid"]) assert(token(row["name"]) == row["hex"].get<std::string>());
  auto rejects = [](auto action, const std::string &code) {
    bool rejected = false;
    try { action(); } catch (const Error &e) { rejected = e.code == code; }
    assert(rejected);
  };
  for (auto &name : vectors["invalid"]) rejects([&] { token(name); }, "INVALID_NAME");
  for (auto &row : vectors["invalidUtf8Hex"]) {
    auto hex = row.get<std::string>(); std::string bytes;
    for (size_t i = 0; i < hex.size(); i += 2) bytes += char(std::stoi(hex.substr(i, 2), nullptr, 16));
    rejects([&] { token(bytes); }, "INVALID_NAME");
  }
  assert(prefix(vectors["subject"]["namespace"]) == vectors["controlBase"].get<std::string>());
  assert(token(vectors["subject"]["namespace"]) + "." + token(vectors["subject"]["name"]) == vectors["subject"]["value"].get<std::string>());
  Json offline = {{"mesh", false}, {"servers", Json::array()}};
  Hub a(std::nullopt, offline), b(std::nullopt, offline);
  assert(std::regex_match(a.namespaceName(), std::regex("[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")));
  assert(a.namespaceName() != b.namespaceName()); assert(a.namespaceName() != a.status()["instanceId"].get<std::string>());
  assert(a.status()["namespace"] == a.namespaceName()); assert(!a.status().contains("name"));
  auto one = a.var("battery"), two = a.var("battery"); one.set(42); assert(two.value() == Json(42));
  assert(!b.var("battery").value());
  rejects([&] { Hub invalid("", offline); }, "INVALID_NAME");
  for (auto key : {"namespace", "name"}) { auto invalid = offline; invalid[key] = "old"; rejects([&] { Hub bad("demo", invalid); }, "INVALID_OPTIONS"); }
  auto state = std::make_shared<State>("a.*.>", offline);
  assert(state->namespace_name != state->writer);
  auto record = Json{{"name", "value.*"}, {"version", {{"counter", "1"}, {"writer", "peer"}}}, {"value", 7}};
  auto data = token(state->namespace_name) + "." + token(record["name"]);
  auto send = [&](const std::string &subject, const Json &body, const std::string &reply = "") { state->consume(Message{subject, reply, json_stringify(body)}); };
  rejects([&] { send(token(state->namespace_name) + ".wrong", record); }, "INVALID_RECORD");
  auto old = record; old["scope"] = "old"; rejects([&] { send(data, old); }, "INVALID_RECORD");
  assert(state->records.empty()); send(data, record); assert(state->value(token(record["name"])) == Json(7));
  send(state->base + ".sync", {{"instanceId", "rogue"}}, state->base + ".inbox.trap.extra"); assert(state->requests.empty());
  send(state->base + ".sync", {{"instanceId", "rogue"}}, state->base + ".inbox.valid"); assert(state->requests.size() == 1);
  auto report = Json{{"interval", 1000}, {"status", {{"instanceId", "rogue"}, {"namespace", "other"}}}};
  rejects([&] { send(state->base + ".health.rogue", report); }, "INVALID_REPORT"); assert(state->reports.empty());
  report["status"]["namespace"] = state->namespace_name; send(state->base + ".health.rogue", report); assert(state->reports.size() == 1);
  state->sync_until = monotonic() + 1000;
  rejects([&] { send(state->base + ".inbox.other", record); }, "INVALID_RECORD");
  rejects([&] { send(state->base + ".inbox." + state->instance, old); }, "INVALID_RECORD");
}
