#include "protocol.hpp"
#include <cassert>
#include <limits>
using namespace kinopio;
using namespace kinopio::detail;
int main() {
  assert(json_stringify(Json(1000000000000000100.0)) == "1000000000000000100");
  assert(json_stringify(Json(-52273925768906240000.0)) ==
         "-52273925768906240000");
  assert(token("电量") == "e794b5e9878f");
  assert(json_stringify(Json(1e-7)) == "1e-7");
  assert(json_stringify(Json(1e20)) == "100000000000000000000");
  assert(json_stringify(Json(-0.0)) == "0");
  assert(json_stringify(
             valid_value(Json::parse("{\"b\":1,\"2\":2,\"a\":3,\"1\":4}"))) ==
         "{\"1\":4,\"2\":2,\"a\":3,\"b\":1}");
  assert(increment("999") == "1000");
  bool failed = false;
  try {
    valid_value(Json(9007199254740992ULL));
  } catch (const Error &) {
    failed = true;
  }
  assert(failed);

  auto rejects = [](auto action) {
    bool failed = false;
    try {
      action();
    } catch (...) {
      failed = true;
    }
    assert(failed);
  };
  rejects([] { token(std::string("\xf8\x90\x80\x80", 4)); });
  rejects([] { token(std::string("\xc0\x80", 2)); });
  rejects([] { token(std::string(129, 'a')); });
  rejects([] { token("bad\nname"); });
  assert(token(std::string(128, 'a')).size() == 256);
  assert(json_stringify(valid_value(Json::parse(R"({"":1,"𐀀":2})"))) ==
         R"({"𐀀":2,"":1})");
  Json highest = {{"counter", std::string(40, '9')}, {"writer", "writer"}};
  assert(version_of(highest) == highest);
  rejects([&] {
    version_of(
        {{"counter", increment(std::string(40, '9'))}, {"writer", "writer"}});
  });
  rejects([] { version_of({{"counter", "01"}, {"writer", "writer"}}); });
  assert(compare_versions({{"counter", "10"}, {"writer", "a"}},
                          {{"counter", "9"}, {"writer", "z"}}) > 0);
  assert(compare_versions({{"counter", "1"}, {"writer", "a"}},
                          {{"counter", "1"}, {"writer", "z"}}) < 0);
  rejects([] { valid_value(Json(std::numeric_limits<double>::quiet_NaN())); });
  rejects([] { valid_value(Json(std::numeric_limits<double>::infinity())); });
  auto deleted = record_of({{"name", "s/n"},
                            {"version", highest},
                            {"deleted", true},
                            {"value", 7}});
  assert(!deleted.contains("value"));
  rejects([] {
    record_of({{"name", "s/n"},
               {"version", {{"counter", "1"}, {"writer", "a"}}},
               {"deleted", "yes"}});
  });
  auto report = status_of({{"instanceId", "id"}, {"namespace", "demo"},
                           {"server", nullptr},
                           {"rttMs", nullptr},
                           {"extra", "drop"}},
                          "id", "demo");
  assert(!report.contains("extra") && report["server"].is_null());
  rejects([] {
    status_of({{"instanceId", "id"}, {"namespace", "demo"}, {"connection", "broken"}}, "id", "demo");
  });
  rejects(
      [] { status_of({{"instanceId", "id"}, {"namespace", "demo"}, {"health", "broken"}}, "id", "demo"); });
  rejects(
      [] { status_of({{"instanceId", "id"}, {"namespace", "demo"}, {"pendingBytes", -1}}, "id", "demo"); });

  auto sanitized = safe_error(
      Error("TIMEOUT", "TLS handshake timed out at tls://private:4222 secret"),
      {{"token", "secret"}});
  auto message = sanitized["message"].get<std::string>();
  assert(message.find("TLS handshake timed out") != std::string::npos);
  assert(message.find("secret") == std::string::npos);
  assert(message.find("private") == std::string::npos);
}
