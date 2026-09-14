#include "protocol.hpp"
#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <openssl/rand.h>
#include <regex>
#include <vector>
namespace kinopio::detail {
long long monotonic() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
long long timestamp() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}
std::string uuid() {
  unsigned char b[16];
  if (RAND_bytes(b, 16) != 1)
    throw Error("RANDOM_FAILED", "Random source failed");
  b[6] = (b[6] & 15) | 64;
  b[8] = (b[8] & 63) | 128;
  std::string s;
  for (int i = 0; i < 16; i++) {
    if (i == 4 || i == 6 || i == 8 || i == 10)
      s += '-';
    s += "0123456789abcdef"[b[i] >> 4];
    s += "0123456789abcdef"[b[i] & 15];
  }
  return s;
}
static std::u16string unicode(const std::string &s) {
  std::u16string out;
  for (size_t i = 0; i < s.size();) {
    unsigned c = (unsigned char)s[i++];
    if (c >= 0xf5 || (c >= 0x80 && c < 0xc2))
      throw Error("INVALID_VALUE", "Invalid UTF-8");
    unsigned cp = c, n = 0, min = 0;
    if (c >= 0xF0) {
      cp = c & 7;
      n = 3;
      min = 0x10000;
    } else if (c >= 0xE0) {
      cp = c & 15;
      n = 2;
      min = 0x800;
    } else if (c >= 0xC0) {
      cp = c & 31;
      n = 1;
      min = 0x80;
    } else if (c >= 128)
      throw Error("INVALID_VALUE", "Invalid UTF-8");
    for (unsigned j = 0; j < n; j++) {
      if (i == s.size() || ((unsigned char)s[i] & 192) != 128)
        throw Error("INVALID_VALUE", "Invalid UTF-8");
      cp = (cp << 6) | ((unsigned char)s[i++] & 63);
    }
    if (cp < min || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff))
      throw Error("INVALID_VALUE", "Invalid UTF-8");
    if (cp > 0xffff) {
      cp -= 0x10000;
      out += char16_t(0xd800 + (cp >> 10));
      out += char16_t(0xdc00 + (cp & 1023));
    } else
      out += char16_t(cp);
  }
  return out;
}
std::string token(const std::string &s) {
  if (s.empty() || s.size() > 128)
    throw Error("INVALID_NAME", "Name must be 1–128 UTF-8 bytes");
  try { unicode(s); } catch (const Error &) { throw Error("INVALID_NAME", "Invalid UTF-8 name"); }
  std::string out;
  for (unsigned char c : s) {
    if (c < 32 || c == 127)
      throw Error("INVALID_NAME", "Control characters in name");
    out += "0123456789abcdef"[c >> 4];
    out += "0123456789abcdef"[c & 15];
  }
  return out;
}
std::string prefix(const std::string &s) { return "_sys.v4." + token(s); }
static std::string number(double d) {
  if (!std::isfinite(d))
    throw Error("INVALID_VALUE", "Nonfinite number");
  if (d == 0)
    return "0";
  char b[64];
  auto r = std::to_chars(b, b + 64, d, std::chars_format::scientific);
  std::string s(b, r.ptr);
  auto e = s.find('e');
  int exponent = 0;
  if (e != std::string::npos) {
    exponent = std::stoi(s.substr(e + 1));
    s.resize(e);
  }
  bool neg = s[0] == '-';
  if (neg)
    s.erase(0, 1);
  auto dot = s.find('.');
  int point = (dot == std::string::npos ? (int)s.size() : (int)dot) + exponent;
  if (dot != std::string::npos)
    s.erase(dot, 1);
  while (s.size() > 1 && s.back() == '0')
    s.pop_back();
  std::string out;
  if (point > 0 && point <= 21) {
    out = s;
    if (point < (int)out.size())
      out.insert(point, ".");
    else
      out.append(point - out.size(), '0');
  } else if (point <= 0 && point > -6)
    out = "0." + std::string(-point, '0') + s;
  else {
    out = s.substr(0, 1);
    if (s.size() > 1)
      out += '.' + s.substr(1);
    out += "e";
    if (point - 1 >= 0)
      out += '+';
    out += std::to_string(point - 1);
  }
  return neg ? "-" + out : out;
}
static bool index_key(const std::string &s, uint64_t &n) {
  if (s.empty() || (s.size() > 1 && s[0] == '0') || s.size() > 10)
    return false;
  n = 0;
  for (char c : s) {
    if (c < '0' || c > '9')
      return false;
    n = n * 10 + c - '0';
  }
  return n < 4294967295ULL;
}
std::string json_stringify(const Json &v) {
  if (v.is_number())
    return number(v.get<double>());
  if (v.is_array()) {
    std::string s = "[";
    for (auto &x : v) {
      if (s.size() > 1)
        s += ',';
      s += json_stringify(x);
    }
    return s + "]";
  }
  if (v.is_object()) {
    std::vector<std::pair<uint64_t, std::string>> indices;
    std::vector<std::string> keys;
    for (auto i = v.begin(); i != v.end(); ++i) {
      uint64_t n;
      if (index_key(i.key(), n))
        indices.push_back({n, i.key()});
      else
        keys.push_back(i.key());
    }
    std::sort(indices.begin(), indices.end());
    std::string s = "{";
    auto add = [&](const std::string &k) {
      if (s.size() > 1)
        s += ',';
      s += Json(k).dump() + ":" + json_stringify(v.at(k));
    };
    for (auto &k : indices)
      add(k.second);
    for (auto &k : keys)
      add(k);
    return s + "}";
  }
  return v.dump();
}
static Json visit(const Json &v, int depth, int &nodes) {
  if (++nodes > 20000 || depth > 32)
    throw Error("INVALID_VALUE", "Value too complex");
  if (v.is_number()) {
    double d = v.get<double>();
    if (!std::isfinite(d) ||
        (std::floor(d) == d && std::abs(d) > 9007199254740991.0))
      throw Error("INVALID_VALUE", "Unsafe JSON number");
    return d == 0 ? Json(0) : v;
  }
  if (v.is_string()) {
    unicode(v.get<std::string>());
    return v;
  }
  if (v.is_array()) {
    Json out = Json::array();
    for (auto &x : v)
      out.push_back(visit(x, depth + 1, nodes));
    return out;
  }
  if (v.is_object()) {
    std::vector<std::pair<std::u16string, std::string>> keys;
    for (auto i = v.begin(); i != v.end(); ++i)
      keys.push_back({unicode(i.key()), i.key()});
    std::sort(keys.begin(), keys.end());
    Json out = Json::object();
    for (auto &k : keys)
      out[k.second] = visit(v.at(k.second), depth + 1, nodes);
    return out;
  }
  if (v.is_null() || v.is_boolean())
    return v;
  throw Error("INVALID_VALUE", "Use JSON values");
}
Json valid_value(const Json &v, size_t max) {
  int n = 0;
  auto out = visit(v, 0, n);
  if (json_stringify(out).size() > max)
    throw Error("VALUE_TOO_LARGE", "Value exceeds byte limit");
  return out;
}
Json version_of(const Json &v) {
  if (!v.is_object() || !v.contains("counter") || !v["counter"].is_string() ||
      !v.contains("writer") || !v["writer"].is_string() ||
      !std::regex_match(v["counter"].get<std::string>(),
                        std::regex("[1-9][0-9]{0,39}")) ||
      !std::regex_match(v["writer"].get<std::string>(),
                        std::regex("[A-Za-z0-9_-]{1,128}")))
    throw Error("INVALID_VERSION", "Invalid logical version");
  return Json{{"counter", v["counter"]}, {"writer", v["writer"]}};
}
int compare_versions(const Json &a, const Json &b) {
  if (a.is_null())
    return b.is_null() ? 0 : -1;
  if (b.is_null())
    return 1;
  auto ac = a.at("counter").get<std::string>(),
       bc = b.at("counter").get<std::string>();
  if (ac.size() != bc.size())
    return ac.size() < bc.size() ? -1 : 1;
  if (ac != bc)
    return ac < bc ? -1 : 1;
  auto aw = a.at("writer").get<std::string>(),
       bw = b.at("writer").get<std::string>();
  return aw == bw ? 0 : aw < bw ? -1 : 1;
}
std::string increment(std::string s) {
  for (int i = (int)s.size() - 1; i >= 0; i--) {
    if (s[i] != '9') {
      s[i]++;
      return s;
    }
    s[i] = '0';
  }
  return "1" + s;
}
Json record_of(const Json &v) {
  if (!v.is_object() || v.contains("scope") ||
      !v.contains("name") || !v["name"].is_string() ||
      (v.contains("deleted") && !v["deleted"].is_boolean()))
    throw Error("INVALID_RECORD", "Invalid record");
  token(v["name"]);
  Json r = {{"name", v["name"]},
            {"version", version_of(v.at("version"))},
            {"deleted", v.value("deleted", false)}};
  if (!r["deleted"].get<bool>())
    r["value"] = valid_value(v.at("value"));
  return r;
}
Json status_of(const Json &v, const std::string &id, const std::string &ns) {
  auto input = valid_value(v, 2048);
  auto invalid = []() {
    throw Error("INVALID_REPORT", "Invalid SDK instance status");
  };
  if (!input.is_object() || !input.contains("namespace") || input["namespace"] != ns || input.value("instanceId", "") != id ||
      !std::regex_match(id, std::regex("[A-Za-z0-9_-]{1,128}")))
    invalid();
  Json s = Json::object();
  for (auto k : {"instanceId",
                 "namespace",
                 "sdk",
                 "version",
                 "runtime",
                 "uptimeMs",
                 "connection",
                 "server",
                 "rttMs",
                 "lastSwitchReason",
                 "pendingVariables",
                 "pendingBytes",
                 "variables",
                 "subscriptions",
                 "reconnects",
                 "sentMessages",
                 "receivedMessages",
                 "sentBytes",
                 "receivedBytes",
                 "health",
                 "currentError",
                 "lastError",
                 "mesh"})
    if (input.contains(k))
      s[k] = input[k];
  for (auto k : {"uptimeMs", "pendingVariables", "pendingBytes", "variables",
                 "subscriptions", "reconnects", "sentMessages",
                 "receivedMessages", "sentBytes", "receivedBytes"})
    if (s.contains(k) && (!s[k].is_number() || s[k].get<double>() < 0))
      invalid();
  for (auto k : {"namespace", "sdk", "version", "runtime", "connection", "health"})
    if (s.contains(k) && !s[k].is_string())
      invalid();
  for (auto k : {"server", "lastSwitchReason"})
    if (s.contains(k) && !s[k].is_null() && !s[k].is_string())
      invalid();
  if (s.contains("rttMs") && !s["rttMs"].is_null() &&
      (!s["rttMs"].is_number() || s["rttMs"].get<double>() < 0))
    invalid();
  if (s.contains("connection") &&
      !std::regex_match(
          s["connection"].get<std::string>(),
          std::regex("starting|connecting|connected|offline|error|closed")))
    invalid();
  if (s.contains("health") && !std::regex_match(s["health"].get<std::string>(),
                                                std::regex("ok|warning|error")))
    invalid();
  for (auto k : {"currentError", "lastError"})
    if (s.contains(k) && !s[k].is_null()) {
      auto e = s[k];
      if (!e.is_object() || !e.contains("code") || !e["code"].is_string() ||
          !e.contains("message") || !e["message"].is_string() ||
          !e.contains("at") || !e["at"].is_number())
        invalid();
    }
  if (s.contains("mesh")) {
    auto m = s["mesh"];
    if (!m.is_object() || !m.contains("role") || !m["role"].is_string() ||
        !std::regex_match(
            m["role"].get<std::string>(),
            std::regex(
                "discovering|candidate|leader|follower|error|disabled")) ||
        !m.contains("leaderId") ||
        (!m["leaderId"].is_null() &&
         (!m["leaderId"].is_string() || unicode(m["leaderId"]).size() > 128)) ||
        !m.contains("members") || !m["members"].is_number_integer() ||
        m["members"].get<long long>() < 0 || !m.contains("reason") ||
        !m["reason"].is_string() || unicode(m["reason"]).size() > 240 ||
        !m.contains("upstreamConnected") ||
        (!m["upstreamConnected"].is_null() &&
         !m["upstreamConnected"].is_boolean()))
      invalid();
    s["mesh"] = Json::object();
    for (auto k :
         {"role", "leaderId", "members", "reason", "upstreamConnected"})
      s["mesh"][k] = m[k];
  }
  if (input.contains("messaging")) {
    const auto &m = input["messaging"];
    if (!m.is_object()) invalid();
    s["messaging"] = Json::object();
    if (m.contains("phase")) {
      if (!m["phase"].is_string() || !std::regex_match(m["phase"].get<std::string>(), std::regex("offline|active|handoff|draining|closed"))) invalid();
      s["messaging"]["phase"] = m["phase"];
    }
    for (auto k : {"subscriptions", "pendingRequests", "pendingMessages", "pendingBytes", "inFlightHandlers", "droppedMessages", "nativeDroppedMessages"})
      if (m.contains(k)) {
        if (!(std::string(k)=="nativeDroppedMessages" && m[k].is_null()) &&
            (!m[k].is_number_integer() || m[k].get<double>() < 0 || m[k].get<double>() > 9007199254740991.0)) invalid();
        s["messaging"][k] = m[k];
      }
  }
  return s;
}
Json safe_error(const std::exception &e, const Json &options) {
  auto p = dynamic_cast<const Error *>(&e);
  std::string message = e.what();
  for (auto key : {"token", "user", "pass"})
    if (options.contains(key) && options[key].is_string()) {
      auto secret = options[key].get<std::string>();
      if (!secret.empty()) {
        size_t pos = 0;
        while ((pos = message.find(secret, pos)) != std::string::npos) {
          message.replace(pos, secret.size(), "[redacted]");
          pos += 10;
        }
      }
    }
  message = std::regex_replace(
      message, std::regex(R"((?:nats|tls|wss?)://[^\s]+)"), "[endpoint]");
  if (message.size() > 240) {
    size_t n = 240;
    while (n > 0 && (static_cast<unsigned char>(message[n]) & 0xc0) == 0x80)
      --n;
    message.resize(n);
  }
  try {
    unicode(message);
  } catch (...) {
    message = "SDK operation failed (invalid error encoding)";
  }
  return {{"code", p ? p->code : "SDK_ERROR"},
          {"message", message},
          {"at", timestamp()}};
}
} // namespace kinopio::detail
