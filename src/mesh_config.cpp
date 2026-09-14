#include "mesh_internal.hpp"
#include "protocol.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <cmath>
#include <ifaddrs.h>
#include <net/if.h>
#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <regex>
#include <unistd.h>
#ifdef __APPLE__
#include <mach/mach.h>
#include <net/if_dl.h>
#include <sys/sysctl.h>
#else
#include <fstream>
#include <netpacket/packet.h>
#include <sys/sysinfo.h>
#endif
namespace kinopio::detail {
static std::string hex(const unsigned char *data, size_t n) {
  static const char *digits = "0123456789abcdef";
  std::string out;
  for (size_t i = 0; i < n; ++i) {
    out += digits[data[i] >> 4];
    out += digits[data[i] & 15];
  }
  return out;
}
std::string mesh_digest(const std::string &value) {
  unsigned char out[32];
  SHA256(reinterpret_cast<const unsigned char *>(value.data()), value.size(),
         out);
  return hex(out, 32);
}
static Json stable(const Json &v) {
  if (v.is_object()) {
    std::vector<std::string> keys;
    for (auto it = v.begin(); it != v.end(); ++it)
      keys.push_back(it.key());
    std::sort(keys.begin(), keys.end());
    Json out = Json::object();
    for (auto &k : keys)
      out[k] = stable(v[k]);
    return out;
  }
  if (v.is_array()) {
    Json out = Json::array();
    for (auto &i : v)
      out.push_back(stable(i));
    return out;
  }
  return v;
}
Json mesh_config(const Json &options) {
  Json s = options.value("mesh", Json::object());
  if (s == true)
    s = Json::object();
  auto fail = [](const std::string &m) { throw Error("MESH_OPTIONS", m); };
  if (!s.is_object())
    fail("mesh must be true, false, or an options object");
  if (options.contains("tls") || options.contains("authenticator"))
    fail("Automatic LAN nodes do not support client TLS or custom "
         "authenticators");
  Json c = {{"group", s.value("group", Json("default"))},
            {"upstreams", s.value("upstreams", Json::array())}};
  for (auto k : {"binary", "upstreamTls"})
    if (s.contains(k))
      c[k] = s[k];
  for (auto k : {"token", "user", "pass"})
    if (options.contains(k)) {
      if (!options[k].is_string() || options[k].get<std::string>().empty())
        fail("Authentication requires nonempty strings");
      c[k] = options[k];
    }
  if (c.contains("token") && (c.contains("user") || c.contains("pass")))
    fail("Use either token or user/pass authentication");
  if (c.contains("user") != c.contains("pass"))
    fail("Both user and pass are required");
  if (!c["group"].is_string() || c["group"].get<std::string>().empty() ||
      c["group"].get<std::string>().size() > 512)
    fail("Invalid mesh.group");
  if (c["group"].is_string()) {
    size_t units = 0;
    for (unsigned char ch : c["group"].get<std::string>())
      if ((ch & 0xc0) != 0x80)
        units += ch >= 0xf0 ? 2 : 1;
    if (units > 128)
      fail("mesh.group exceeds 128 UTF-16 code units");
  }
  if (c.contains("binary") &&
      (!c["binary"].is_string() || c["binary"].get<std::string>().empty() ||
       c["binary"].get<std::string>().find('\0') != std::string::npos))
    fail("Invalid mesh.binary");
  if (c.contains("upstreamTls") && !c["upstreamTls"].is_object())
    fail("mesh.upstreamTls must be an object");
  if (!c["upstreams"].is_array() || c["upstreams"].size() > 16)
    fail("Invalid mesh.upstreams");
  const std::regex endpoint(
      R"(^(nats|tls|ws|wss)://(\[[0-9A-Fa-f:]+\]|[A-Za-z0-9_.-]+)(:[0-9]{1,5})?/?$)");
  for (auto &u : c["upstreams"]) {
    if (!u.is_string() || !std::regex_match(u.get<std::string>(), endpoint))
      fail("mesh.upstreams requires explicit leaf endpoints without "
           "credentials or paths");
    std::smatch match;
    auto value = u.get<std::string>();
    std::regex_match(value, match, endpoint);
    if (match[3].matched) {
      auto p = std::stoi(match[3].str().substr(1));
      if (p > 65535)
        fail("Invalid upstream port");
    }
  }
  Json defaults = {
      {"heartbeatMs", 1500},   {"settleMs", 2500},       {"expiryMs", 6500},
      {"probeTimeoutMs", 750}, {"minimumTermMs", 45000}, {"drainMs", 3000},
      {"retryMs", 10000},      {"discoveryPort", 44480}, {"controlPort", 0}};
  for (auto it = defaults.begin(); it != defaults.end(); ++it) {
    auto k = it.key();
    c[k] = s.value(k, it.value());
    long long minimum =
        (k == "minimumTermMs" || k == "drainMs" || k == "controlPort") ? 0 : 1;
    long long maximum = k.ends_with("Port") ? 65535 : 2147483647;
    if (!c[k].is_number_integer() || c[k].get<long long>() < minimum ||
        c[k].get<long long>() > maximum)
      fail("Invalid mesh timer or port: " + k);
  }
  if (c["expiryMs"] <= c["heartbeatMs"] || c["probeTimeoutMs"] >= c["expiryMs"])
    fail("expiryMs must exceed heartbeatMs and probeTimeoutMs");
  Json identity = {{"group", c["group"]}, {"upstreams", c["upstreams"]}};
  std::sort(identity["upstreams"].begin(), identity["upstreams"].end());
  for (auto k : {"token", "user", "pass", "upstreamTls"})
    if (c.contains(k))
      identity[k] = c[k];
  auto text = json_stringify(stable(identity));
  c["domain"] = mesh_digest(text);
  c["key"] = mesh_digest("kinopio-mesh-control-v1:" + text);
  c["cacheKey"] = mesh_digest(json_stringify(stable(c)));
  return c;
}
double mesh_now() {
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
std::vector<std::string> mesh_ipv4() {
  std::set<std::string> addresses;
  ifaddrs *list = nullptr;
  if (getifaddrs(&list) != 0)
    return {};
  for (auto *p = list; p; p = p->ifa_next)
    if (p->ifa_addr && p->ifa_addr->sa_family == AF_INET) {
      char address[INET_ADDRSTRLEN];
      inet_ntop(AF_INET,
                &reinterpret_cast<sockaddr_in *>(p->ifa_addr)->sin_addr,
                address, sizeof address);
      addresses.insert(address);
    }
  freeifaddrs(list);
  return {addresses.begin(), addresses.end()};
}
std::string mesh_host_id() {
  std::set<std::string> active, macs;
  ifaddrs *list = nullptr;
  getifaddrs(&list);
  for (auto *p = list; p; p = p->ifa_next)
    if (p->ifa_addr && !(p->ifa_flags & IFF_LOOPBACK) &&
        (p->ifa_addr->sa_family == AF_INET ||
         p->ifa_addr->sa_family == AF_INET6))
      active.insert(p->ifa_name);
  for (auto *p = list; p; p = p->ifa_next) {
    if (!p->ifa_addr || !active.count(p->ifa_name))
      continue;
    const unsigned char *bytes = nullptr;
    int n = 0;
#ifdef __APPLE__
    if (p->ifa_addr->sa_family == AF_LINK) {
      auto *a = reinterpret_cast<sockaddr_dl *>(p->ifa_addr);
      bytes = reinterpret_cast<unsigned char *>(LLADDR(a));
      n = a->sdl_alen;
    }
#else
    if (p->ifa_addr->sa_family == AF_PACKET) {
      auto *a = reinterpret_cast<sockaddr_ll *>(p->ifa_addr);
      bytes = a->sll_addr;
      n = a->sll_halen;
    }
#endif
    if (n == 6) {
      auto h = hex(bytes, n);
      if (h != "000000000000") {
        std::string m;
        for (int i = 0; i < 6; ++i) {
          if (i)
            m += ':';
          m += h.substr(i * 2, 2);
        }
        macs.insert(m);
      }
    }
  }
  if (list)
    freeifaddrs(list);
  char hostname[256] = {};
  gethostname(hostname, sizeof(hostname) - 1);
  std::string identity = std::string(hostname) + "|";
  for (auto &m : macs) {
    if (identity.back() != '|')
      identity += ',';
    identity += m;
  }
  return mesh_digest(identity).substr(0, 32);
}
bool mesh_valid_id(const Json &v) {
  if (!v.is_string())
    return false;
  auto s = v.get<std::string>();
  return s != "__proto__" && s != "constructor" && s != "prototype" &&
         std::regex_match(s, std::regex("[a-zA-Z0-9_-]{1,80}"));
}
static bool bounded(const Json &v, double max) {
  return v.is_number() && std::isfinite(v.get<double>()) &&
         v.get<double>() >= 0 && v.get<double>() <= max;
}
static bool port(const Json &v) {
  return v.is_number_integer() && bounded(v, 65535) && v.get<int>() > 0;
}
bool mesh_valid_member(const Json &v) {
  try {
    if (!v.is_object() || !mesh_valid_id(v.at("id")) ||
        !mesh_valid_id(v.at("hostId")) || !port(v.at("port")) ||
        !v.at("seq").is_number_integer() ||
        !bounded(v.at("seq"), 9007199254740991.0) ||
        !(v.at("vote").is_null() || mesh_valid_id(v.at("vote"))) ||
        !bounded(v.value("retryAfterMs", Json(0)), 2147483647))
      return false;
    auto l = v.at("load"), o = v.at("observations"), b = v.at("broker");
    if (!bounded(l.at("cpu"), 1) || !bounded(l.at("memory"), 1) ||
        !o.is_object() || o.size() > 33)
      return false;
    for (auto it = o.begin(); it != o.end(); ++it)
      if (!mesh_valid_id(it.key()) || !bounded(it.value().at("rtt"), 60000) ||
          !bounded(it.value().at("loss"), 1))
        return false;
    if (v.contains("uplink")) {
      auto u = v.at("uplink");
      if (!(u.at("reachable").is_null() || u.at("reachable").is_boolean()) ||
          !(u.at("rtt").is_null() || bounded(u.at("rtt"), 60000)))
        return false;
    }
    return b.is_null() || (port(b.at("port")) && port(b.at("wsPort")) &&
                           (b.at("upstreamConnected").is_null() ||
                            b.at("upstreamConnected").is_boolean()));
  } catch (...) {
    return false;
  }
}
Json mesh_sign(const Json &p, const std::string &key) {
  auto data = json_stringify(p);
  unsigned char out[32];
  unsigned n;
  HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const unsigned char *>(data.data()), data.size(), out,
       &n);
  return Json{{"payload", p}, {"signature", hex(out, n)}};
}
Json mesh_verify(const Json &m, const Json &c) {
  try {
    auto p = m.at("payload");
    auto s = m.at("signature").get<std::string>();
    if (!p.is_object() || p.at("domain") != c.at("domain") ||
        !p.at("protocol").is_number_integer() || p.at("protocol") != PROTOCOL ||
        s.size() != 64)
      return nullptr;
    auto expected = mesh_sign(p, c.at("key"))["signature"].get<std::string>();
    return CRYPTO_memcmp(s.data(), expected.data(), 64) == 0 ? p
                                                             : Json(nullptr);
  } catch (...) {
    return nullptr;
  }
}
Json MeshLoad::sample() {
  double all = 0, idle = 0, used = 0;
#ifdef __APPLE__
  host_cpu_load_info_data_t info;
  mach_msg_type_number_t count = HOST_CPU_LOAD_INFO_COUNT;
  if (host_statistics(mach_host_self(), HOST_CPU_LOAD_INFO,
                      reinterpret_cast<host_info_t>(&info),
                      &count) == KERN_SUCCESS) {
    for (auto t : info.cpu_ticks)
      all += t;
    idle = info.cpu_ticks[CPU_STATE_IDLE];
  }
  vm_statistics64_data_t vm;
  count = HOST_VM_INFO64_COUNT;
  uint64_t total = 0;
  size_t size = sizeof(total);
  sysctlbyname("hw.memsize", &total, &size, nullptr, 0);
  vm_size_t page = 0;
  host_page_size(mach_host_self(), &page);
  if (total && host_statistics64(mach_host_self(), HOST_VM_INFO64,
                                 reinterpret_cast<host_info64_t>(&vm),
                                 &count) == KERN_SUCCESS)
    used = 1 - double(vm.free_count) * page / total;
#else
  std::ifstream f("/proc/stat");
  std::string tag;
  double t;
  f >> tag;
  for (int i = 0; i < 8 && f >> t; ++i) {
    all += t;
    if (i == 3)
      idle = t;
  }
  struct sysinfo info{};
  if (sysinfo(&info) == 0 && info.totalram)
    used = 1 - double(info.freeram) / info.totalram;
#endif
  if (all > all_)
    cpu_ =
        cpu_ * .7 + std::clamp(1 - (idle - idle_) / (all - all_), 0., 1.) * .3;
  memory_ = memory_ * .7 + std::clamp(used, 0., 1.) * .3;
  all_ = all;
  idle_ = idle;
  return {{"cpu", cpu_}, {"memory", memory_}};
}
} // namespace kinopio::detail
