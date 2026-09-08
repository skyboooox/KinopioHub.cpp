#include "broker.hpp"
#include "broker_download.hpp"
#include "endpoint.hpp"
#include <chrono>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
namespace kinopio::detail {
namespace fs = std::filesystem;
static Json config(const Json &o, const std::string &directory) {
  for (auto key : {"authenticator", "authorization", "credentials", "nkey",
                   "jwt", "tls", "tlsCert", "tlsKey"})
    if (o.contains(key))
      throw std::runtime_error(std::string("Unsupported managed option: ") +
                               key);
  bool token = o.contains("token"), user = o.contains("user"),
       pass = o.contains("pass");
  if ((token && (user || pass)) || user != pass)
    throw std::runtime_error("Use token or both user/pass");
  for (auto k : {"token", "user", "pass"})
    if (o.contains(k) && (!o[k].is_string() || o[k].get<std::string>().empty()))
      throw std::runtime_error("Invalid authentication option");
  auto host = o.value("host", std::string("0.0.0.0"));
  if (host.empty() || host.find('\0') != std::string::npos)
    throw std::runtime_error("Invalid broker host");
  for (auto k : {"port", "wsPort", "leafPort"})
    if (o.contains(k) && (!o[k].is_number_integer() || o[k].get<int>() < 0 ||
                          o[k].get<int>() > 65535))
      throw std::runtime_error("Invalid broker port");
  Json c = {{"host", host},
            {"port", o.value("port", 0) ? o["port"] : Json(-1)},
            {"http", "127.0.0.1:-1"},
            {"ports_file_dir", directory},
            {"max_payload", 1048576},
            {"websocket",
             {{"host", host},
              {"port", o.value("wsPort", 0) ? o["wsPort"] : Json(-1)},
              {"no_tls", true}}}};
  if (token)
    c["authorization"] = {{"token", o["token"]}};
  if (user)
    c["authorization"] = {{"user", o["user"]}, {"password", o["pass"]}};
  if (o.contains("leafPort"))
    c["leafnodes"] = {{"host", "127.0.0.1"},
                      {"port", o["leafPort"] == 0 ? Json(-1) : o["leafPort"]}};
  auto upstreams = o.value("upstreams", Json::array());
  if (!upstreams.is_array() || upstreams.size() > 32)
    throw std::runtime_error("Invalid upstreams");
  if (!upstreams.empty()) {
    Json urls = Json::array();
    std::string mode;
    bool secure = false;
    for (const auto &u : upstreams) {
      auto e = endpoint(u.get<std::string>());
      if (!e.user.empty() || e.path.find('?') != std::string::npos)
        throw std::runtime_error("Invalid leaf endpoint");
      bool web = e.scheme == "ws" || e.scheme == "wss";
      secure = e.scheme == "tls" || e.scheme == "wss";
      std::string next = std::to_string(web) + std::to_string(secure);
      if (!mode.empty() && mode != next)
        throw std::runtime_error(
            "Leaf alternatives require same transport/TLS");
      mode = next;
      auto escape = [](const std::string &s) {
        std::string out;
        const char *digits = "0123456789ABCDEF";
        for (unsigned char ch : s) {
          if (isalnum(ch) || ch == '-' || ch == '_' || ch == '.' || ch == '~')
            out += ch;
          else {
            out += '%';
            out += digits[ch >> 4];
            out += digits[ch & 15];
          }
        }
        return out;
      };
      std::string auth;
      if (token)
        auth = escape(o["token"]) + "@";
      else if (user)
        auth = escape(o["user"]) + ":" + escape(o["pass"]) + "@";
      auto address =
          e.host.find(':') == std::string::npos ? e.host : "[" + e.host + "]";
      urls.push_back((web ? e.scheme : "nats-leaf") + "://" + auth + address +
                     ":" + e.port + (web && e.path != "/" ? e.path : ""));
    }
    Json remote = {{"urls", urls}, {"no_randomize", true}};
    if (secure || o.contains("upstreamTls")) {
      auto t = o.value("upstreamTls", Json::object());
      if (!t.is_object())
        throw std::runtime_error("Invalid upstreamTls");
      Json tls = Json::object();
      for (auto i = t.begin(); i != t.end(); ++i) {
        std::string key;
        if (i.key() == "handshakeFirst") {
          key = "handshake_first";
          if (!i->is_boolean())
            throw std::runtime_error("Invalid TLS boolean");
        } else {
          if (i.key() == "caFile")
            key = "ca_file";
          else if (i.key() == "certFile")
            key = "cert_file";
          else if (i.key() == "keyFile")
            key = "key_file";
          else
            throw std::runtime_error("Unsupported TLS option");
          if (!i->is_string() || i->get<std::string>().empty())
            throw std::runtime_error("Invalid TLS filename");
        }
        tls[key] = *i;
      }
      if (tls.contains("cert_file") != tls.contains("key_file"))
        throw std::runtime_error("TLS certificate requires key");
      remote["tls"] = tls;
    }
    c["leafnodes"]["remotes"] = Json::array({remote});
  } else if (o.contains("upstreamTls"))
    throw std::runtime_error("upstreamTls requires upstreams");
  return c;
}
ManagedBroker::~ManagedBroker() { close(); }
void ManagedBroker::close() {
  std::lock_guard lock(mutex);
  if (control_fd >= 0) {
    ::close(control_fd);
    control_fd = -1;
  }
  if (watchdog_pid > 0) {
    int status;
    while (waitpid(watchdog_pid, &status, 0) < 0 && errno == EINTR) {
    }
    watchdog_pid = -1;
  }
  if (!directory.empty()) {
    std::error_code ec;
    fs::remove_all(directory, ec);
    directory.clear();
  }
}
bool ManagedBroker::upstream_connected() {
  std::lock_guard lock(mutex);
  if (control_fd < 0)
    return false;
  try {
    return Json::parse(http_get(monitor + "/leafz", 1000, 1048576))
               .value("leafnodes", 0) > 0;
  } catch (...) {
    return false;
  }
}
std::shared_ptr<ManagedBroker> start_managed_broker(const Json &options,
                                                    std::stop_token stop) {
  config(options, "");
  auto binary = broker_binary(options, stop);
  auto b = std::make_shared<ManagedBroker>();
  auto temporary =
      (fs::temp_directory_path() / "kinopio-managed-XXXXXX").string();
  if (!mkdtemp(temporary.data()))
    throw std::runtime_error("Cannot create broker directory");
  b->directory = temporary;
  auto path = temporary + "/nats.json";
  auto text = config(options, temporary).dump();
  int file = open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0600);
  if (file < 0)
    throw std::runtime_error("Cannot write broker config");
  auto written = ::write(file, text.data(), text.size());
  ::close(file);
  if (written != static_cast<ssize_t>(text.size()))
    throw std::runtime_error("Cannot write broker config");
  int control[2], report[2];
  if (pipe(control))
    throw std::runtime_error("Cannot create watchdog pipes");
  if (pipe(report)) {
    ::close(control[0]);
    ::close(control[1]);
    throw std::runtime_error("Cannot create watchdog pipes");
  }
  for (int fd : {control[0], control[1], report[0], report[1]})
    fcntl(fd, F_SETFD, FD_CLOEXEC);
  // Prepare every allocation before fork. The watchdog uses only POSIX
  // syscalls.
  const char *executable = binary.c_str();
  const char *configuration = path.c_str();
  const char *tempdir = temporary.c_str();
  auto ports_prefix =
      temporary + "/" + fs::path(binary).filename().string() + "_";
  if (ports_prefix.size() > 4000)
    throw std::runtime_error("Broker path too long");
  const char *prefix = ports_prefix.c_str();
  long maximum = sysconf(_SC_OPEN_MAX);
  if (maximum < 0)
    maximum = 65536;
  pid_t watchdog = fork();
  if (watchdog < 0) {
    for (int fd : {control[0], control[1], report[0], report[1]})
      ::close(fd);
    throw std::runtime_error("Cannot fork watchdog");
  }
  if (watchdog == 0) {
    struct sigaction ignore{};
    ignore.sa_handler = SIG_IGN;
    sigemptyset(&ignore.sa_mask);
    sigaction(SIGPIPE, &ignore, nullptr);
    struct sigaction normal{};
    normal.sa_handler = SIG_DFL;
    sigemptyset(&normal.sa_mask);
    sigaction(SIGCHLD, &normal, nullptr);
    ::close(control[1]);
    ::close(report[0]);
    for (int fd = 3; fd < maximum; ++fd)
      if (fd != control[0] && fd != report[1])
        ::close(fd);
    int nullfd = open("/dev/null", O_RDWR);
    if (nullfd >= 0) {
      dup2(nullfd, 0);
      dup2(nullfd, 1);
      dup2(nullfd, 2);
      if (nullfd > 2)
        ::close(nullfd);
    }
    pid_t child = fork();
    if (child == 0) {
      ::close(control[0]);
      ::close(report[1]);
      execl(executable, executable, "-c", configuration,
            static_cast<char *>(nullptr));
      _exit(127);
    }
    if (child < 0) {
      unlink(configuration);
      rmdir(tempdir);
      _exit(126);
    }
    char ports_path[4096];
    size_t length = 0;
    while (prefix[length]) {
      ports_path[length] = prefix[length];
      ++length;
    }
    char digits[24];
    int count = 0;
    pid_t value = child;
    do {
      digits[count++] = char('0' + value % 10);
      value /= 10;
    } while (value);
    while (count)
      ports_path[length++] = digits[--count];
    const char suffix[] = ".ports";
    for (size_t i = 0; i < sizeof suffix; ++i)
      ports_path[length++] = suffix[i];
    ::write(report[1], &child, sizeof child);
    ::close(report[1]);
    int status = 0;
    for (;;) {
      pollfd fd{control[0], POLLIN | POLLHUP, 0};
      int ready = poll(&fd, 1, 100);
      if (waitpid(child, &status, WNOHANG) == child) {
        unlink(configuration);
        unlink(ports_path);
        rmdir(tempdir);
        _exit(0);
      }
      if (ready > 0 || (ready < 0 && errno != EINTR))
        break;
    }
    kill(child, SIGTERM);
    for (int i = 0; i < 50; ++i) {
      if (waitpid(child, &status, WNOHANG) == child) {
        unlink(configuration);
        unlink(ports_path);
        rmdir(tempdir);
        _exit(0);
      }
      poll(nullptr, 0, 10);
    }
    kill(child, SIGKILL);
    while (waitpid(child, &status, 0) < 0 && errno == EINTR) {
    }
    unlink(configuration);
    unlink(ports_path);
    rmdir(tempdir);
    _exit(0);
  }
  ::close(control[0]);
  ::close(report[1]);
  b->control_fd = control[1];
  b->watchdog_pid = watchdog;
  pollfd reportfd{report[0], POLLIN, 0};
  auto report_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  int ready = 0;
  while (!stop.stop_requested() &&
         std::chrono::steady_clock::now() < report_deadline &&
         (ready = poll(&reportfd, 1, 25)) == 0) {
  }
  if (ready <= 0 || stop.stop_requested()) {
    ::close(report[0]);
    throw std::runtime_error("Watchdog startup timeout");
  }
  pid_t child = 0;
  auto n = ::read(report[0], &child, sizeof child);
  ::close(report[0]);
  if (n != sizeof child)
    throw std::runtime_error("Watchdog failed");
  b->pid = child;
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    if (stop.stop_requested())
      throw std::runtime_error("Broker startup cancelled");
    for (const auto &entry : fs::directory_iterator(temporary)) {
      if (entry.path().extension() != ".ports")
        continue;
      try {
        std::ifstream f(entry.path());
        Json ports;
        f >> ports;
        b->port = std::stoi(endpoint(ports.at("nats").at(0)).port);
        b->ws_port = std::stoi(endpoint(ports.at("websocket").at(0)).port);
        auto monitor = ports.at("monitoring").at(0).get<std::string>();
        auto colon = monitor.rfind(':');
        b->monitor = "http://127.0.0.1:" + monitor.substr(colon + 1);
        auto host = options.value("host", std::string("127.0.0.1"));
        if (host == "0.0.0.0")
          host = "127.0.0.1";
        if (host == "::")
          host = "::1";
        if (host.find(':') != std::string::npos)
          host = "[" + host + "]";
        b->url = "nats://" + host + ":" + std::to_string(b->port);
        b->websocket_url = "ws://" + host + ":" + std::to_string(b->ws_port);
        fs::remove_all(temporary);
        return b;
      } catch (...) {
      }
    }
    if (kill(child, 0) < 0)
      throw std::runtime_error("Managed broker exited");
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
  }
  throw std::runtime_error("Managed broker startup timeout");
}
} // namespace kinopio::detail
