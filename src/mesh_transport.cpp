#include "mesh_internal.hpp"
#include "protocol.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <cstring>
#include <curl/curl.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
namespace kinopio::detail {
namespace {
constexpr const char *group = "239.255.42.100";
struct Fd {
  int fd;
  ~Fd() {
    if (fd >= 0)
      ::close(fd);
  }
};
void timeout(int fd, int ms) {
  timeval tv{ms / 1000, (ms % 1000) * 1000};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
#ifdef SO_NOSIGPIPE
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
}
int send_flags() {
#ifdef MSG_NOSIGNAL
  return MSG_NOSIGNAL;
#else
  return 0;
#endif
}
size_t collect(char *data, size_t size, size_t n, void *out) {
  auto &s = *static_cast<std::string *>(out);
  if (s.size() + size * n > 16384)
    return 0;
  s.append(data, size * n);
  return size * n;
}
} // namespace
bool mesh_reachable(const std::string &host, int port, int ms) {
  addrinfo hints{};
  hints.ai_socktype = SOCK_STREAM;
  addrinfo *list = nullptr;
  if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &list))
    return false;
  bool ok = false;
  auto deadline = mesh_now() + ms;
  for (auto *a = list; a && !ok && mesh_now() < deadline; a = a->ai_next) {
    Fd fd{socket(a->ai_family, a->ai_socktype, a->ai_protocol)};
    if (fd.fd < 0)
      continue;
    fcntl(fd.fd, F_SETFL, O_NONBLOCK);
    if (connect(fd.fd, a->ai_addr, a->ai_addrlen) == 0) {
      ok = true;
      break;
    }
    pollfd p{fd.fd, POLLOUT, 0};
    if (poll(&p, 1, std::max(1, int(deadline - mesh_now()))) > 0) {
      int error = 0;
      socklen_t n = sizeof error;
      getsockopt(fd.fd, SOL_SOCKET, SO_ERROR, &error, &n);
      ok = error == 0;
    }
  }
  freeaddrinfo(list);
  return ok;
}
Json mesh_probe(const std::string &host, int port, const Json &message,
                int ms) {
  CURL *curl = curl_easy_init();
  if (!curl)
    throw Error("MESH_CONTROL", "Cannot create HTTP client");
  std::string body = json_stringify(message), response,
              url = "http://" + host + ":" + std::to_string(port) +
                    "/kinopio-mesh/v1";
  curl_slist *headers =
      curl_slist_append(nullptr, "Content-Type: application/json");
  curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
  curl_easy_setopt(curl, CURLOPT_PROXY, "");
  curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
  curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body.data());
  curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, long(body.size()));
  curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, long(ms));
  curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, collect);
  curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
  auto result = curl_easy_perform(curl);
  long status = 0;
  curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
  curl_slist_free_all(headers);
  curl_easy_cleanup(curl);
  if (result != CURLE_OK || status != 200)
    throw Error("MESH_CONTROL", "Mesh probe failed");
  return Json::parse(response);
}
Json mesh_uplink(const Json &upstreams, int ms) {
  double best = 60001;
  for (auto &endpoint : upstreams) {
    auto text = endpoint.get<std::string>();
    auto scheme = text.substr(0, text.find(":"));
    auto authority = text.substr(text.find("://") + 3);
    if (authority.ends_with("/"))
      authority.pop_back();
    std::string host = authority;
    int port = scheme == "ws" ? 80 : scheme == "wss" ? 443 : 4222;
    if (authority.starts_with("[")) {
      auto end = authority.find("]");
      host = authority.substr(1, end - 1);
      if (end + 1 < authority.size())
        port = std::stoi(authority.substr(end + 2));
    } else if (auto pos = authority.find(':'); pos != std::string::npos) {
      host = authority.substr(0, pos);
      port = std::stoi(authority.substr(pos + 1));
    }
    double start = mesh_now();
    if (mesh_reachable(host, port, ms))
      best = std::min(best, mesh_now() - start);
  }
  return {{"reachable", best <= 60000},
          {"rtt", best <= 60000 ? Json(best) : Json()}};
}
MeshTransport::MeshTransport(const Json &c, Callback cb)
    : config_(c), callback_(std::move(cb)) {
  try {
    server_ = socket(AF_INET, SOCK_STREAM, 0);
    udp_ = socket(AF_INET, SOCK_DGRAM, 0);
    if (server_ < 0 || udp_ < 0)
      throw Error("MESH_DISCOVERY", "Cannot create mesh sockets");
    int one = 1;
    setsockopt(server_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    setsockopt(udp_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
#ifdef SO_REUSEPORT
    setsockopt(udp_, SOL_SOCKET, SO_REUSEPORT, &one, sizeof one);
#endif
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(c.at("controlPort").get<int>());
    if (bind(server_, reinterpret_cast<sockaddr *>(&address), sizeof address) ||
        listen(server_, 128))
      throw Error("MESH_CONTROL", "Cannot listen on mesh control port");
    socklen_t n = sizeof address;
    getsockname(server_, reinterpret_cast<sockaddr *>(&address), &n);
    port = ntohs(address.sin_port);
    address.sin_port = htons(c.at("discoveryPort").get<int>());
    if (bind(udp_, reinterpret_cast<sockaddr *>(&address), sizeof address))
      throw Error("MESH_DISCOVERY", "Cannot bind discovery port");
    unsigned char ttl = 1;
    setsockopt(udp_, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof ttl);
    setsockopt(udp_, IPPROTO_IP, IP_MULTICAST_LOOP, &ttl, sizeof ttl);
    fcntl(server_, F_SETFL, O_NONBLOCK);
    fcntl(udp_, F_SETFL, O_NONBLOCK);
    refresh();
    worker_ = std::thread([this] { run(); });
  } catch (...) {
    close();
    throw;
  }
}
MeshTransport::~MeshTransport() { close(); }
void MeshTransport::refresh() {
  auto addresses = mesh_ipv4();
  std::set<std::string> current(addresses.begin(), addresses.end());
  for (auto it = interfaces_.begin(); it != interfaces_.end();) {
    if (!current.count(*it)) {
      ip_mreq req{};
      inet_pton(AF_INET, group, &req.imr_multiaddr);
      inet_pton(AF_INET, it->c_str(), &req.imr_interface);
      setsockopt(udp_, IPPROTO_IP, IP_DROP_MEMBERSHIP, &req, sizeof req);
      it = interfaces_.erase(it);
    } else
      ++it;
  }
  for (auto &a : current)
    if (!interfaces_.count(a)) {
      ip_mreq req{};
      inet_pton(AF_INET, group, &req.imr_multiaddr);
      inet_pton(AF_INET, a.c_str(), &req.imr_interface);
      if (setsockopt(udp_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &req, sizeof req) ==
          0)
        interfaces_.insert(a);
    }
  if (interfaces_.empty())
    throw Error("MESH_DISCOVERY", "No IPv4 multicast interface available");
}
void MeshTransport::announce(const Json &m) {
  std::lock_guard lock(send_mutex_);
  if (closed_)
    return;
  refresh();
  auto data = json_stringify(m);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(config_["discoveryPort"].get<int>());
  inet_pton(AF_INET, group, &address.sin_addr);
  for (auto &a : interfaces_) {
    in_addr iface{};
    inet_pton(AF_INET, a.c_str(), &iface);
    setsockopt(udp_, IPPROTO_IP, IP_MULTICAST_IF, &iface, sizeof iface);
    sendto(udp_, data.data(), data.size(), send_flags(),
           reinterpret_cast<sockaddr *>(&address), sizeof address);
  }
}
void MeshTransport::run() {
  struct Client {
    int fd;
    std::string address, data;
    double deadline;
  };
  std::vector<Client> clients;
  while (!closed_) {
    std::vector<pollfd> fds{{udp_, POLLIN, 0}, {server_, POLLIN, 0}};
    for (auto &c : clients)
      fds.push_back({c.fd, POLLIN, 0});
    if (poll(fds.data(), fds.size(), 50) < 0)
      continue;
    if (fds[0].revents & POLLIN) {
      char data[2049];
      sockaddr_in remote{};
      socklen_t n = sizeof remote;
      auto size = recvfrom(udp_, data, sizeof data, 0,
                           reinterpret_cast<sockaddr *>(&remote), &n);
      if (size > 0 && size <= 2048) {
        try {
          callback_(Json::parse(data, data + size), inet_ntoa(remote.sin_addr),
                    false);
        } catch (...) {
        }
      }
    }
    // Process only clients included in this poll snapshot.
    for (size_t i = clients.size(); i-- > 0;) {
      auto &c = clients[i];
      bool done = mesh_now() > c.deadline;
      auto flags = fds[i + 2].revents;
      if (flags & (POLLIN | POLLHUP | POLLERR)) {
        char buf[4096];
        auto n = recv(c.fd, buf, sizeof buf, 0);
        if (n <= 0)
          done = true;
        else
          c.data.append(buf, n);
        if (c.data.size() > 20480)
          done = true;
        auto end = c.data.find("\r\n\r\n");
        if (!done && end != std::string::npos) {
          auto head = c.data.substr(0, end);
          std::transform(head.begin(), head.end(), head.begin(),
                         [](unsigned char ch) { return std::tolower(ch); });
          auto pos = head.find("\r\ncontent-length:");
          size_t length = 0;
          try {
            if (pos == std::string::npos)
              done = true;
            else
              length = std::stoul(head.substr(pos + 17));
          } catch (...) {
            done = true;
          }
          if (length > 16384)
            done = true;
          if (!done && c.data.size() >= end + 4 + length) {
            Json reply = nullptr;
            try {
              if (c.data.starts_with("POST /kinopio-mesh/v1 HTTP/"))
                reply = callback_(Json::parse(c.data.substr(end + 4, length)),
                                  c.address, true);
            } catch (...) {
            }
            auto body = reply.is_null() ? std::string() : json_stringify(reply);
            std::string response =
                "HTTP/1.1 " +
                std::string(reply.is_null() ? "403 Forbidden" : "200 OK") +
                "\r\nContent-Type: application/json\r\nConnection: "
                "close\r\nContent-Length: " +
                std::to_string(body.size()) + "\r\n\r\n" + body;
            timeout(c.fd, config_["probeTimeoutMs"].get<int>());
            fcntl(c.fd, F_SETFL, 0);
            size_t sent = 0;
            while (sent < response.size()) {
              auto nsend = send(c.fd, response.data() + sent,
                                response.size() - sent, send_flags());
              if (nsend <= 0)
                break;
              sent += nsend;
            }
            done = true;
          }
        }
      }
      if (done) {
        ::close(c.fd);
        clients.erase(clients.begin() + i);
      }
    }
    if (fds[1].revents & POLLIN) {
      sockaddr_in remote{};
      socklen_t n = sizeof remote;
      int fd = accept(server_, reinterpret_cast<sockaddr *>(&remote), &n);
      if (fd >= 0) {
        if (clients.size() >= 128)
          ::close(fd);
        else {
          fcntl(fd, F_SETFL, O_NONBLOCK);
          clients.push_back(
              {fd,
               inet_ntoa(remote.sin_addr),
               {},
               mesh_now() + config_["probeTimeoutMs"].get<int>() * 2});
        }
      }
    }
  }
  for (auto &c : clients)
    ::close(c.fd);
}
void MeshTransport::close() {
  closed_ = true;
  if (worker_.joinable())
    worker_.join();
  std::lock_guard lock(send_mutex_);
  if (udp_ >= 0)
    ::close(std::exchange(udp_, -1));
  if (server_ >= 0)
    ::close(std::exchange(server_, -1));
}
} // namespace kinopio::detail
