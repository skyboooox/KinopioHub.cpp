#pragma once
#include "mesh.hpp"
#include <atomic>
#include <functional>
#include <mutex>
#include <set>
#include <thread>
namespace kinopio::detail {
Json mesh_config(const Json &);
std::string mesh_digest(const std::string &), mesh_host_id();
bool mesh_valid_id(const Json &), mesh_valid_member(const Json &);
Json mesh_sign(const Json &, const std::string &),
    mesh_verify(const Json &, const Json &);
double mesh_now();
std::vector<std::string> mesh_ipv4();
bool mesh_reachable(const std::string &, int, int);
Json mesh_probe(const std::string &, int, const Json &, int);
Json mesh_uplink(const Json &, int);
class MeshTransport {
public:
  using Callback = std::function<Json(const Json &, const std::string &, bool)>;
  MeshTransport(const Json &, Callback);
  ~MeshTransport();
  int port = 0;
  void announce(const Json &);
  void close();

private:
  Json config_;
  Callback callback_;
  int udp_ = -1, server_ = -1;
  std::atomic<bool> closed_{false};
  std::thread worker_;
  std::set<std::string> interfaces_;
  std::mutex send_mutex_;
  void refresh();
  void run();
};
class MeshElection {
public:
  MeshElection(std::string id, int minimum)
      : id_(std::move(id)), minimum_(minimum) {}
  Json evaluate(std::vector<Json>, double);

private:
  std::string id_, incumbent_, challenger_;
  int minimum_, rounds_ = 0;
  double since_ = 0;
};
class MeshLoad {
public:
  Json sample();

private:
  double all_ = 0, idle_ = 0, cpu_ = 0, memory_ = 0;
};
} // namespace kinopio::detail
