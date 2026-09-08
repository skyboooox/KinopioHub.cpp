#include "broker.hpp"
#include "broker_download.hpp"
#include "endpoint.hpp"
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <netinet/in.h>
#include <signal.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
extern char **environ;
#include "transport.hpp"
#include <cassert>
#include <chrono>
#include <iostream>
using namespace kinopio;
using namespace kinopio::detail;
struct TestServer {
  std::string directory, url;
  pid_t pid = -1;
  TestServer(bool first, bool permissions = false) {
    namespace fs = std::filesystem;
    directory =
        (fs::temp_directory_path() / "kinopio-tls-test-XXXXXX").string();
    if (!mkdtemp(directory.data()))
      throw std::runtime_error("mkdtemp failed");
    auto fixtures = fs::path(__FILE__).parent_path() / "fixtures";
    auto cert = fs::absolute(fixtures / "tls-cert.pem").string();
    auto key = fs::absolute(fixtures / "tls-key.pem").string();
    Json config = {
        {"host", "127.0.0.1"},
        {"port", -1},
        {"ports_file_dir", directory},
        {"tls",
         {{"cert_file", cert}, {"key_file", key}, {"handshake_first", first}}}};
    if (permissions) {
      Json user = {{"user", "limited"}, {"password", "secret"}};
      user["permissions"] = {{"publish", Json::array({"allowed"})},
                             {"subscribe", Json::array({"allowed"})}};
      config["authorization"]["users"] = Json::array({user});
    }
    auto file = directory + "/config.json";
    {
      std::ofstream out(file);
      out << config.dump();
    }
    auto binary = broker_binary(Json::object());
    char *args[] = {binary.data(), const_cast<char *>("-c"), file.data(),
                    nullptr};
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(&actions, 1, "/dev/null", O_WRONLY, 0);
    posix_spawn_file_actions_addopen(&actions, 2, "/dev/null", O_WRONLY, 0);
    int code =
        posix_spawn(&pid, binary.c_str(), &actions, nullptr, args, environ);
    posix_spawn_file_actions_destroy(&actions);
    if (code)
      throw std::runtime_error("Cannot start TLS test server");
    for (int i = 0; i < 200; ++i) {
      for (auto &entry : fs::directory_iterator(directory))
        if (entry.path().extension() == ".ports") {
          try {
            std::ifstream in(entry.path());
            Json ports;
            in >> ports;
            url = "tls://127.0.0.1:" + endpoint(ports.at("nats").at(0)).port;

            return;
          } catch (...) {
          }
        }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    stop();
    throw std::runtime_error("TLS server startup timeout");
  }
  void stop() {
    if (pid > 0) {
      kill(pid, SIGKILL);
      waitpid(pid, nullptr, 0);
      pid = -1;
    }
    std::filesystem::remove_all(directory);
  }
  ~TestServer() { stop(); }
};
int main() {
  auto broker = start_managed_broker(Json::object());
  {
    Transport a, b;
    a.connect(broker->url, Json::object(), 3000);
    b.connect(broker->url, Json::object(), 3000);
    b.subscribe("test.transport");
    b.flush(1000);
    a.publish("test.transport", std::string("x\0y", 3), "reply");
    a.flush(1000);
    auto m = b.next(1000);
    assert(m && m->data == std::string("x\0y", 3) && m->reply == "reply");
    b.unsubscribe("test.transport");
    b.flush(1000);
    a.publish("test.transport", "ignored");
    a.flush(1000);
    assert(!b.next(100));
    a.subscribe("_INBOX.kinopio_transport_absent");
    a.flush(1000);
    a.publish("kinopio_transport_absent", "",
              "_INBOX.kinopio_transport_absent");
    a.flush(1000);
    assert(!a.next(100));
    a.close();
    b.close();
    assert(!a.connected());
  }
  for (int i = 0; i < 20; ++i) {
    Transport race;
    race.connect(broker->url, Json::object(), 1000);
    race.subscribe("callback.cleanup");
    race.flush(1000);
    for (int j = 0; j < 100; ++j)
      race.publish("callback.cleanup", "pending");
    race.unsubscribe("callback.cleanup");
    race.close();
  }
  auto secured = start_managed_broker({{"token", "secret"}});
  Transport client;
  bool failed = false;
  try {
    client.connect(secured->url, Json::object(), 1000);
  } catch (...) {
    failed = true;
  }
  assert(failed);
  client.connect(secured->url, {{"token", "secret"}}, 3000);
  client.close();
  auto start = std::chrono::steady_clock::now();
  failed = false;
  try {
    client.connect("nats://127.0.0.1:1", Json::object(), 200);
  } catch (...) {
    failed = true;
  }
  assert(failed);
  assert(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
  {
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    assert(listener >= 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    assert(bind(listener, reinterpret_cast<sockaddr *>(&address),
                sizeof address) == 0);
    assert(listen(listener, 1) == 0);
    socklen_t length = sizeof address;
    assert(getsockname(listener, reinterpret_cast<sockaddr *>(&address),
                       &length) == 0);
    std::thread stalled([listener] {
      int socket = accept(listener, nullptr, nullptr);
      if (socket >= 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(400));
        ::close(socket);
      }
    });
    auto begin = std::chrono::steady_clock::now();
    failed = false;
    try {
      client.connect("nats://127.0.0.1:" +
                         std::to_string(ntohs(address.sin_port)),
                     Json::object(), 100);
    } catch (...) {
      failed = true;
    }
    assert(failed);
    assert(std::chrono::steady_clock::now() - begin <
           std::chrono::milliseconds(300));
    stalled.join();
    ::close(listener);
  }
  for (const auto &unsupported :
       {broker->websocket_url, std::string("wss://localhost:443")}) {
    failed = false;
    try {
      client.connect(unsupported, Json::object(), 1000);
    } catch (const std::exception &e) {
      failed = std::string(e.what()).find("does not support direct WS/WSS") !=
               std::string::npos;
    }
    assert(failed);
  }
  auto ca =
      std::filesystem::absolute(std::filesystem::path(__FILE__).parent_path() /
                                "fixtures/tls-cert.pem")
          .string();
  for (bool first : {false, true}) {
    TestServer server(first);
    Json options = {{"tls", {{"caFile", ca}, {"handshakeFirst", first}}}};
    Transport secure;
    secure.connect(server.url, options, 3000);
    secure.subscribe("secure");
    secure.flush(1000);
    secure.publish("secure", "verified");
    secure.flush(1000);
    assert(secure.next(1000)->data == "verified");
    secure.close();
    failed = false;
    try {
      secure.connect(server.url, {{"tls", {{"handshakeFirst", first}}}}, 1000);
    } catch (...) {
      failed = true;
    }
    assert(failed);
  }
  {
    TestServer server(false, true);
    Transport limited;
    limited.connect(
        server.url,
        {{"tls", {{"caFile", ca}}}, {"user", "limited"}, {"pass", "secret"}},
        2000);
    limited.publish("forbidden", "denied");
    failed = false;
    try {
      limited.flush(1000);
    } catch (...) {
      failed = true;
    }
    assert(failed);
    assert(limited.error().find("Permissions") != std::string::npos);
  }
  std::cout << "Official nats.c TCP/TLS/TLS-first, authentication, flush, "
               "binary payload, "
               "unsubscribe and deadline passed\n";
}
