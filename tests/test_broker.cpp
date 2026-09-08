#include "broker.hpp"
#include <cassert>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
using namespace kinopio;
using namespace kinopio::detail;
int main() {
  auto b = start_managed_broker(Json::object());
  assert(b->port > 0 && b->ws_port > 0 && b->pid > 0);
  int pid = b->pid;
  assert(kill(pid, 0) == 0);
  assert(!b->upstream_connected());
  b->close();
  assert(kill(pid, 0) < 0 && errno == ESRCH);
  b->close();
  bool failed = false;
  try {
    start_managed_broker({{"token", "a"}, {"user", "b"}});
  } catch (...) {
    failed = true;
  }
  assert(failed);
  std::stop_source cancel;
  cancel.request_stop();
  failed = false;
  try {
    start_managed_broker(Json::object(), cancel.get_token());
  } catch (...) {
    failed = true;
  }
  assert(failed);
  int report[2];
  assert(pipe(report) == 0);
  auto parent = fork();
  assert(parent >= 0);
  if (parent == 0) {
    ::close(report[0]);
    auto orphan = start_managed_broker({{"token", "private-test-token"}});
    std::string message =
        std::to_string(orphan->pid) + "\n" + orphan->directory + "\n";
    assert(write(report[1], message.data(), message.size()) ==
           static_cast<ssize_t>(message.size()));
    for (;;)
      pause();
  }
  ::close(report[1]);
  pollfd ready{report[0], POLLIN, 0};
  assert(poll(&ready, 1, 10000) > 0);
  char buffer[4096];
  auto count = read(report[0], buffer, sizeof buffer);
  assert(count > 0);
  ::close(report[0]);
  std::string message(buffer, count);
  auto split = message.find('\n');
  auto orphan_pid = std::stoi(message.substr(0, split));
  auto directory = message.substr(split + 1);
  directory.pop_back();
  kill(parent, SIGKILL);
  waitpid(parent, nullptr, 0);
  bool gone = false;
  for (int i = 0; i < 200; ++i) {
    if (kill(orphan_pid, 0) < 0 && errno == ESRCH) {
      gone = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  assert(gone);
  assert(!std::filesystem::exists(directory));
  std::cout << "Broker startup, own-process cleanup, parent SIGKILL watchdog, "
               "cancellation and option validation passed\n";
}
