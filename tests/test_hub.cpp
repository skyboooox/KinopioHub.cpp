#include <atomic>
#include <cassert>
#include <chrono>
#include <kinopio/kinopio.hpp>
#include <thread>
using namespace kinopio;
int main() {
  Hub hub("demo", {{"mesh", false}, {"servers", Json::array()}, {"peerTimeout", 10}});
  auto v = hub.var("devices/battery");
  assert(!v.value());
  v.set(nullptr);
  assert(v.value() && v.value()->is_null());
  std::atomic<int> calls = 0;
  auto stop = v.watch([&](auto, auto) {
    calls++;
    hub.status();
  });
  v.set(80);
  assert(*v.value() == 80);
  v.erase();
  assert(!v.value());
  assert(v.meta()["pending"] == true);
  stop();
  std::thread a([&] {
    for (int i = 0; i < 100; i++)
      v.set(i);
  });
  std::thread b([&] {
    for (int i = 0; i < 100; i++)
      hub.status();
  });
  a.join();
  b.join();
  assert(calls >= 3);
  hub.close();
  bool failed = false;
  try {
    v.set(0);
  } catch (const Error &e) {
    failed = e.code == "CLOSED";
  }
  assert(failed);
  stop();
  Hub other("demo", {{"mesh", false}, {"servers", Json::array()}});
  auto x = other.var("s/x");
  x.set(1);
  auto cancel = x.watch([&](auto, auto) { other.close(); });
  assert(other.status()["connection"] == "closed");
  cancel();

  Hub recursive("demo", {{"mesh", false}, {"servers", Json::array()}});
  auto r = recursive.var("s/r");
  r.set(0);
  Stop self_stop;
  self_stop = r.watch([&](auto value, auto) {
    if (value && *value == 1) {
      self_stop();
      r.set(2);
    }
  });
  r.set(1);
  assert(r.value() == Json(2));
  recursive.close();
  std::optional<Variable> retained;
  Stop retained_stop;
  {
    Hub owner("demo", {{"mesh", false}, {"servers", Json::array()}});
    retained = owner.var("s/v");
    retained->set(3);
    retained_stop = retained->watch([](auto, auto) {});
  }
  assert(!retained->value());
  retained_stop();
  Hub worker_close("demo", {{"mesh", false}, {"servers", Json::array()}, {"peerTimeout", 10}});
  auto w = worker_close.var("s/w");
  auto worker_stop = w.watch([&](auto, auto) { worker_close.close(); });
  for (int i = 0; i < 100 && worker_close.status()["connection"] != "closed";
       i++)
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(worker_close.status()["connection"] == "closed");
  worker_stop();

  for (auto bad :
       {Json{{"selection", false}}, Json{{"selection", {{"cooldownMs", -1}}}},
        Json{{"mesh", nullptr}}, Json{{"servers", "http://localhost"}},
        Json{{"timeout", 0}}}) {
    bool rejected = false;
    try {
      Hub invalid("demo", bad);
    } catch (...) {
      rejected = true;
    }
    assert(rejected);
  }
  for (auto server : {"ws://localhost:8080", "wss://localhost:443"}) {
    bool unsupported = false;
    try {
      Hub invalid("demo", {{"servers", server}, {"mesh", false}});
    } catch (const Error &e) {
      unsupported = e.code == "UNSUPPORTED_TRANSPORT";
    }
    assert(unsupported);
  }
}
