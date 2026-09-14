#include "broker.hpp"
#include "messaging.hpp"
#include "protocol.hpp"
#include <cassert>
#include <csignal>
#include <future>
#include <iostream>
#include <thread>
#include <unistd.h>
using namespace kinopio;
using namespace kinopio::detail;
using namespace std::chrono_literals;
namespace {
template<class F> void eventually(F f,int timeout=3000) {
  const auto deadline=monotonic()+timeout;
  while(!f() && monotonic()<deadline) std::this_thread::sleep_for(5ms);
  assert(f());
}
struct PausedBroker {
  const int pid;
  bool paused=true;
  explicit PausedBroker(const std::shared_ptr<ManagedBroker> &broker):pid(broker->pid) {
    assert(pid>0);
    if(kill(pid,SIGSTOP)!=0) throw std::runtime_error("Cannot pause owned broker");
  }
  void resume() { if(paused) { kill(pid,SIGCONT); paused=false; } }
  ~PausedBroker() { resume(); }
};
std::shared_ptr<Transport> connection(const std::string &url) {
  auto t=std::make_shared<Transport>(); t->connect(url,Json::object(),1000); return t;
}
void stalled_registration(bool drain) {
  auto broker=start_managed_broker(Json::object());
  Hub hub("paused-registration",{{"mesh",false},{"servers",Json::array({broker->url})},
      {"probeInterval",60000},{"healthInterval",60000}});
  hub.connected();
  PausedBroker paused(broker);
  std::promise<void> started;
  auto registration=std::async(std::launch::async,[&] {
    started.set_value();
    try { auto sub=hub.var("work").sub([](const Json &){}); return std::string("unexpected-ready"); }
    catch(const Error &e) { return e.code; }
  });
  started.get_future().wait();
  if(registration.wait_for(80ms)!=std::future_status::timeout) throw std::runtime_error("Registration did not wait for PONG");
  const auto statusStart=monotonic();
  const auto pendingStatus=hub.status();
  const auto statusElapsed=monotonic()-statusStart;
  const auto before=monotonic();
  if(drain) {
    try { hub.drain(80); throw std::runtime_error("Drain unexpectedly succeeded with broker paused"); }
    catch(const Error &e) { assert(e.code=="DRAIN_TIMEOUT"); }
  } else hub.close();
  const auto elapsed=monotonic()-before;
  paused.resume();
  assert(registration.wait_for(500ms)==std::future_status::ready);
  const auto error=registration.get();
  assert(error=="DISCONNECTED" || error=="CLOSED" || error=="DRAINING");
  assert(statusElapsed<500 && pendingStatus["messaging"]["subscriptions"]==1);
  std::cerr<<"Shutdown elapsed "<<elapsed<<" ms\n";
  assert(elapsed<500);
  assert(hub.status()["messaging"]["phase"]=="closed");
  assert(hub.status()["messaging"]["subscriptions"]==0);
  hub.close(); broker->close();
}
void stalled_activation() {
  auto broker=start_managed_broker(Json::object());
  auto old=connection(broker->url), next=connection(broker->url);
  auto manager=std::make_shared<Messaging>("activation"); manager->start(); manager->activate(old);
  auto sub=manager->subscribe("event",{},[](const Json &,const MessageContext &){},{});
  manager->retire();
  PausedBroker paused(broker);
  auto activation=std::async(std::launch::async,[&] {
    try { manager->activate(next); return std::string("unexpected-active"); }
    catch(const Error &e) { return e.code; }
  });
  if(activation.wait_for(80ms)!=std::future_status::timeout) throw std::runtime_error("Activation did not wait for PONG");
  const auto before=monotonic();
  manager->close();
  const auto elapsed=monotonic()-before;
  paused.resume();
  assert(activation.wait_for(500ms)==std::future_status::ready);
  const auto error=activation.get();
  assert(error=="CLOSED" || error=="DISCONNECTED");
  std::cerr<<"Shutdown elapsed "<<elapsed<<" ms\n";
  assert(elapsed<500);
  assert(manager->status()["phase"]=="closed" && !sub.ready());
  old->close(); broker->close();
}
void superseded_activation() {
  auto broker=start_managed_broker(Json::object());
  auto old=connection(broker->url), next=connection(broker->url);
  auto manager=std::make_shared<Messaging>("superseded"); manager->start(); manager->activate(old);
  std::atomic<int> events=0;
  auto sub=manager->subscribe("event",{},[&](const Json &,const MessageContext &){++events;},{});
  manager->retire();
  PausedBroker paused(broker);
  auto first=std::async(std::launch::async,[&] {
    try { manager->activate(next); return std::string("unexpected-active"); }
    catch(const Error &e) { return e.code; }
  });
  if(first.wait_for(80ms)!=std::future_status::timeout) throw std::runtime_error("First activation did not wait for PONG");
  const auto before=monotonic();
  manager->retire(0);
  const auto elapsed=monotonic()-before;
  auto replacement=std::async(std::launch::async,[&] { manager->activate(old); });
  if(replacement.wait_for(80ms)!=std::future_status::timeout) throw std::runtime_error("Replacement activation did not wait for PONG");
  paused.resume();
  assert(first.get()=="DISCONNECTED"); replacement.get();
  assert(elapsed<500 && sub.ready());
  old->message_publish(message_subject("superseded","event"),"1","",{});
  old->flush(1000); eventually([&]{return events==1;});
  assert(manager->status()["subscriptions"]==1);
  sub.unsubscribe(); manager->close(); old->close(); next->close(); broker->close();
}
void forced_handoff() {
  auto broker=start_managed_broker(Json::object());
  auto old=connection(broker->url), next=connection(broker->url);
  auto manager=std::make_shared<Messaging>("handoff"); manager->start(); manager->activate(old);
  Hub peer("handoff",{{"mesh",false},{"servers",Json::array({broker->url})},{"probeInterval",60000}}); peer.connected();
  std::mutex handles;
  DeferredReply held;
  int calls=0;
  auto sub=manager->subscribe("work",{},{},{},[&](const Json &,const HandleContext &,DeferredReply reply) {
    std::lock_guard l(handles); ++calls; held=std::move(reply);
  });
  auto pending=peer.var("work").req();
  eventually([&] { std::lock_guard l(handles); return calls==1; });
  auto retiring=std::async(std::launch::async,[&] { manager->retire(1000); });
  eventually([&]{ return manager->status()["phase"]=="handoff"; });
  { std::lock_guard l(handles); assert(held.complete("old-connection")); }
  assert(pending.get()=="old-connection"); retiring.get();
  assert(!sub.ready());
  // Keep the old physical connection open: success below proves old interest
  // was removed, rather than relying on closing its transport.
  try { peer.var("work").req().get(); assert(false); }
  catch(const Error &e) { assert(e.code=="NO_RESPONDERS"); }
  manager->activate(next); assert(sub.ready());
  auto fresh=peer.var("work").req();
  eventually([&] { std::lock_guard l(handles); return calls==2; });
  DeferredReply stale;
  { std::lock_guard l(handles); stale=held; }
  manager->retire(40);
  { std::lock_guard l(handles); assert(!stale.complete("too-late")); }
  eventually([&]{ return sub.status()["inFlightHandlers"]==0; });
  fresh.cancel();
  manager->activate(old); assert(sub.ready());
  auto after=peer.var("work").req();
  eventually([&] { std::lock_guard l(handles); return calls==3; });
  { std::lock_guard l(handles); assert(held.complete("new-generation")); }
  assert(after.get()=="new-generation");
  // Pending outgoing operations fail once on retire, and late responses cannot
  // revive them or migrate their inbox to the next connection.
  auto responder=connection(broker->url);
  std::string inbox;
  responder->message_subscribe("remote",message_subject("handoff","remote"),"",[&](Message message) {
    std::lock_guard l(handles); inbox=message.reply;
  });
  responder->flush(1000);
  for(bool cancel:{false,true}) {
    { std::lock_guard l(handles); inbox.clear(); }
    auto state=manager->request("remote",nullptr,{},false);
    auto outgoing=manager->operation<Json>(state,[](const Replies &r){return r.replies.front().data;});
    eventually([&]{ std::lock_guard l(handles); return !inbox.empty(); });
    if(cancel) outgoing.cancel();
    else { manager->retire(1000); manager->activate(next); }
    { std::lock_guard l(handles); responder->message_publish(inbox,"99","",{}); }
    responder->flush(1000);
    try { outgoing.get(); assert(false); } catch(const Error &e) { assert(e.code==(cancel?"CANCELLED":"DISCONNECTED")); }
    assert(outgoing.ready() && outgoing.partialReplies().empty());
    assert(manager->status()["pendingRequests"]==0);
  }
  responder->close();
  manager->close(); old->close(); next->close(); peer.close(); broker->close();
}
}
int main() {
  try {
    stalled_registration(true);
    stalled_registration(false);
    stalled_activation();
    superseded_activation();
    forced_handoff();
    std::cout<<"Held-PONG registration/activation shutdown bounds and forced messaging handoff passed\n";
  } catch(const std::exception &e) {
    std::cerr<<e.what()<<'\n';
    return 1;
  }
}
