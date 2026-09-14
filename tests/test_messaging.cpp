#include "broker.hpp"
#include "messaging.hpp"
#include "protocol.hpp"
#include <atomic>
#include <cassert>
#include <fstream>
#include <iostream>
#include <thread>
using namespace kinopio;
using namespace kinopio::detail;
using namespace std::chrono_literals;
template<class F> void eventually(F f,int ms=3000) {
  auto until=monotonic()+ms;
  while(!f() && monotonic()<until) std::this_thread::sleep_for(5ms);
  assert(f());
}
template<class F> void fails(const std::string &code,F f) {
  try { f(); std::cerr<<"Expected "<<code<<"\n"; assert(false); }
  catch(const Error &e) { if(e.code!=code) std::cerr<<"Expected "<<code<<", got "<<e.code<<": "<<e.what()<<"\n"; assert(e.code==code); }
}
int main() {
  assert(message_subject("工房","sensor.*",true)=="_msg.v1.e5b7a5e688bf.73656e736f72.*");
  assert(message_queue("工房","a..b")=="_q.v1.e5b7a5e688bf.612e2e62");
  fails("INVALID_TOPIC",[]{ message_subject("x","a..b"); });
  fails("INVALID_TOPIC",[]{ message_subject("x","a.>"); });
  fails("INVALID_QUEUE",[]{ message_queue("x","a.*"); });
  Headers headers{{"X-Test","one"},{"x-test","two"}};
  assert(headers.getAll("X-TEST")==std::vector<std::string>({"one","two"}));
  fails("INVALID_HEADERS",[]{ Headers h{{"bad key","x"}}; });
  fails("INVALID_HEADERS",[]{ Headers h{{"ok","bad\rvalue"}}; });
  auto broker=start_managed_broker(Json::object());
  Json options={{"mesh",false},{"servers",Json::array({broker->url})},{"peerTimeout",10}};
  Hub a("messages",options),b("messages",options); a.connected(); b.connected();
  auto state=a.var("sensor.温度");
  assert(!state.get()); assert(state.get(9)==9); state.set(nullptr); assert(state.get(9).is_null());
  state.set(false); assert(state.get(9)==false); state.set(0); assert(state.get(9)==0); state.erase(); assert(state.get(9)==9);
  std::atomic<int> watched=0; auto stop=state.watchValue([&](auto) { ++watched; }); state.set(23); stop(); assert(watched>0);
  SubscribeOptions invalidQueue; invalidQueue.queue=""; fails("INVALID_QUEUE",[&] { b.var("invalid-queue").sub([](const Json &) {},invalidQueue); });
  std::atomic<int> events=0; std::mutex observed; Json last; Headers seen;
  auto sub=b.var("sensor.*").sub([&](const Json &data,const MessageContext &ctx) {
    assert(ctx.topic=="sensor.温度"); std::lock_guard l(observed); last=data; seen=ctx.headers; ++events;
  });
  state.pub(24,{headers}); a.flush(); eventually([&]{return events==1;});
  { std::lock_guard l(observed); assert(last==24); assert(seen.getAll("x-test")==headers.getAll("x-test")); }
  assert(state.get()==23); assert(!b.var("sensor.*").get());
  fails("INVALID_TOPIC",[&]{ b.var("sensor.*").pub(0); });
  auto handler=b.var("lamp").handle([](const Json &data,HandleContext &ctx) { ctx.replyHeaders=Headers{{"X-Test","  first  "},{"x-test","second"}}; return data; });
  assert(a.var("lamp").req().get().is_null());
  auto reply=a.var("lamp").requestDetails({{"on",true}}).get(); assert(reply.data["on"]==true); assert(reply.headers.getAll("X-Test")==std::vector<std::string>({"first","second"}));
  auto many=b.var("multi").sub([](const Json &,const MessageContext &ctx) { ctx.reply(1); ctx.reply(2); ctx.reply(3); });
  RequestOptions three; three.maxReplies=3;
  auto replies=a.var("multi").requestManyDetails(nullptr,three).get(); assert(replies.replies.size()==3 && replies.reason=="maxReplies");
  RequestOptions shortWindow; shortWindow.timeout=100;
  auto silent=b.var("silent").sub([](const Json &) {});
  assert(a.var("silent").requestMany(nullptr,shortWindow).get().empty());
  fails("TIMEOUT",[&]{ a.var("silent").req(nullptr,shortWindow).get(); });
  fails("NO_RESPONDERS",[&]{ a.var("absent").req().get(); });
  auto cancelled=a.var("silent").req(); cancelled.cancel(); fails("CANCELLED",[&]{ cancelled.get(); });
  Transport raw; raw.connect(broker->url,Json::object(),1000);
  raw.message_subscribe("invalid",message_subject("messages","invalid"),"",[&](Message m) { raw.message_publish(m.reply,"not-json","",{}); });
  raw.message_subscribe("partial",message_subject("messages","partial"),"",[&](Message m) { raw.message_publish(m.reply,"1","",{}); raw.message_publish(m.reply,"not-json","",{}); });
  raw.message_subscribe("oversize",message_subject("messages","oversize"),"",[&](Message m) { raw.message_publish(m.reply,std::string(65537,'1'),"",{}); });
  raw.flush(1000);
  fails("INVALID_MESSAGE",[&]{ a.var("invalid").req().get(); });
  fails("MESSAGE_TOO_LARGE",[&]{ a.var("oversize").req().get(); });
  auto partial=a.var("partial").requestMany();
  try { partial.get(); assert(false); } catch(const RequestError &e) { assert(e.code=="INVALID_MESSAGE" && e.partialReplies.size()==1 && e.partialReplies.front().data==1); }
  assert(partial.partialReplies().size()==1);
  RequestOptions small; small.maxBytes=70;
  auto overflow=a.var("multi").requestMany(nullptr,small);
  try { overflow.get(); assert(false); } catch(const RequestError &e) { assert(e.code=="BUFFER_OVERFLOW" && e.partialReplies.size()==1); }
  raw.close();
  std::atomic<int> queueCount=0; SubscribeOptions queue; queue.queue="workers.a..b";
  auto q1=b.var("queued").handle([&](const Json &) { ++queueCount; return 1; },queue);
  auto q2=b.var("queued").handle([&](const Json &) { ++queueCount; return 2; },queue);
  for(int i=0;i<10;++i) a.var("queued").req().get(); assert(queueCount==10);
  std::atomic<bool> blockedWait=false,blockedDrain=false;
  auto reentry=b.var("reentry").handle([&](const Json &) {
    fails("BLOCKING_IN_HANDLER",[&]{ b.var("lamp").req().get(); }); blockedWait=true;
    fails("DRAIN_IN_HANDLER",[&]{ b.drain(); }); blockedDrain=true; return true;
  });
  assert(a.var("reentry").req().get()==true); assert(blockedWait && blockedDrain);
  std::mutex deferredMutex; DeferredReply deferred;
  auto dh=b.var("deferred").handleDeferred([&](const Json &,const HandleContext &,DeferredReply handle) { std::lock_guard l(deferredMutex); deferred=handle; });
  auto operation=a.var("deferred").req(); eventually([&]{ return dh.status()["inFlightHandlers"]==1; });
  { std::lock_guard l(deferredMutex); assert(deferred.complete(42)); assert(!deferred.complete(43)); }
  assert(operation.get()==42);
  std::atomic<bool> release=false,entered=false;
  SubscribeOptions tiny; tiny.maxPendingMessages=2;
  auto slow=b.var("slow").sub([&](const Json &) { entered=true; while(!release) std::this_thread::sleep_for(5ms); },tiny);
  a.var("slow").pub(1); eventually([&]{return entered.load();});
  for(int i=0;i<40;++i) a.var("slow").pub(i);
  a.flush(); eventually([&]{return slow.status()["droppedMessages"].get<int>()>0 || slow.status()["nativeDroppedMessages"].get<int>()>0;});
  slow.unsubscribe(); assert(slow.status()["inFlightHandlers"]==1); assert(b.status()["messaging"]["inFlightHandlers"]>=1);
  auto before=monotonic(); fails("DRAIN_TIMEOUT",[&]{ b.drain(80); }); assert(monotonic()-before<500);
  release=true; eventually([&]{return slow.status()["inFlightHandlers"]==0;}); b.close();
  a.drain(); a.close();
  Hub drainingClient("drain-pending",options),drainingServer("drain-pending",options);
  drainingClient.connected(); drainingServer.connected();
  std::atomic<bool> accepted=false;
  auto drainResponder=drainingServer.var("work").handle([&](const Json &) { accepted=true; std::this_thread::sleep_for(40ms); return 7; });
  auto drainingRequest=drainingClient.var("work").req(); eventually([&]{ return accepted.load(); });
  std::thread serviceDrain([&] { drainingServer.drain(1000); });
  drainingClient.drain(1000); serviceDrain.join(); assert(drainingRequest.get()==7);
  drainingClient.close(); drainingServer.close();
  broker->close();
  std::cout<<"Messaging headers, state isolation, typed requests, native queue groups, cancellation, deferred replies, bounded slow handlers and drain passed\n";
}
