#include "messaging.hpp"
#include "state.hpp"
#include <algorithm>
#include <cctype>
namespace kinopio {
namespace {
std::string lower(std::string value) { for (auto &c:value) if(c >= 'A' && c <= 'Z') c += 'a'-'A'; return value; }
}
Headers::Headers(std::initializer_list<Entry> entries) { for (auto &[k,v]:entries) add(k,v); }
Headers::Headers(const Json &input) {
  if (input.is_null()) return;
  if (!input.is_object()) throw Error("INVALID_HEADERS", "Headers must be an object");
  for (auto &[key,value]:input.items()) {
    if (value.is_string()) add(key,value.get<std::string>());
    else if (value.is_array()) for (auto &item:value) {
      if (!item.is_string()) throw Error("INVALID_HEADERS","Header values must be strings");
      add(key,item.get<std::string>());
    } else throw Error("INVALID_HEADERS","Header values must be strings");
  }
}
void Headers::add(std::string key, std::string value) {
  const std::string special = "!#$%&'*+-.^_`|~";
  if (key.empty() || std::any_of(key.begin(),key.end(),[&](unsigned char c) {
      return !((c>='0' && c<='9') || (c>='A' && c<='Z') || (c>='a' && c<='z') || special.find(c)!=std::string::npos); }) ||
      std::any_of(value.begin(),value.end(),[](unsigned char c) { return c<32 || c>126; }))
    throw Error("INVALID_HEADERS", "Headers require ASCII token names and visible ASCII values");
  if (entries_.size() >= 32 || bytes() + key.size() + value.size() + 4 + (entries_.empty()?12:0) > 4096)
    throw Error("MESSAGE_TOO_LARGE", "Header limit exceeded");
  entries_.emplace_back(std::move(key),std::move(value));
}
size_t Headers::bytes() const { size_t n=entries_.empty()?0:12; for(auto &[k,v]:entries_) n+=k.size()+v.size()+4; return n; }
std::vector<std::string> Headers::getAll(const std::string &key) const {
  std::vector<std::string> result; for(auto &[k,v]:entries_) if(lower(k)==lower(key)) result.push_back(v); return result;
}
std::optional<std::string> Headers::get(const std::string &key) const { auto values=getAll(key); return values.empty()?std::nullopt:std::optional(values.front()); }
void MessageContext::reply(const Json &data, MessageOptions options) const {
  if(!reply_) throw Error("NO_REPLY_SUBJECT","Message has no reply subject");
  reply_(data,std::move(options));
}
bool DeferredReply::complete(const Json &data, MessageOptions options) const { return complete_ && complete_(data,std::move(options),false); }
bool DeferredReply::cancel() const { return complete_ && complete_(nullptr,{},true); }
}
namespace kinopio::detail {
namespace {
thread_local const Messaging *message_callback = nullptr;
constexpr size_t nativeBytes = 73728, totalBytes = 8*1048576, totalMessages = 4096;
Json parse(const Message &m) {
  if (!m.error.empty()) throw Error(m.error,"Invalid message headers");
  if (m.no_responders) throw Error("NO_RESPONDERS", "No responders");
  if (m.data.size()>65536 || m.headers.bytes()>4096) throw Error("MESSAGE_TOO_LARGE","Message limit exceeded");
  try { return valid_value(Json::parse(m.data)); }
  catch (const Error &e) { throw Error(e.code=="MESSAGE_TOO_LARGE"?e.code:"INVALID_MESSAGE","Invalid JSON message"); }
  catch (...) { throw Error("INVALID_MESSAGE","Invalid JSON message"); }
}
std::string decode_topic(const std::string &subject, const std::string &ns) {
  const auto prefix = "_msg.v1."+token(ns)+".";
  if (!subject.starts_with(prefix)) throw Error("INVALID_TOPIC","Message namespace mismatch");
  std::string result; auto input=subject.substr(prefix.size());
  for(size_t i=0;i<input.size();) {
    if(input[i]=='.') { result+='.'; ++i; continue; }
    auto hex=[](char c)->int { if(c>='0'&&c<='9')return c-'0'; if(c>='a'&&c<='f')return c-'a'+10; return -1; };
    if(i+1>=input.size() || hex(input[i])<0 || hex(input[i+1])<0) throw Error("INVALID_TOPIC","Invalid message subject");
    result+=char(hex(input[i])*16+hex(input[i+1])); i+=2;
  }
  if(message_subject(ns,result)!=subject) throw Error("INVALID_TOPIC","Invalid message subject");
  return result;
}
}
void check_message_wait() {
  extern thread_local int callback_depth;
  if(message_callback || callback_depth) throw Error("BLOCKING_IN_HANDLER","Blocking waits are forbidden in callbacks");
}
std::string message_subject(const std::string &ns,const std::string &name,bool pattern) {
  try { token(name); } catch(...) { throw Error("INVALID_TOPIC","Invalid message name"); }
  std::string result="_msg.v1."+token(ns);
  for(size_t begin=0;begin<=name.size();) {
    auto end=name.find('.',begin); if(end==std::string::npos) end=name.size();
    auto part=name.substr(begin,end-begin);
    if(part.empty()) throw Error("INVALID_TOPIC","Empty topic segment");
    if(part.find_first_of("*>")!=std::string::npos) {
      if(!pattern || (part!="*" && !(part==">" && end==name.size()))) throw Error("INVALID_TOPIC","Invalid topic wildcard");
      result+="."+part;
    } else result+="."+token(part);
    if(end==name.size()) break;
    begin=end+1;
  }
  return result;
}
std::string message_queue(const std::string &ns,const std::string &name) {
  try { if(name.find_first_of("*>")!=std::string::npos) throw Error("INVALID_QUEUE","Queue cannot contain wildcards"); return "_q.v1."+token(ns)+"."+token(name); }
  catch(...) { throw Error("INVALID_QUEUE","Invalid queue name"); }
}
Messaging::~Messaging() { if(worker.joinable()) { if(worker.get_id()==std::this_thread::get_id()) worker.detach(); else worker.join(); } }
void Messaging::start() { worker=std::thread([self=shared_from_this()] { self->run(); }); }
void Messaging::check() const {
  if(closed) throw Error("CLOSED","Hub is closed");
  if(phase=="draining") throw Error("DRAINING","Hub is draining");
  if(phase!="active" || !transport || !transport->connected()) throw Error("DISCONNECTED","No active connection");
}
void Messaging::publish(const std::string &name,const Json &data,MessageOptions options) {
  auto subject=message_subject(namespace_name,name); auto payload=json_stringify(valid_value(data));
  std::lock_guard l(mutex); check(); transport->message_publish(subject,payload,"",options.headers);
}
void Messaging::registerSub(const std::shared_ptr<MessageSubscription> &sub) {
  auto weak=weak_from_this(); auto gen=generation;
  sub->generation=gen;
  transport->message_subscribe(sub->id,sub->subject,sub->queue,[weak,sub,gen](Message m) {
    if(auto self=weak.lock()) self->receive(sub,std::move(m),gen);
  },static_cast<int>(sub->nativeMessages),static_cast<int>(sub->nativeBytes));
  sub->registered=true;
}
Subscription Messaging::subscribe(const std::string &name,SubscribeOptions options,
    std::function<void(const Json &,const MessageContext &)> event,
    std::function<Json(const Json &,HandleContext &)> handler,
    std::function<void(const Json &,const HandleContext &,DeferredReply)> deferred) {
  check_message_wait();
  auto sub=std::make_shared<MessageSubscription>();
  sub->id="message:"+uuid(); sub->subject=message_subject(namespace_name,name,true);
  if(options.queue) sub->queue=message_queue(namespace_name,*options.queue);
  if(options.maxPendingMessages<2 || options.maxPendingMessages>256 || options.maxPendingBytes<3 || options.maxPendingBytes>1048576)
    throw Error("INVALID_OPTIONS","Subscription limits must be positive and no greater than defaults");
  sub->nativeMessages=std::min<size_t>(16,options.maxPendingMessages/2);
  sub->nativeBytes=std::min<size_t>(nativeBytes,options.maxPendingBytes/3);
  sub->limits=options; sub->event=std::move(event); sub->handler=std::move(handler); sub->deferred=std::move(deferred); sub->owner=shared_from_this();
  std::unique_lock l(mutex); check();
  if(subscriptions.size()>=128 || pendingBytes+reservedBytes()+sub->nativeBytes*2>totalBytes)
    throw Error("BUFFER_OVERFLOW","Subscription/native receive budget exceeded");
  subscriptions.emplace(sub->id,sub);
  const auto active=transport;
  const auto gen=generation;
  try {
    registerSub(sub);
    l.unlock();
    active->flush(3000);
    l.lock();
    check();
    if(transport!=active || generation!=gen || !sub->accepting || !sub->registered)
      throw Error("DISCONNECTED","Subscription connection changed during readiness");
    sub->initializing=false;
    sub->ready=true;
  } catch(...) {
    if(!l.owns_lock()) l.lock();
    // Drain already owns accepted native and SDK deliveries, even when the
    // registration's readiness wait has not returned to its caller yet.
    if(!closed && phase=="draining" && transport==active && generation==gen) {
      sub->accepting=false; sub->initializing=false; sub->ready=false;
      throw;
    }
    // A delayed PONG/failure belongs only to this initial registration.
    // Never remove a subscription on a replacement transport.
    if(sub->generation==gen) {
      active->message_unsubscribe(sub->id);
      sub->accepting=false; sub->registered=false; sub->ready=false;
      sub->initializing=false; sub->valid=false; sub->draining=false; sub->nativeDraining=false;
      pendingMessages-=sub->messages.size(); pendingBytes-=sub->bytes;
      dropped+=sub->messages.size(); sub->dropped+=sub->messages.size();
      sub->messages.clear(); sub->bytes=0;
      if(!sub->running && subscriptions.erase(sub->id)) nativeDropped+=sub->nativeDropped;
      cv.notify_all();
    }
    throw;
  }
  Subscription result; result.state_=sub;
  result.lifetime_ = std::shared_ptr<void>(new int(0), [weak=weak_from_this(),sub](void *p) {
    delete static_cast<int *>(p); if(auto owner=weak.lock()) owner->stop(sub,false);
  });
  return result;
}
void Messaging::receive(const std::shared_ptr<MessageSubscription> &sub,Message message,size_t gen) {
  std::lock_guard l(mutex);
  if(closed || (!sub->accepting && !sub->draining) || !sub->registered || generation!=gen) return;
  auto bytes=message.bytes();
  if(sub->messages.size()+(sub->running?1:0)>=sub->limits.maxPendingMessages-sub->nativeMessages ||
     sub->bytes+sub->runningBytes+bytes>sub->limits.maxPendingBytes-sub->nativeBytes*2 || pendingMessages+reservedMessages()>=totalMessages ||
     pendingBytes+bytes+reservedBytes()>totalBytes) {
    ++sub->dropped; ++dropped; cv.notify_all(); return;
  }
  sub->bytes+=bytes; pendingBytes+=bytes; ++pendingMessages;
  sub->messages.push_back(std::move(message));
  sub->highMessages=std::max(sub->highMessages,sub->messages.size()); sub->highBytes=std::max(sub->highBytes,sub->bytes);
  cv.notify_all();
}
void Messaging::reply(const std::shared_ptr<MessageSubscription> &sub,const std::shared_ptr<bool> &valid,size_t gen,
                      const std::string &subject,const Json &data,MessageOptions options) {
  auto payload=json_stringify(valid_value(data));
  std::lock_guard l(mutex);
  if(subject.empty()) throw Error("NO_REPLY_SUBJECT","Message has no reply subject");
  if(!*valid || !sub->valid || gen!=generation || !transport || !transport->connected() || closed)
    throw Error("DISCONNECTED","Reply context is no longer active");
  transport->message_publish(subject,payload,"",options.headers);
}
void Messaging::release(const std::shared_ptr<MessageSubscription> &sub) {
  pendingBytes-=sub->runningBytes; --pendingMessages; --inflight;
  sub->runningBytes=0; sub->running=false;
  if(!sub->accepting && !sub->draining && sub->messages.empty()) { nativeDropped+=sub->nativeDropped; subscriptions.erase(sub->id); }
  cv.notify_all();
}
void Messaging::reportError(const std::string &code,const std::string &message) {
  if(auto s=state.lock()) s->error(Error(code,message));
}
void Messaging::dispatch(const std::shared_ptr<MessageSubscription> &sub,Message message) {
  auto valid=std::make_shared<bool>(true); auto self=shared_from_this(); auto gen=sub->generation;
  bool deferred=false;
  auto callbackDone=std::make_shared<bool>(false);
  auto completed=std::make_shared<bool>(false);
  message_callback=this;
  try {
    auto data=parse(message); auto topic=decode_topic(message.subject,namespace_name);
    if(sub->handler || sub->deferred) {
      if(!message.reply.empty()) {
        HandleContext context{topic,message.headers,{}};
        if(sub->deferred) {
          DeferredReply handle;
          handle.complete_=[self,sub,valid,callbackDone,completed,gen,subject=message.reply](const Json &data,MessageOptions options,bool cancel) {
            {
              std::lock_guard l(self->mutex); if(!*valid) return false;
              *valid=false;
              if(!sub->valid || gen!=self->generation || self->closed || !self->transport || !self->transport->connected()) { *completed=true; if(*callbackDone) self->release(sub); return false; }
            }
            bool accepted=true;
            try {
              if(!cancel) {
                auto payload=json_stringify(valid_value(data));
                std::lock_guard l(self->mutex);
                if(gen==self->generation && sub->valid && self->transport && self->transport->connected())
                  self->transport->message_publish(subject,payload,"",options.headers);
                else accepted=false;
              }
            } catch(...) { std::lock_guard l(self->mutex); *completed=true; if(*callbackDone) self->release(sub); throw; }
            std::lock_guard l(self->mutex); *completed=true; if(*callbackDone) self->release(sub); return accepted;
          };
          handle.lifetime_=std::shared_ptr<void>(new int(0),[complete=handle.complete_](void *p) {
            delete static_cast<int *>(p); try { complete(nullptr,{},true); } catch(...) {}
          });
          deferred=true;
          sub->deferred(data,context,handle);
        } else { auto response=sub->handler(data,context); reply(sub,valid,gen,message.reply,response,{context.replyHeaders}); }
      }
    } else {
      MessageContext context; context.topic=topic; context.headers=message.headers;
      context.reply_=[self,sub,valid,gen,subject=message.reply](const Json &data,MessageOptions options) { self->reply(sub,valid,gen,subject,data,std::move(options)); };
      sub->event(data,context);
    }
  } catch(const std::exception &e) {
    reportError("HANDLER_ERROR",e.what());
    if(deferred) { std::lock_guard l(mutex); if(*valid) { *valid=false; *completed=true; } }
  } catch(...) { reportError("HANDLER_ERROR","Handler failed"); if(deferred) { std::lock_guard l(mutex); if(*valid) { *valid=false; *completed=true; } } }
  message_callback=nullptr;
  { std::lock_guard l(mutex); *callbackDone=true; if(!deferred || *completed) { *valid=false; release(sub); } }
}
void Messaging::stop(const std::shared_ptr<MessageSubscription> &sub,bool drain) {
  std::lock_guard l(mutex);
  sub->accepting=false; sub->draining=drain; sub->ready=false;
  if(sub->registered && transport) {
    if(drain) {
      transport->message_drain(sub->id,5000); sub->nativeDraining=true;
    } else {
      sub->nativeDropped+=transport->message_dropped(sub->id);
      transport->message_unsubscribe(sub->id); sub->registered=false; sub->ready=false; sub->nativeDraining=false;
    }
  }
  if(!drain) {
    dropped+=sub->messages.size(); sub->dropped+=sub->messages.size();
    pendingMessages-=sub->messages.size(); pendingBytes-=sub->bytes; sub->messages.clear(); sub->bytes=0;
    if(!sub->running && subscriptions.erase(sub->id)) nativeDropped+=sub->nativeDropped;
  }
  cv.notify_all();
}
void Messaging::finish(const std::shared_ptr<RequestState> &r,std::string code,std::string reason) {
  if(r->done) return;
  r->done=true;
  if(transport) transport->message_unsubscribe(r->id);
  requests.erase(r->id); pendingBytes-=r->bytes; pendingMessages-=r->replies.size();
  if(code.empty()) r->promise.set_value({r->replies,std::move(reason)});
  else r->promise.set_exception(std::make_exception_ptr(RequestError(code,"Request ended: "+code,r->replies)));
  cv.notify_all();
}
std::shared_ptr<RequestState> Messaging::request(const std::string &name,const Json &data,RequestOptions options,bool many) {
  auto started=monotonic(); auto subject=message_subject(namespace_name,name); auto payload=json_stringify(valid_value(data));
  if(options.timeout<=0 || !options.maxReplies || options.maxReplies>16 || !options.maxBytes || options.maxBytes>1048576)
    throw Error("INVALID_OPTIONS","Invalid request limits");
  auto r=std::make_shared<RequestState>(); r->id="_INBOX."+uuid(); r->options=options; r->many=many; r->deadline=started+options.timeout;
  std::lock_guard l(mutex); check();
  if(requests.size()>=64 || pendingBytes+reservedBytes()+nativeBytes*2>totalBytes)
    throw Error("BUFFER_OVERFLOW","Pending request/native budget exceeded");
  requests[r->id]=r;
  auto weak=weak_from_this();
  try {
    transport->message_subscribe(r->id,r->id,"",[weak,r](Message m) { if(auto self=weak.lock()) self->response(r,std::move(m)); });
    if(monotonic()>=r->deadline) finish(r,many?"":"TIMEOUT","deadline");
    else transport->message_publish(subject,payload,r->id,options.headers);
  } catch(...) { transport->message_unsubscribe(r->id); requests.erase(r->id); throw; }
  cv.notify_all(); return r;
}
void Messaging::response(const std::shared_ptr<RequestState> &r,Message message) {
  std::lock_guard l(mutex); if(r->done) return;
  if(monotonic()>=r->deadline) { finish(r,r->many?"":"TIMEOUT","deadline"); return; }
  try {
    auto data=parse(message); auto bytes=message.bytes();
    if(r->bytes+bytes>r->options.maxBytes || pendingMessages+reservedMessages()>=totalMessages || pendingBytes+bytes+reservedBytes()>totalBytes)
      throw Error("BUFFER_OVERFLOW","Reply collection budget exceeded");
    r->bytes+=bytes; pendingBytes+=bytes; ++pendingMessages; r->replies.push_back({std::move(data),message.headers});
    if(!r->many || r->replies.size()>=r->options.maxReplies) finish(r,"","maxReplies");
  } catch(const Error &e) { finish(r,e.code); }
}
void Messaging::activate(std::shared_ptr<Transport> t) {
  std::unique_lock l(mutex);
  if(closed) throw Error("CLOSED","Hub is closed");
  if(phase=="draining") throw Error("DRAINING","Hub is draining");
  transport=t;
  const auto gen=++generation;
  std::vector<std::shared_ptr<MessageSubscription>> attached;
  try {
    for(auto &[id,sub]:subscriptions) if(sub->accepting && !sub->running && !sub->initializing) {
      sub->valid=true; registerSub(sub); attached.push_back(sub);
    }
    l.unlock();
    t->flush(3000);
    l.lock();
    if(closed) throw Error("CLOSED","Hub is closed");
    if(phase=="draining") throw Error("DRAINING","Hub is draining");
    if(transport!=t || generation!=gen) throw Error("DISCONNECTED","Activation connection changed during readiness");
    for(auto &sub:attached) if(sub->accepting && sub->registered && sub->generation==gen) sub->ready=true;
    phase="active";
    cv.notify_all();
  } catch(...) {
    if(!l.owns_lock()) l.lock();
    if(!closed && phase=="draining" && transport==t && generation==gen) {
      cv.notify_all();
      throw;
    }
    for(auto &sub:attached) if(sub->generation==gen) {
      t->message_unsubscribe(sub->id); sub->registered=false; sub->ready=false;
    }
    if(transport==t && generation==gen && !closed && phase!="draining") {
      transport.reset(); ++generation; phase="offline";
    }
    cv.notify_all();
    throw;
  }
}
void Messaging::retire(int timeout_ms) {
  std::unique_lock l(mutex); if(closed || phase=="draining") return;
  phase="handoff";
  const auto retiring=transport;
  const auto gen=generation;
  for(auto i=requests.begin();i!=requests.end();) { auto r=(i++)->second; finish(r,"DISCONNECTED"); }
  for(auto &[id,sub]:subscriptions) if(sub->registered && transport) {
    if(timeout_ms>0 && transport->connected()) { transport->message_drain(id,timeout_ms); sub->nativeDraining=true; }
    else { sub->nativeDropped+=transport->message_dropped(id); transport->message_unsubscribe(id); sub->registered=false; sub->ready=false; }
  }
  auto deadline=monotonic()+timeout_ms;
  auto nativePending=[&] { for(auto &[id,sub]:subscriptions) if(sub->nativeDraining) return true; return false; };
  while(!closed && phase=="handoff" && transport==retiring && generation==gen &&
        (pendingMessages || inflight || nativePending()) && monotonic()<deadline)
    cv.wait_for(l,std::chrono::milliseconds(10));
  if(closed || phase!="handoff" || transport!=retiring || generation!=gen) return;
  for(auto &[id,sub]:subscriptions) {
    if(sub->registered && transport) { sub->nativeDropped+=transport->message_dropped(id); transport->message_unsubscribe(id); }
    sub->registered=false; sub->ready=false; sub->nativeDraining=false;
    sub->valid=false; dropped+=sub->messages.size(); sub->dropped+=sub->messages.size();
    pendingMessages-=sub->messages.size(); pendingBytes-=sub->bytes; sub->messages.clear(); sub->bytes=0;
  }
  transport.reset(); ++generation; phase="offline";
}
void Messaging::beginDrain() {
  if(message_callback==this) throw Error("DRAIN_IN_HANDLER","Drain cannot run inside a managed handler");
  check_message_wait();
  std::vector<std::shared_ptr<MessageSubscription>> subs;
  { std::lock_guard l(mutex); if(closed) return; phase="draining"; for(auto &[id,s]:subscriptions) subs.push_back(s); }
  for(auto &s:subs) stop(s,true);
}
void Messaging::awaitDrain(long long deadline) {
  std::unique_lock l(mutex);
  auto nativePending=[&] { for(auto &[id,sub]:subscriptions) if(sub->nativeDraining) return true; return false; };
  while(!closed && (pendingMessages || inflight || !requests.empty() || nativePending())) {
    if(monotonic()>=deadline) throw Error("DRAIN_TIMEOUT","Drain deadline exceeded");
    cv.wait_for(l,std::chrono::milliseconds(std::min<long long>(10,deadline-monotonic())));
  }
}
void Messaging::close() {
  std::vector<std::shared_ptr<MessageSubscription>> retired;
  std::shared_ptr<Transport> closing;
  {
    std::lock_guard l(mutex); if(closed) return; closed=true; phase="closed";
    for(auto i=requests.begin();i!=requests.end();) { auto r=(i++)->second; finish(r,"CLOSED"); }
    for(auto i=subscriptions.begin();i!=subscriptions.end();) {
      auto sub=i->second;
      if(transport && sub->registered) {
        sub->nativeDropped+=transport->message_dropped(sub->id);
        transport->message_unsubscribe(sub->id);
      }
      sub->accepting=false; sub->registered=false; sub->ready=false; sub->valid=false;
      sub->draining=false; sub->nativeDraining=false;
      dropped+=sub->messages.size(); sub->dropped+=sub->messages.size();
      pendingMessages-=sub->messages.size(); pendingBytes-=sub->bytes; sub->messages.clear(); sub->bytes=0;
      if(!sub->running) { nativeDropped+=sub->nativeDropped; retired.push_back(sub); i=subscriptions.erase(i); }
      else ++i;
    }
    closing=std::move(transport); cv.notify_all();
  }
  // During activation this connection may not yet be State::transport. Close
  // it here so the activation worker's retained PONG wait is interrupted too.
  if(closing) closing->close();
}
void Messaging::run() {
  size_t reportedDrops=0;
  long long lastSlow=0;
  while(true) {
    bool reportSlow=false, clearSlow=false;
    std::vector<std::pair<std::shared_ptr<MessageSubscription>,Message>> work;
    std::vector<std::pair<std::shared_ptr<MessageSubscription>,std::shared_ptr<Transport>>> readiness;
    {
      std::unique_lock l(mutex); if(closed) break;
      for(auto i=requests.begin();i!=requests.end();) {
        auto r=(i++)->second;
        if(!transport || !transport->connected()) finish(r,"DISCONNECTED");
        else if(transport->message_dropped(r->id)>0) finish(r,"BUFFER_OVERFLOW");
        else if(monotonic()>=r->deadline) finish(r,r->many?"":"TIMEOUT","deadline");
      }
      for(auto &[id,sub]:subscriptions) {
        if(sub->nativeDraining && transport && transport->message_drained(id)) {
          sub->nativeDropped+=transport->message_dropped(id); transport->message_unsubscribe(id);
          sub->registered=false; sub->ready=false; sub->nativeDraining=false; cv.notify_all();
        }
        if(!sub->running && !sub->messages.empty()) {
          auto m=std::move(sub->messages.front()); sub->messages.pop_front();
          sub->runningBytes=m.bytes(); sub->bytes-=sub->runningBytes; sub->running=true; ++inflight;
          work.emplace_back(sub,std::move(m));
        } else if(!sub->running && sub->accepting && !sub->initializing && !sub->registered && phase=="active") {
          try { sub->valid=true; registerSub(sub); readiness.emplace_back(sub,transport); } catch(...) { sub->valid=false; phase="offline"; }
        }
      }
      size_t observedDrops=dropped+nativeDropped;
      for(auto &[id,sub]:subscriptions) observedDrops+=sub->nativeDropped+(transport && sub->registered?transport->message_dropped(id):0);
      if(observedDrops>reportedDrops && monotonic()-lastSlow>=1000) {
        reportSlow=true; reportedDrops=observedDrops; lastSlow=monotonic();
      } else if(!pendingMessages && lastSlow && monotonic()-lastSlow>=1000) clearSlow=true;
      if(work.empty()) cv.wait_for(l,std::chrono::milliseconds(10));
    }
    if(reportSlow || clearSlow) if(auto s=state.lock()) {
      std::lock_guard l(s->mutex);
      if(reportSlow) { s->current_error=safe_error(Error("SLOW_CONSUMER","Messaging receive budget exceeded"),s->options); s->last_error=s->current_error; }
      else if(s->current_error.is_object() && s->current_error.value("code","")=="SLOW_CONSUMER") s->current_error=nullptr;
    }
    for(auto &[sub,t]:readiness) std::thread([self=shared_from_this(),sub,t,gen=sub->generation] {
      try {
        t->flush(3000);
        std::lock_guard l(self->mutex);
        if(!self->closed && t==self->transport && gen==self->generation && sub->registered) sub->ready=true;
      } catch(...) {
        std::lock_guard l(self->mutex);
        if(t==self->transport && gen==self->generation && sub->registered) { t->message_unsubscribe(sub->id); sub->registered=false; sub->ready=false; }
      }
    }).detach();
    for(auto &[sub,message]:work) std::thread([self=shared_from_this(),sub,message=std::move(message)]() mutable { self->dispatch(sub,std::move(message)); }).detach();
  }
}
size_t Messaging::reservedBytes() const {
  size_t bytes=requests.size()*nativeBytes*2;
  for(auto &[id,sub]:subscriptions) bytes+=sub->nativeBytes*2;
  return bytes;
}
size_t Messaging::reservedMessages() const {
  size_t count=requests.size()*16;
  for(auto &[id,sub]:subscriptions) count+=sub->nativeMessages;
  return count;
}
Json Messaging::status() const {
  std::lock_guard l(mutex); long long native=nativeDropped;
  for(auto &[id,sub]:subscriptions) native+=sub->nativeDropped+(transport && sub->registered?transport->message_dropped(id):0);
  return {{"phase",phase},{"subscriptions",subscriptions.size()},{"pendingRequests",requests.size()},
    {"pendingMessages",pendingMessages},{"pendingBytes",pendingBytes},{"inFlightHandlers",inflight},
    {"droppedMessages",dropped},{"nativeDroppedMessages",native}};
}
Json Messaging::status(const std::shared_ptr<MessageSubscription> &sub) const {
  std::lock_guard l(mutex);
  auto native=sub->nativeDropped+(transport && sub->registered?transport->message_dropped(sub->id):0);
  return {{"ready",sub->ready},{"pendingMessages",sub->messages.size()},{"pendingBytes",sub->bytes},
    {"inFlightHandlers",sub->running?1:0},{"droppedMessages",sub->dropped},{"nativeDroppedMessages",native},
    {"slow",sub->messages.size()+(sub->running?1:0)>=sub->limits.maxPendingMessages-sub->nativeMessages || sub->bytes+sub->runningBytes>=sub->limits.maxPendingBytes-sub->nativeBytes*2},
    {"highWaterMessages",sub->highMessages},{"highWaterBytes",sub->highBytes},
    {"limits",{{"maxPendingMessages",sub->limits.maxPendingMessages},{"maxPendingBytes",sub->limits.maxPendingBytes},
      {"nativePendingMessages",sub->nativeMessages},{"nativePendingBytes",sub->nativeBytes},{"inFlightHandlers",1}}}};
}
}
namespace kinopio {
bool Subscription::ready() const { return status().value("ready",false); }
Json Subscription::status() const { if(state_) if(auto owner=state_->owner.lock()) return owner->status(state_); return {{"ready",false}}; }
void Subscription::unsubscribe() const { if(state_) if(auto owner=state_->owner.lock()) owner->stop(state_,false); }
void Subscription::drain(int ms) const {
  if(ms<=0) throw Error("INVALID_OPTIONS","Drain timeout must be positive");
  if(!state_) return;
  if(auto owner=state_->owner.lock()) {
    try { detail::check_message_wait(); } catch(...) { throw Error("DRAIN_IN_HANDLER","Drain cannot run inside a callback"); }
    auto deadline=detail::monotonic()+ms; owner->stop(state_,true);
    std::unique_lock l(owner->mutex);
    while(state_->running || !state_->messages.empty() || state_->nativeDraining) {
      if(detail::monotonic()>=deadline) { state_->valid=false; l.unlock(); owner->stop(state_,false); throw Error("DRAIN_TIMEOUT","Subscription drain deadline exceeded"); }
      owner->cv.wait_for(l,std::chrono::milliseconds(10));
    }
    state_->draining=false; if(owner->subscriptions.erase(state_->id)) owner->nativeDropped+=state_->nativeDropped;
  }
}
void Variable::publish(const Json &data,MessageOptions options) const { state_->messaging->publish(name_,data,std::move(options)); }
Subscription Variable::subscribe(std::function<void(const Json &,const MessageContext &)> f,SubscribeOptions o) const { return state_->messaging->subscribe(name_,std::move(o),std::move(f),{}); }
Subscription Variable::subscribe(std::function<void(const Json &)> f,SubscribeOptions o) const { return subscribe([f](const Json &v,const MessageContext &) { f(v); },std::move(o)); }
Subscription Variable::handle(std::function<Json(const Json &,HandleContext &)> f,SubscribeOptions o) const { return state_->messaging->subscribe(name_,std::move(o),{},std::move(f)); }
Subscription Variable::handle(std::function<Json(const Json &)> f,SubscribeOptions o) const { return handle([f](const Json &v,HandleContext &) { return f(v); },std::move(o)); }
Subscription Variable::handleDeferred(std::function<void(const Json &,const HandleContext &,DeferredReply)> f,SubscribeOptions o) const { return state_->messaging->subscribe(name_,std::move(o),{},{},std::move(f)); }
RequestOperation<Json> Variable::request(const Json &v,RequestOptions o) const { return state_->messaging->operation<Json>(state_->messaging->request(name_,v,o,false),[](const Replies &r) { return r.replies.front().data; }); }
RequestOperation<Reply> Variable::requestDetails(const Json &v,RequestOptions o) const { return state_->messaging->operation<Reply>(state_->messaging->request(name_,v,o,false),[](const Replies &r) { return r.replies.front(); }); }
RequestOperation<std::vector<Json>> Variable::requestMany(const Json &v,RequestOptions o) const { return state_->messaging->operation<std::vector<Json>>(state_->messaging->request(name_,v,o,true),[](const Replies &r) { std::vector<Json> data; for(auto &v:r.replies) data.push_back(v.data); return data; }); }
RequestOperation<Replies> Variable::requestManyDetails(const Json &v,RequestOptions o) const { return state_->messaging->operation<Replies>(state_->messaging->request(name_,v,o,true),[](const Replies &r) { return r; }); }
Json Variable::get(const Json &fallback) const { auto snapshot=state_->snapshot(detail::token(name_)); return snapshot.first?*snapshot.first:fallback; }
Stop Variable::watchValue(std::function<void(std::optional<Json>)> f) const { return watch([f](std::optional<Json> v,Json) { f(std::move(v)); }); }
void Hub::drain(int ms) {
  if(ms<=0) throw Error("INVALID_OPTIONS","Drain timeout must be positive");
  auto deadline=detail::monotonic()+ms;
  state_->messaging->beginDrain();
  { std::lock_guard l(state_->mutex); if(state_->closed) return; state_->draining=true; }
  try {
    state_->messaging->awaitDrain(deadline);
    auto remaining=deadline-detail::monotonic();
    if(remaining<=0) throw Error("DRAIN_TIMEOUT","Drain deadline exceeded");
    state_->flush(static_cast<int>(remaining));
    state_->close(false);
  } catch(const Error &e) { state_->close(false); if(e.code=="TIMEOUT" || detail::monotonic()>=deadline) throw Error("DRAIN_TIMEOUT","Drain deadline exceeded"); throw; }
  catch(...) { state_->close(false); throw; }
}
}
