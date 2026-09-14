#include <kinopio/kinopio.hpp>
#include "messaging.hpp"
#include <iostream>
#include <mutex>
#include <thread>
using namespace kinopio;
int main(int argc,char **argv) {
  if(argc!=2) return 2;
  Json options=Json::parse(argv[1]); auto ns=options.value("namespace","messaging"); options.erase("namespace");
  Hub hub(ns,options); std::map<std::string,Subscription> subscriptions;
  Json received=Json::array(),handled=Json::array(); std::mutex observations;
  for(std::string line;std::getline(std::cin,line);) {
    auto cmd=Json::parse(line); Json output={{"id",cmd.at("id")}};
    try {
      auto op=cmd.at("op").get<std::string>(); Json result=nullptr;
      if(op=="encode") result=cmd.value("queue",false)?detail::message_queue(cmd.at("namespace"),cmd.at("name")):detail::message_subject(cmd.at("namespace"),cmd.at("name"),cmd.value("pattern",false));
      else {
        auto ref=hub.var(cmd.value("name","battery"));
        SubscribeOptions subOptions; if(cmd.contains("queue") && !cmd["queue"].is_null()) subOptions.queue=cmd["queue"].get<std::string>();
        if(op=="connected") { hub.connected(15000); result=hub.status(); }
        else if(op=="instances") result=hub.instances.list();
        else if(op=="subscribe") subscriptions[cmd.at("key")]=ref.sub([&](const Json &data,const MessageContext &context) {
          std::lock_guard l(observations); if(received.size()>=4096) throw Error("BUFFER_OVERFLOW","Observation capacity exceeded");
          received.push_back({{"data",data},{"topic",context.topic},{"testHeaders",context.headers.getAll("x-test")}});
        },subOptions);
        else if(op=="handle") subscriptions[cmd.at("key")]=ref.handle([&,cmd](const Json &data,HandleContext &context) {
          { std::lock_guard l(observations); if(handled.size()>=4096) throw Error("BUFFER_OVERFLOW","Observation capacity exceeded"); handled.push_back({{"name",cmd.at("name")},{"data",data}}); }
          if(cmd.contains("delay")) std::this_thread::sleep_for(std::chrono::milliseconds(int(cmd.at("delay").get<double>()*1000)));
          context.replyHeaders=Headers(cmd.value("headers",Json())); return cmd.value("response",data);
        },subOptions);
        else if(op=="reply_many") subscriptions[cmd.at("key")]=ref.sub([cmd](const Json &,const MessageContext &context) { for(auto &response:cmd.at("responses")) context.reply(response,{Headers(cmd.value("headers",Json()))}); });
        else if(op=="publish") { ref.pub(cmd.at("data"),{Headers(cmd.value("headers",Json()))}); hub.flush(); }
        else if(op=="request" || op=="request_many") {
          RequestOptions requestOptions; requestOptions.timeout=int(cmd.value("timeout",op=="request"?3.0:0.3)*1000); requestOptions.headers=Headers(cmd.value("headers",Json())); requestOptions.maxReplies=cmd.value("maxReplies",16);
          if(op=="request") { auto reply=ref.requestDetails(cmd.value("data",Json()),requestOptions).get(); result={{"data",reply.data},{"testHeaders",reply.headers.getAll("X-Test")}}; }
          else { auto replies=ref.requestManyDetails(cmd.value("data",Json()),requestOptions).get(); Json data=Json::array(); for(auto &reply:replies.replies) data.push_back(reply.data); result={{"data",data},{"reason",replies.reason}}; }
        } else if(op=="unsubscribe") { subscriptions.at(cmd.at("key")).unsubscribe(); subscriptions.erase(cmd.at("key")); }
        else if(op=="set") { ref.set(cmd.at("data")); hub.flush(); }
        else if(op=="get") result={{"data",ref.get(cmd.value("fallback",Json()))},{"meta",ref.meta()}};
        else if(op=="snapshot") { std::lock_guard l(observations); result={{"received",received},{"handled",handled},{"status",hub.status()}}; if(cmd.value("clear",false)) { received=Json::array(); handled=Json::array(); } }
        else if(op=="drain") hub.drain(int(cmd.value("timeout",5.0)*1000));
        else if(op=="close") hub.close();
        else throw Error("INVALID_COMMAND","Unknown fixture operation");
      }
      output["result"]=result;
      std::cout<<output.dump()<<std::endl;
      if(op=="drain" || op=="close") break;
    } catch(const std::exception &error) {
      const auto *e=dynamic_cast<const Error *>(&error);
      output["error"]={{"code",e?e->code:"SDK_ERROR"},{"message",error.what()}}; std::cout<<output.dump()<<std::endl;
    }
  }
  hub.close();
}
