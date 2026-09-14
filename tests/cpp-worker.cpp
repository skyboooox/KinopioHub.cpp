#include "protocol.hpp"
#include "transport.hpp"
#include <iostream>
#include <kinopio/kinopio.hpp>
int main(int argc, char **argv) {
  using namespace kinopio;
  if (argc > 1 && std::string(argv[1]) == "--version") {
    std::cout << VERSION << " / nats.c "
              << kinopio::detail::nats_client_version() << " / C++20 "
              << __VERSION__ << std::endl;
    return 0;
  }
  try {
    auto options = argc > 1 ? Json::parse(argv[1]) : Json::object();
    auto ns = options.contains("namespace") ? options.at("namespace").get<std::string>() : kinopio::detail::uuid();
    options.erase("namespace");
    Hub hub(ns, options);
    std::string line;
    while (std::getline(std::cin, line)) {
      Json req, out;
      try {
        req = Json::parse(line);
        out["id"] = req.at("id");
        auto op = req.at("op").get<std::string>();
        if (op == "stringify") {
          out["result"] = kinopio::detail::json_stringify(req.at("value"));
        } else if (op == "connected") {
          hub.connected(req.value("timeout", 0));
          out["result"] = hub.status();
        } else if (op == "status")
          out["result"] = hub.status();
        else if (op == "instances")
          out["result"] = hub.instances.list();
        else if (op == "flush") {
          hub.flush(req.value("timeout", 0));
          out["result"] = nullptr;
        } else if (op == "close") {
          hub.close();
          out["result"] = nullptr;
        } else {
          auto v = hub.var(req.value("name", "battery"));
          if (op == "set") {
            v.set(req.at("value"));
            hub.flush(10000);
          } else if (op == "delete") {
            v.erase();
            hub.flush(10000);
          } else if (op != "get")
            throw Error("INVALID_OPERATION", "Unknown operation");
          out["result"] = {{"meta", v.meta()}};
          if (auto value = v.value())
            out["result"]["value"] = *value;
        }
      } catch (const std::exception &e) {
        auto p = dynamic_cast<const Error *>(&e);
        out["error"] = {{"code", p ? p->code : "SDK_ERROR"},
                        {"message", e.what()}};
      }
      std::cout << out.dump(-1, ' ', true) << std::endl;
      if (req.value("op", "") == "close")
        break;
    }
  } catch (const std::exception &e) {
    std::cerr << e.what() << std::endl;
    return 1;
  }
}
