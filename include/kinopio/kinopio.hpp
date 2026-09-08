#pragma once
#include <functional>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
namespace kinopio {
using Json = nlohmann::ordered_json;
inline constexpr const char *VERSION = "3.0.0";
class Error : public std::runtime_error {
public:
  std::string code;
  Error(std::string code, std::string message)
      : std::runtime_error(message), code(std::move(code)) {}
};
namespace detail {
struct State;
}
using Stop = std::function<void()>;
class Variable {
public:
  void set(const Json &) const;
  void erase() const;
  std::optional<Json> value() const;
  Json meta() const;
  Variable &ready(int timeout_ms = 0);
  Stop watch(std::function<void(std::optional<Json>, Json)>) const;

private:
  friend class Scope;
  Variable(std::shared_ptr<detail::State>, std::string, std::string);
  std::shared_ptr<detail::State> state_;
  std::string scope_, name_;
};
class Scope {
public:
  Variable var(const std::string &) const;

private:
  friend class Hub;
  Scope(std::shared_ptr<detail::State>, std::string);
  std::shared_ptr<detail::State> state_;
  std::string name_;
};
class Instances {
public:
  Json list() const;
  Stop watch(std::function<void(Json)>) const;

private:
  friend class Hub;
  explicit Instances(std::shared_ptr<detail::State>);
  std::shared_ptr<detail::State> state_;
};
class Hub {
private:
  std::shared_ptr<detail::State> state_;

public:
  explicit Hub(Json options = Json::object());
  ~Hub();
  Hub(const Hub &) = delete;
  Hub &operator=(const Hub &) = delete;
  Hub(Hub &&) = delete;
  Hub &operator=(Hub &&) = delete;
  Instances instances;
  Scope scope(const std::string &) const;
  Hub &ready();
  Hub &connected(int timeout_ms = 0);
  void flush(int timeout_ms = 0);
  void close();
  Json status() const;
  Stop watch(std::function<void(Json)>) const;
};
} // namespace kinopio
