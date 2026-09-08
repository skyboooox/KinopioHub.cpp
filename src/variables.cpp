#include "state.hpp"
namespace kinopio::detail {
std::pair<std::optional<Json>, Json>
State::snapshot(const std::string &k) const {
  std::lock_guard l(mutex);
  bool has = records.contains(k), known = has || discovered;
  std::optional<Json> value;
  if (has && !records[k]["deleted"].get<bool>())
    value = records[k]["value"];
  Json meta = {{"initialized", known},
               {"exists", has     ? Json(!records[k]["deleted"].get<bool>())
                          : known ? Json(false)
                                  : Json(nullptr)},
               {"version", has ? records[k]["version"] : Json(nullptr)},
               {"pending", pending.contains(k)},
               {"connected", connection == "connected"}};
  return {value, meta};
}
Json State::meta(const std::string &k) const { return snapshot(k).second; }
std::optional<Json> State::value(const std::string &k) const {
  std::lock_guard l(mutex);
  if (records.contains(k) && !records[k]["deleted"].get<bool>())
    return records[k]["value"];
  return std::nullopt;
}
void State::commit(const Json &r, bool local) {
  std::string k = token(r["scope"]) + "." + token(r["name"]);
  std::lock_guard l(mutex);
  open();
  auto previous = records.contains(k) ? records[k] : Json(nullptr);
  int order = compare_versions(
      r["version"], previous.is_null() ? Json(nullptr) : previous["version"]);
  if (order < 0)
    return;
  if (!order) {
    if (json_stringify(r) != json_stringify(previous))
      throw Error("VERSION_COLLISION", "Conflicting version content");
    return;
  }
  size_t bytes = json_stringify(r).size(),
         old = previous.is_null() ? 0 : json_stringify(previous).size();
  if ((previous.is_null() &&
       records.size() >= size_t(option("maxVariables"))) ||
      memory - old + bytes > size_t(option("maxMemoryBytes")))
    throw Error("MEMORY_FULL", "Memory capacity reached");
  records[k] = r;
  memory = memory - old + bytes;
  auto c = r["version"]["counter"].get<std::string>();
  if (c.size() > clock.size() || (c.size() == clock.size() && c > clock))
    clock = c;
  if (local)
    pending[k] = r["version"];
  else if (pending.contains(k) &&
           compare_versions(r["version"], pending[k]) > 0)
    pending.erase(k);
}
void State::write(const std::string &s, const std::string &n, const Json &v,
                  bool deleted) {
  std::unique_lock write_lock(writes);
  Json r;
  {
    std::lock_guard l(mutex);
    open();
    r = {{"scope", s},
         {"name", n},
         {"version", {{"counter", increment(clock)}, {"writer", writer}}},
         {"deleted", deleted}};
    if (!deleted)
      r["value"] = valid_value(
          v); // Reserve a counter while concurrent writers validate and commit.
    clock = r["version"]["counter"];
  }
  try {
    commit(record_of(r), true);
    write_lock.unlock();
    notify(token(s) + "." + token(n));
  } catch (const std::exception &e) {
    if (write_lock.owns_lock())
      write_lock.unlock();
    error(e);
    throw;
  }
}
} // namespace kinopio::detail
namespace kinopio {
Scope::Scope(std::shared_ptr<detail::State> s, std::string n)
    : state_(std::move(s)), name_(std::move(n)) {}
Variable Scope::var(const std::string &n) const {
  std::string k = detail::token(name_) + "." + detail::token(n);
  std::lock_guard l(state_->mutex);
  state_->open();
  if (!state_->references.contains(k) &&
      state_->references.size() >= size_t(state_->option("maxVariables")))
    throw Error("MEMORY_FULL", "Variable reference capacity reached");
  state_->references.insert(k);
  return Variable(state_, name_, n);
}
Variable::Variable(std::shared_ptr<detail::State> s, std::string scope,
                   std::string name)
    : state_(std::move(s)), scope_(std::move(scope)), name_(std::move(name)) {}
void Variable::set(const Json &v) const {
  state_->write(scope_, name_, v, false);
}
void Variable::erase() const { state_->write(scope_, name_, nullptr, true); }
std::optional<Json> Variable::value() const {
  return state_->value(detail::token(scope_) + "." + detail::token(name_));
}
Json Variable::meta() const {
  return state_->meta(detail::token(scope_) + "." + detail::token(name_));
}
Variable &Variable::ready(int t) {
  std::unique_lock l(state_->mutex);
  state_->open();
  auto k = detail::token(scope_) + "." + detail::token(name_);
  if (!state_->cv.wait_for(
          l, std::chrono::milliseconds(t ? t : state_->option("timeout")), [&] {
            return state_->closed || state_->discovered ||
                   state_->records.contains(k);
          }))
    throw Error("TIMEOUT", "Variable initialization timed out");
  state_->open();
  return *this;
}
Stop Variable::watch(std::function<void(std::optional<Json>, Json)> cb) const {
  auto v = *this;
  auto last = std::make_shared<std::string>();
  auto guard = std::make_shared<std::mutex>();
  return state_->watch(
      [v, cb, last, guard] {
        auto [value, m] = v.state_->snapshot(detail::token(v.scope_) + "." +
                                             detail::token(v.name_));
        auto signature = detail::json_stringify(m);
        bool changed = false;
        {
          std::lock_guard lock(*guard);
          if (m["initialized"].get<bool>() && signature != *last) {
            *last = signature;
            changed = true;
          }
        }
        if (changed)
          cb(value, m);
      },
      detail::token(scope_) + "." + detail::token(name_));
}
} // namespace kinopio
