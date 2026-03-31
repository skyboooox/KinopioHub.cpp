#include "detail/scope_impl.hpp"

#include "detail/variable_impl.hpp"

namespace kinopio::detail {

ScopeImpl::ScopeImpl(std::shared_ptr<HubImpl> hub, std::string name)
    : hub_(std::move(hub)), name_(std::move(name)) {}

std::shared_ptr<VariableImpl> ScopeImpl::getVariable(std::string name) {
  std::scoped_lock lock(mutex_);
  const auto it = variables_.find(name);
  if (it != variables_.end()) {
    return it->second;
  }

  const auto key = name;
  auto variable = VariableImpl::create(hub_, name_, std::move(name));
  variables_.emplace(key, variable);
  return variable;
}

const std::string& ScopeImpl::name() const noexcept {
  return name_;
}

}  // namespace kinopio::detail
