#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace kinopio::detail {

class HubImpl;
class VariableImpl;

class ScopeImpl final : public std::enable_shared_from_this<ScopeImpl> {
public:
  ScopeImpl(std::shared_ptr<HubImpl> hub, std::string name);

  [[nodiscard]] std::shared_ptr<VariableImpl> getVariable(std::string name);
  [[nodiscard]] const std::string& name() const noexcept;

private:
  std::shared_ptr<HubImpl> hub_;
  std::string name_;
  std::mutex mutex_;
  std::unordered_map<std::string, std::shared_ptr<VariableImpl>> variables_;
};

}  // namespace kinopio::detail
