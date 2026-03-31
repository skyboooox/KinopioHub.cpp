#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "kinopio/codec.hpp"
#include "kinopio/errors.hpp"
#include "kinopio/handles.hpp"
#include "kinopio/types.hpp"

namespace kinopio {
namespace detail {
class HubImpl;
class ScopeImpl;
class VariableImpl;
class TestFactory;
}  // namespace detail

class Variable;

class Scope final {
public:
  Scope() = default;

  [[nodiscard]] Variable getVariable(std::string_view name) const;
  [[nodiscard]] bool valid() const noexcept;

private:
  explicit Scope(std::shared_ptr<detail::ScopeImpl> impl);

  std::shared_ptr<detail::ScopeImpl> impl_;

  friend class KinopioHub;
};

class KinopioHub final {
public:
  explicit KinopioHub(KinopioOptions options = {});
  ~KinopioHub();

  KinopioHub(const KinopioHub&) = default;
  KinopioHub& operator=(const KinopioHub&) = default;
  KinopioHub(KinopioHub&&) noexcept = default;
  KinopioHub& operator=(KinopioHub&&) noexcept = default;

  void connected(std::chrono::milliseconds timeout = std::chrono::seconds(10)) const;
  void reconnect() const;
  [[nodiscard]] Payload request(std::string_view subject, const Payload& data, const RequestOptions& options = {}) const;
  void dispose() const noexcept;

  [[nodiscard]] Scope getScope(std::string_view name) const;
  [[nodiscard]] StateListenerHandle onStateChange(StateChangeListener listener) const;

  [[nodiscard]] KinopioState state() const noexcept;
  [[nodiscard]] bool isConnected() const noexcept;
  [[nodiscard]] bool valid() const noexcept;

private:
  explicit KinopioHub(std::shared_ptr<detail::HubImpl> impl);

  std::shared_ptr<detail::HubImpl> impl_;

  friend class detail::TestFactory;
};

class Variable final {
public:
  Variable() = default;

  [[nodiscard]] const std::string& subject() const;
  [[nodiscard]] std::optional<Payload> value() const;

  void pub(const Payload& data, const PublishOptions& options = {}) const;
  [[nodiscard]] SubscriptionHandle sub(SubscriptionCallback callback, const SubscribeOptions& options = {}) const;
  [[nodiscard]] Payload req(const Payload& data, const RequestOptions& options = {}) const;
  [[nodiscard]] ServiceHandle serve(ServeHandler handler, const ServeOptions& options = {}) const;
  void dispose() const noexcept;
  [[nodiscard]] bool valid() const noexcept;

private:
  explicit Variable(std::shared_ptr<detail::VariableImpl> impl);

  std::shared_ptr<detail::VariableImpl> impl_;

  friend class Scope;
};

}  // namespace kinopio
