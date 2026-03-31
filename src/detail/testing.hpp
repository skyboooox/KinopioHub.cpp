#pragma once

#include <memory>

#include "detail/hub_impl.hpp"
#include "kinopio/kinopio.hpp"
#include "transport/fake_connection.hpp"

namespace kinopio::detail {

class TestFactory final {
public:
  static KinopioHub createHub(
      KinopioOptions options,
      const std::shared_ptr<transport::IConnectionFactory>& factory) {
    return KinopioHub(HubImpl::create(std::move(options), factory));
  }
};

}  // namespace kinopio::detail
