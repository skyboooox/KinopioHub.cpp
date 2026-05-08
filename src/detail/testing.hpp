#pragma once

#include <chrono>
#include <functional>
#include <memory>

#include "detail/hub_impl.hpp"
#include "kinopio/kinopio.hpp"
#include "transport/fake_connection.hpp"

namespace kinopio::detail {

class TestFactory final {
public:
  static std::shared_ptr<HubImpl> createHubImpl(
      KinopioOptions options,
      const std::shared_ptr<transport::IConnectionFactory>& factory) {
    return HubImpl::create(std::move(options), factory);
  }

  static KinopioHub createHub(
      KinopioOptions options,
      const std::shared_ptr<transport::IConnectionFactory>& factory) {
    return KinopioHub(HubImpl::create(std::move(options), factory));
  }

  static KinopioHub createHub(const std::shared_ptr<HubImpl>& impl) {
    return KinopioHub(impl);
  }

  static void replaceActiveConnection(
      const std::shared_ptr<HubImpl>& impl,
      const KinopioOptions& replacementOptions) {
    impl->replaceActiveConnectionForTesting(replacementOptions);
  }

  static void setRandomSeed(
      const std::shared_ptr<HubImpl>& impl,
      std::uint64_t seed) {
    impl->setRandomSeedForTesting(seed);
  }

  static void setLatencyMaintenanceConfig(
      const std::shared_ptr<HubImpl>& impl,
      std::chrono::milliseconds interval,
      std::chrono::nanoseconds threshold) {
    impl->setLatencyMaintenanceConfigForTesting(interval, threshold);
  }

  static void requestLatencyMaintenance(const std::shared_ptr<HubImpl>& impl) {
    impl->requestLatencyMaintenanceForTesting();
  }

  static void setBeforePromoteCandidateHook(
      const std::shared_ptr<HubImpl>& impl,
      std::function<void()> hook) {
    impl->setBeforePromoteCandidateHookForTesting(std::move(hook));
  }

  [[nodiscard]] static transport::ConnectionSnapshot activeConnectionSnapshot(const std::shared_ptr<HubImpl>& impl) {
    return impl->activeConnectionSnapshotForTesting();
  }
};

}  // namespace kinopio::detail
