#pragma once
#include <kinopio/kinopio.hpp>
#include <memory>
namespace kinopio::detail {
struct MeshManager;
class MeshHandle {
public:
  explicit MeshHandle(std::shared_ptr<MeshManager> manager);
  ~MeshHandle();
  Json status() const;
  Json leader() const;
  void close();

private:
  std::shared_ptr<MeshManager> manager_;
};
std::shared_ptr<MeshHandle> acquire_mesh(const Json &options);
} // namespace kinopio::detail
