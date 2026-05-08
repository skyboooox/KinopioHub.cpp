#include <kinopio/leaf.hpp>

int main() {
  kinopio::leaf::LeafRuntimeHandle runtime;
  kinopio::leaf::AutoLeafHandle autoLeaf;
  return runtime.valid() || autoLeaf.valid() ? 1 : 0;
}
