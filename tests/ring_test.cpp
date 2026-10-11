#include "ipc/spsc_ring.hpp"

#include <cassert>
#include <cstddef>
#include <stdexcept>

int main() {
  ipc::SpscRing r(64);
  std::byte in[8]{}, out[8]{};

  assert(r.push(in, 8));
  assert(r.pop(out, 8));

  for (int i = 0; i < 20; i++) {
    assert(r.push(in, 8));
    assert(r.pop(out, 8));
  }
  assert(!r.pop(out, 65));

  bool threw = false;
  try {
    ipc::SpscRing invalid(0);
  } catch (const std::invalid_argument &) {
    threw = true;
  }
  assert(threw);

  threw = false;
  try {
    r.push(nullptr, 1);
  } catch (const std::invalid_argument &) {
    threw = true;
  }
  assert(threw);

  return 0;
}
