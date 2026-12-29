#include "ipc/spsc_ring.hpp"

#include <cassert>
#include <cstddef>
#include <stdexcept>

// Moves messages of many sizes through a small ring, so that copies start at
// every offset and wrap around the end, and checks every byte.
template <typename Ring> void test_wraparound() {
  constexpr std::size_t capacity = 61;
  Ring ring(capacity);
  unsigned written = 0, read = 0;
  for (int round = 0; round < 200; ++round) {
    for (std::size_t n = 1; n <= capacity; ++n) {
      std::byte in[capacity], out[capacity];
      for (std::size_t i = 0; i < n; ++i)
        in[i] = static_cast<std::byte>(written++ % 251);
      assert(ring.push(in, n));
      assert(!ring.push(in, capacity - n + 1)); // does not fit
      assert(ring.pop(out, n));
      for (std::size_t i = 0; i < n; ++i)
        assert(out[i] == static_cast<std::byte>(read++ % 251));
      assert(!ring.pop(out, 1)); // empty
    }
  }
}

int main() {
  test_wraparound<ipc::SpscRing>();
  test_wraparound<ipc::UnpaddedSpscRing>();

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
