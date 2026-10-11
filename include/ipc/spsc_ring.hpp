#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>

namespace ipc {

template <bool Padded> class BasicSpscRing {
public:
  explicit BasicSpscRing(std::size_t capacity);
  BasicSpscRing(void *storage, std::size_t capacity);
  ~BasicSpscRing();

  BasicSpscRing(const BasicSpscRing &) = delete;
  BasicSpscRing &operator=(const BasicSpscRing &) = delete;

  bool push(const std::byte *, std::size_t);
  bool pop(std::byte *, std::size_t);
  std::size_t capacity() const { return cap_; }

private:
  struct alignas(64) PaddedIndex {
    std::atomic<std::uint64_t> value{0};
  };
  struct CompactIndex {
    std::atomic<std::uint64_t> value{0};
  };
  using Index = std::conditional_t<Padded, PaddedIndex, CompactIndex>;

  std::byte *data_;
  std::size_t cap_;
  bool owns_data_;
  Index head_;
  Index tail_;
};

using SpscRing = BasicSpscRing<true>;
using UnpaddedSpscRing = BasicSpscRing<false>;

} // namespace ipc
