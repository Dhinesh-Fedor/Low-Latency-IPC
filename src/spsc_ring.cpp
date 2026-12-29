#include "ipc/spsc_ring.hpp"

#include <algorithm>
#include <cstring>

namespace ipc {

template <bool Padded>
BasicSpscRing<Padded>::BasicSpscRing(std::size_t capacity)
    : data_(capacity == 0 ? nullptr : new std::byte[capacity]),
      cap_(capacity), owns_data_(true) {
  if (capacity == 0)
    throw std::invalid_argument("SpscRing capacity must be positive");
}

template <bool Padded>
BasicSpscRing<Padded>::BasicSpscRing(void *storage, std::size_t capacity)
    : data_(static_cast<std::byte *>(storage)), cap_(capacity),
      owns_data_(false) {
  if (storage == nullptr || capacity == 0)
    throw std::invalid_argument(
        "SpscRing shared storage and capacity must be valid");
}

template <bool Padded> BasicSpscRing<Padded>::~BasicSpscRing() {
  if (owns_data_)
    delete[] data_;
}

template <bool Padded>
bool BasicSpscRing<Padded>::push(const std::byte *p, std::size_t n) {
  if (n == 0)
    return true;
  if (p == nullptr)
    throw std::invalid_argument("SpscRing::push requires a non-null buffer");
  if (n > cap_)
    return false;

  const auto h = head_.value.load(std::memory_order_relaxed);
  const auto t = tail_.value.load(std::memory_order_acquire);
  if (h - t > cap_ || n > cap_ - (h - t))
    return false;

  // Copy up to the end of the buffer, then wrap around for the rest.
  const auto offset = static_cast<std::size_t>(h % cap_);
  const auto first = std::min(n, cap_ - offset);
  std::memcpy(data_ + offset, p, first);
  std::memcpy(data_, p + first, n - first);
  head_.value.store(h + n, std::memory_order_release);
  return true;
}

template <bool Padded>
bool BasicSpscRing<Padded>::pop(std::byte *p, std::size_t n) {
  if (n == 0)
    return true;
  if (p == nullptr)
    throw std::invalid_argument("SpscRing::pop requires a non-null buffer");
  if (n > cap_)
    return false;

  const auto t = tail_.value.load(std::memory_order_relaxed);
  const auto h = head_.value.load(std::memory_order_acquire);
  if (h < t || n > h - t)
    return false;

  const auto offset = static_cast<std::size_t>(t % cap_);
  const auto first = std::min(n, cap_ - offset);
  std::memcpy(p, data_ + offset, first);
  std::memcpy(p + first, data_, n - first);
  tail_.value.store(t + n, std::memory_order_release);
  return true;
}

template class BasicSpscRing<true>;
template class BasicSpscRing<false>;

} // namespace ipc
