#pragma once

#include <cstddef>

namespace ipc {

class SharedMemory {
public:
  explicit SharedMemory(std::size_t);
  ~SharedMemory();
  SharedMemory(const SharedMemory &) = delete;
  SharedMemory &operator=(const SharedMemory &) = delete;

  void *data() const { return ptr_; }
  std::size_t size() const { return size_; }

private:
  void *ptr_{nullptr};
  std::size_t size_{};
};

} // namespace ipc
