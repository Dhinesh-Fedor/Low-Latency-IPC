#pragma once

#include <cstddef>
#include <cstdint>

namespace ipc {

// A process-shared, single-slot channel. The shared-storage constructor is
// intended for an object placed in MAP_SHARED memory before fork().
class MutexChannel {
public:
  static std::size_t storage_size(std::size_t capacity);

  explicit MutexChannel(std::size_t capacity);
  MutexChannel(void *storage, std::size_t capacity);
  ~MutexChannel();

  MutexChannel(const MutexChannel &) = delete;
  MutexChannel &operator=(const MutexChannel &) = delete;

  void write(const void *, std::size_t);
  void read(void *, std::size_t);

private:
  struct State;
  State *state_;
  std::size_t capacity_;
  bool owns_storage_;
};

} // namespace ipc
