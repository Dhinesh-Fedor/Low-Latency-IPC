// Anonymous shared memory segment for local IPC.

#include "ipc/shared_memory.hpp"

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <sys/mman.h>

namespace ipc {

SharedMemory::SharedMemory(std::size_t n) : size_(n) {
  if (n == 0)
    throw std::invalid_argument("SharedMemory size must be positive");
  ptr_ = ::mmap(nullptr, n, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS,
                -1, 0);
  if (ptr_ == MAP_FAILED) {
    ptr_ = nullptr;
    throw std::runtime_error(std::string("mmap failed: ") +
                             std::strerror(errno));
  }
}

SharedMemory::~SharedMemory() {
  if (ptr_)
    ::munmap(ptr_, size_);
}

} // namespace ipc
