#include "ipc/mutex_channel.hpp"

#include <cerrno>
#include <cstring>
#include <new>
#include <pthread.h>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <unistd.h>

namespace ipc {

struct MutexChannel::State {
  pthread_mutex_t mutex;
  pthread_cond_t changed;
  bool full;
  std::size_t length;
  std::byte data[1];
};

namespace {
[[noreturn]] void throw_pthread(int rc, const char *operation) {
  throw std::runtime_error(std::string(operation) + ": " + std::strerror(rc));
}

} // namespace

std::size_t MutexChannel::storage_size(std::size_t capacity) {
  if (capacity == 0)
    throw std::invalid_argument("MutexChannel capacity must be positive");
  return offsetof(State, data) + capacity;
}

MutexChannel::MutexChannel(std::size_t capacity)
    : state_(nullptr), capacity_(capacity), owns_storage_(true) {
  if (capacity == 0)
    throw std::invalid_argument("MutexChannel capacity must be positive");
  const auto bytes = storage_size(capacity);
  state_ = static_cast<State *>(
      ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE,
             MAP_SHARED | MAP_ANONYMOUS, -1, 0));
  if (state_ == MAP_FAILED) {
    state_ = nullptr;
    throw std::runtime_error(std::string("mmap failed: ") +
                             std::strerror(errno));
  }
  std::memset(state_, 0, bytes);
  pthread_mutexattr_t mutex_attr;
  pthread_condattr_t cond_attr;
  int rc = pthread_mutexattr_init(&mutex_attr);
  if (rc != 0)
    throw_pthread(rc, "pthread_mutexattr_init");
  rc = pthread_condattr_init(&cond_attr);
  if (rc != 0)
    throw_pthread(rc, "pthread_condattr_init");
  rc = pthread_mutexattr_setpshared(&mutex_attr, PTHREAD_PROCESS_SHARED);
  if (rc == 0)
    rc = pthread_condattr_setpshared(&cond_attr, PTHREAD_PROCESS_SHARED);
  if (rc == 0)
    rc = pthread_mutex_init(&state_->mutex, &mutex_attr);
  if (rc == 0)
    rc = pthread_cond_init(&state_->changed, &cond_attr);
  pthread_mutexattr_destroy(&mutex_attr);
  pthread_condattr_destroy(&cond_attr);
  if (rc != 0)
    throw_pthread(rc, "process-shared channel initialization");
}

MutexChannel::MutexChannel(void *storage, std::size_t capacity)
    : state_(static_cast<State *>(storage)), capacity_(capacity),
      owns_storage_(false) {
  if (storage == nullptr || capacity == 0)
    throw std::invalid_argument("MutexChannel shared storage is invalid");
  new (state_) State{};
  pthread_mutexattr_t mutex_attr;
  pthread_condattr_t cond_attr;
  int rc = pthread_mutexattr_init(&mutex_attr);
  if (rc == 0)
    rc = pthread_condattr_init(&cond_attr);
  if (rc == 0)
    rc = pthread_mutexattr_setpshared(&mutex_attr, PTHREAD_PROCESS_SHARED);
  if (rc == 0)
    rc = pthread_condattr_setpshared(&cond_attr, PTHREAD_PROCESS_SHARED);
  if (rc == 0)
    rc = pthread_mutex_init(&state_->mutex, &mutex_attr);
  if (rc == 0)
    rc = pthread_cond_init(&state_->changed, &cond_attr);
  pthread_mutexattr_destroy(&mutex_attr);
  pthread_condattr_destroy(&cond_attr);
  if (rc != 0)
    throw_pthread(rc, "process-shared channel initialization");
}

MutexChannel::~MutexChannel() {
  if (state_ == nullptr)
    return;
  pthread_cond_destroy(&state_->changed);
  pthread_mutex_destroy(&state_->mutex);
  if (owns_storage_)
    ::munmap(state_, storage_size(capacity_));
}

void MutexChannel::write(const void *p, std::size_t n) {
  if (n > capacity_)
    throw std::out_of_range("MutexChannel write exceeds channel size");
  if (n != 0 && p == nullptr)
    throw std::invalid_argument("MutexChannel::write requires a non-null buffer");
  int rc = pthread_mutex_lock(&state_->mutex);
  if (rc != 0)
    throw_pthread(rc, "pthread_mutex_lock");
  while (state_->full) {
    rc = pthread_cond_wait(&state_->changed, &state_->mutex);
    if (rc != 0) {
      pthread_mutex_unlock(&state_->mutex);
      throw_pthread(rc, "pthread_cond_wait");
    }
  }
  std::memcpy(state_->data, p, n);
  state_->length = n;
  state_->full = true;
  rc = pthread_cond_broadcast(&state_->changed);
  pthread_mutex_unlock(&state_->mutex);
  if (rc != 0)
    throw_pthread(rc, "pthread_cond_broadcast");
}

void MutexChannel::read(void *p, std::size_t n) {
  if (n > capacity_)
    throw std::out_of_range("MutexChannel read exceeds channel size");
  if (n != 0 && p == nullptr)
    throw std::invalid_argument("MutexChannel::read requires a non-null buffer");
  int rc = pthread_mutex_lock(&state_->mutex);
  if (rc != 0)
    throw_pthread(rc, "pthread_mutex_lock");
  while (!state_->full) {
    rc = pthread_cond_wait(&state_->changed, &state_->mutex);
    if (rc != 0) {
      pthread_mutex_unlock(&state_->mutex);
      throw_pthread(rc, "pthread_cond_wait");
    }
  }
  if (state_->length != n) {
    state_->full = false;
    pthread_cond_broadcast(&state_->changed);
    pthread_mutex_unlock(&state_->mutex);
    throw std::runtime_error("MutexChannel message length mismatch");
  }
  std::memcpy(p, state_->data, n);
  state_->full = false;
  rc = pthread_cond_broadcast(&state_->changed);
  pthread_mutex_unlock(&state_->mutex);
  if (rc != 0)
    throw_pthread(rc, "pthread_cond_broadcast");
}

} // namespace ipc
