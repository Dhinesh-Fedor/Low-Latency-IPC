// Thin eventfd wrapper for waking a blocked consumer.

#include "ipc/event_notifier.hpp"

#include <cstdint>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <sys/eventfd.h>
#include <unistd.h>

namespace ipc {

EventNotifier::EventNotifier() : fd_(::eventfd(0, EFD_CLOEXEC)) {
  if (fd_ < 0)
    throw std::runtime_error("eventfd failed");
}

void EventNotifier::close_fd() noexcept {
  if (fd_ >= 0)
    ::close(fd_);
  fd_ = -1;
}

EventNotifier::~EventNotifier() { close_fd(); }

void EventNotifier::notify() {
  std::uint64_t x = 1;
  ssize_t result = -1;
  while ((result = ::write(fd_, &x, sizeof(x))) < 0) {
    if (errno == EINTR)
      continue;
    throw std::runtime_error(std::string("eventfd write failed: ") +
                             std::strerror(errno));
  }
  if (result != static_cast<ssize_t>(sizeof(x)))
    throw std::runtime_error("eventfd write returned a short count");
}

void EventNotifier::wait() {
  std::uint64_t x;
  ssize_t result = -1;
  while ((result = ::read(fd_, &x, sizeof(x))) < 0) {
    if (errno == EINTR)
      continue;
    throw std::runtime_error(std::string("eventfd read failed: ") +
                             std::strerror(errno));
  }
  if (result != static_cast<ssize_t>(sizeof(x)))
    throw std::runtime_error("eventfd read returned a short count");
}

} // namespace ipc
