#pragma once

#include <utility>

namespace ipc {

class EventNotifier {
public:
  EventNotifier();
  ~EventNotifier();
  EventNotifier(const EventNotifier &) = delete;
  EventNotifier &operator=(const EventNotifier &) = delete;
  EventNotifier(EventNotifier &&other) noexcept : fd_(other.fd_) {
    other.fd_ = -1;
  }
  EventNotifier &operator=(EventNotifier &&other) noexcept {
    if (this != &other) {
      if (fd_ >= 0)
        close_fd();
      fd_ = other.fd_;
      other.fd_ = -1;
    }
    return *this;
  }

  void notify();
  void wait();

private:
  void close_fd() noexcept;
  int fd_;
};

} // namespace ipc
