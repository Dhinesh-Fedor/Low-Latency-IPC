#pragma once

#include "ipc_transport.hpp"

#include <utility>

namespace ipc {

class SocketTransport final : public Transport {
public:
  explicit SocketTransport(int fd);
  ~SocketTransport();
  SocketTransport(SocketTransport &&o) noexcept : fd_(o.fd_) { o.fd_ = -1; }
  SocketTransport(const SocketTransport &) = delete;
  SocketTransport &operator=(const SocketTransport &) = delete;

  void send(std::span<const std::byte>) override;
  std::vector<std::byte> recv(std::size_t) override;

  static std::pair<SocketTransport, SocketTransport> pair();

private:
  int fd_;
};

} // namespace ipc
