// Blocking Unix-domain stream transport used as the baseline.

#include "ipc/socket_transport.hpp"

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

namespace ipc {

SocketTransport::SocketTransport(int fd) : fd_(fd) {}

SocketTransport::~SocketTransport() {
  if (fd_ >= 0)
    ::close(fd_);
}

void SocketTransport::send(std::span<const std::byte> b) {
  const auto *p = b.data();
  std::size_t remaining = b.size();
  while (remaining != 0) {
    auto n = ::send(fd_, p, remaining, MSG_NOSIGNAL);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      throw std::runtime_error(n == 0 ? "socket write returned zero"
                                     : std::strerror(errno));
    p += n;
    remaining -= static_cast<std::size_t>(n);
  }
}

std::vector<std::byte> SocketTransport::recv(std::size_t n) {
  std::vector<std::byte> b(n);
  auto *p = b.data();
  std::size_t remaining = n;
  while (remaining != 0) {
    auto r = ::read(fd_, p, remaining);
    if (r < 0 && errno == EINTR)
      continue;
    if (r <= 0)
      throw std::runtime_error(r == 0 ? "socket closed before message was read"
                                      : std::strerror(errno));
    p += r;
    remaining -= static_cast<std::size_t>(r);
  }
  return b;
}

std::pair<SocketTransport, SocketTransport> SocketTransport::pair() {
  int f[2];
  if (::socketpair(AF_UNIX, SOCK_STREAM, 0, f) < 0)
    throw std::runtime_error("socketpair failed");
  return {SocketTransport(f[0]), SocketTransport(f[1])};
}

} // namespace ipc
