#pragma once

#include <cstddef>
#include <span>
#include <vector>

namespace ipc {

class Transport {
public:
  virtual ~Transport() = default;
  virtual void send(std::span<const std::byte>) = 0;
  virtual std::vector<std::byte> recv(std::size_t) = 0;
};

} // namespace ipc
