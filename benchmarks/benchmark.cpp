// CLI driver for the in-process benchmark.

#include "benchmark/benchmark.hpp"

#include "ipc/socket_transport.hpp"
#include "ipc/spsc_ring.hpp"

#include <chrono>
#include <cstring>
#include <thread>
#include <vector>

namespace bench {

Stats run(const std::string &mode, std::size_t size, std::size_t iterations) {
  std::vector<std::byte> msg(size), out(size);
  std::vector<std::uint64_t> lat;
  lat.reserve(iterations);

  auto start = std::chrono::steady_clock::now();

  if (mode == "socket") {
    auto p = ipc::SocketTransport::pair();
    for (std::size_t i = 0; i < iterations; i++) {
      auto t = std::chrono::steady_clock::now();
      p.first.send(msg);
      auto r = p.second.recv(size);
      (void)r;
      lat.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - t)
                        .count());
    }
  } else {
    ipc::SpscRing ring(size * 8 + 1);
    for (std::size_t i = 0; i < iterations; i++) {
      auto t = std::chrono::steady_clock::now();
      while (!ring.push(msg.data(), size)) {
      }
      while (!ring.pop(out.data(), size)) {
      }
      lat.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - t)
                        .count());
    }
  }

  auto sec =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
          .count();
  return summarize(lat, size * iterations, sec);
}

} // namespace bench
