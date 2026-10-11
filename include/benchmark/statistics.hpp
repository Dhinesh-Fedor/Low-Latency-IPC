#pragma once

#include <cstdint>
#include <vector>

namespace bench {

struct Stats {
  double throughput_mbps{};
  std::uint64_t p50_ns{};
  std::uint64_t p99_ns{};
};

Stats summarize(const std::vector<std::uint64_t> &, std::size_t, double);

} // namespace bench
