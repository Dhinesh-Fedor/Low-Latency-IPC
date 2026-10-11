// Nearest-rank percentiles over a latency sample vector.

#include "benchmark/statistics.hpp"

#include <algorithm>

namespace bench {

Stats summarize(const std::vector<std::uint64_t> &v, std::size_t bytes,
                double seconds) {
  if (v.empty())
    return {};

  auto x = v;
  std::sort(x.begin(), x.end());

  auto pct = [&](double p) {
    return x[std::min(x.size() - 1, static_cast<std::size_t>(p * x.size()))];
  };

  return {bytes / seconds / 1024.0 / 1024.0, pct(.50), pct(.99)};
}

} // namespace bench
