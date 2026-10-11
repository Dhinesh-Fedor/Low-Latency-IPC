#pragma once

#include "statistics.hpp"

#include <string>

namespace bench {

Stats run(const std::string &mode, std::size_t size, std::size_t iterations);

} // namespace bench
