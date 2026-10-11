#include "benchmark/benchmark.hpp"

#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>

int main(int argc, char **argv) {
  try {
    std::string mode = "spsc";
    std::size_t size = 1024, iterations = 100000;

    for (int i = 1; i < argc; ++i) {
      const std::string argument = argv[i];
      if (argument == "--mode" && i + 1 < argc)
        mode = argv[++i];
      else if (argument == "--size" && i + 1 < argc)
        size = std::stoull(argv[++i]);
      else if (argument == "--iterations" && i + 1 < argc)
        iterations = std::stoull(argv[++i]);
      else
        throw std::invalid_argument(
            "usage: bench [--mode socket|spsc] [--size N] [--iterations N]");
    }
    if ((mode != "socket" && mode != "spsc") || size == 0 || iterations == 0)
      throw std::invalid_argument(
          "mode must be socket or spsc; size and iterations must be positive");

    auto print = [&](const std::string &m) {
      auto s = bench::run(m, size, iterations);
      std::cout << m << " size=" << size << " throughput=" << s.throughput_mbps
                << " MiB/s p50=" << s.p50_ns << " ns p99=" << s.p99_ns
                << " ns\n";
    };

    if (argc == 1) {
      print("socket");
      print("spsc");
    } else {
      print(mode);
    }

    return 0;
  } catch (const std::exception &error) {
    std::cerr << "bench: " << error.what() << '\n';
    return 1;
  }
}
