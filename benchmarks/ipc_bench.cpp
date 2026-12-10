// Fork-per-run benchmark for equivalent request/acknowledgement workloads.

#include "ipc/event_notifier.hpp"
#include "ipc/mutex_channel.hpp"
#include "ipc/shared_memory.hpp"
#include "ipc/socket_transport.hpp"
#include "ipc/spsc_ring.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <new>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <sys/utsname.h>
#include <sys/wait.h>
#include <sys/resource.h>
#include <unistd.h>
#include <vector>

namespace {

constexpr std::size_t kMaxPayload = 65536;

struct SharedStatus {
  std::atomic<bool> stop{false};
  std::atomic<bool> failed{false};
};

struct Result {
  double seconds;
  std::vector<std::uint64_t> latency_ns;
  double cpu_percent;
};

struct Summary {
  double throughput_mean;
  double throughput_sd;
  double p50_mean;
  double p50_sd;
  double p99_mean;
  double p99_sd;
  double cpu_mean;
  double cpu_sd;
};

void fail(SharedStatus *status) {
  status->failed.store(true, std::memory_order_release);
  status->stop.store(true, std::memory_order_release);
}

void check_status(const SharedStatus *status) {
  if (status->failed.load(std::memory_order_acquire))
    throw std::runtime_error("consumer reported a validation failure");
}

std::vector<std::byte> make_message(std::size_t size, std::uint64_t sequence) {
  std::vector<std::byte> message(size);
  if (size < sizeof(sequence))
    throw std::invalid_argument("message size must include a sequence number");
  std::memcpy(message.data(), &sequence, sizeof(sequence));
  const auto fill = static_cast<std::byte>(sequence % 251);
  std::fill(message.begin() + sizeof(sequence), message.end(), fill);
  return message;
}

void validate_message(const std::byte *message, std::size_t size,
                      std::uint64_t expected_sequence) {
  std::uint64_t sequence = 0;
  std::memcpy(&sequence, message, sizeof(sequence));
  if (sequence != expected_sequence)
    throw std::runtime_error("sequence number mismatch");
  const auto fill = static_cast<std::byte>(expected_sequence % 251);
  for (std::size_t i = sizeof(sequence); i < size; ++i) {
    if (message[i] != fill)
      throw std::runtime_error("payload corruption detected");
  }
}

std::uint64_t read_sequence(const std::byte *message) {
  std::uint64_t sequence = 0;
  std::memcpy(&sequence, message, sizeof(sequence));
  return sequence;
}

std::array<std::byte, sizeof(std::uint64_t)>
make_ack(std::uint64_t sequence) {
  std::array<std::byte, sizeof(sequence)> ack{};
  std::memcpy(ack.data(), &sequence, sizeof(sequence));
  return ack;
}

double cpu_seconds() {
  rusage self{}, children{};
  if (getrusage(RUSAGE_SELF, &self) != 0 ||
      getrusage(RUSAGE_CHILDREN, &children) != 0)
    throw std::runtime_error("getrusage failed");
  const auto seconds = [](const timeval &value) {
    return static_cast<double>(value.tv_sec) +
           static_cast<double>(value.tv_usec) / 1'000'000.0;
  };
  return seconds(self.ru_utime) + seconds(self.ru_stime) +
         seconds(children.ru_utime) + seconds(children.ru_stime);
}

template <typename Ring>
Ring *make_ring(ipc::SharedMemory &memory, std::size_t capacity) {
  auto *storage = static_cast<std::byte *>(memory.data());
  const auto data_offset = (sizeof(Ring) + 63) & ~std::size_t(63);
  auto *ring = new (storage) Ring(storage + data_offset, capacity);
  return ring;
}

template <typename Ring>
Result run_shared_ring(std::size_t size, std::uint64_t count, bool event_mode) {
  ipc::SharedMemory status_memory(sizeof(SharedStatus));
  auto *status = new (status_memory.data()) SharedStatus{};
  const auto data_offset = (sizeof(Ring) + 63) & ~std::size_t(63);
  ipc::SharedMemory request_memory(data_offset + size * 8);
  ipc::SharedMemory reply_memory(data_offset + size * 8);
  auto *request = make_ring<Ring>(request_memory, size * 8);
  auto *reply = make_ring<Ring>(reply_memory, size * 8);
  ipc::EventNotifier request_ready;
  ipc::EventNotifier reply_ready;

  const auto pid = fork();
  if (pid < 0)
    throw std::runtime_error("fork failed");
  if (pid == 0) {
    try {
      std::vector<std::byte> received(size);
      for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
        if (event_mode)
          request_ready.wait();
        while (!request->pop(received.data(), size)) {
          if (status->stop.load(std::memory_order_acquire))
            _exit(2);
          std::this_thread::yield();
        }
        validate_message(received.data(), size, sequence);
        const auto ack = make_ack(sequence);
        while (!reply->push(ack.data(), ack.size())) {
          if (status->stop.load(std::memory_order_acquire))
            _exit(2);
          std::this_thread::yield();
        }
        if (event_mode)
          reply_ready.notify();
      }
      _exit(0);
    } catch (...) {
      fail(status);
      if (event_mode)
        reply_ready.notify();
      _exit(3);
    }
  }

  const auto cpu_start = cpu_seconds();
  Result result{0, {}, 0};
  result.latency_ns.reserve(static_cast<std::size_t>(count));
  std::array<std::byte, sizeof(std::uint64_t)> ack{};
  const auto begin = std::chrono::steady_clock::now();
  try {
    for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
      const auto message = make_message(size, sequence);
      const auto start = std::chrono::steady_clock::now();
      while (!request->push(message.data(), size)) {
        check_status(status);
        std::this_thread::yield();
      }
      if (event_mode)
        request_ready.notify();
      if (event_mode) {
        reply_ready.wait();
        check_status(status);
      } else {
        while (!reply->pop(ack.data(), ack.size())) {
          check_status(status);
          std::this_thread::yield();
        }
      }
      if (event_mode && !reply->pop(ack.data(), ack.size()))
        throw std::runtime_error("eventfd signalled without a reply");
      if (read_sequence(ack.data()) != sequence)
        throw std::runtime_error("acknowledgement mismatch");
      result.latency_ns.push_back(static_cast<std::uint64_t>(
          std::chrono::duration<double, std::nano>(
              std::chrono::steady_clock::now() - start)
              .count()));
    }
  } catch (...) {
    status->stop.store(true, std::memory_order_release);
    if (event_mode)
      request_ready.notify();
    waitpid(pid, nullptr, 0);
    throw;
  }
  result.seconds =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - begin)
          .count();
  status->stop.store(true, std::memory_order_release);
  int child_status = 0;
  waitpid(pid, &child_status, 0);
  if (!WIFEXITED(child_status) || WEXITSTATUS(child_status) != 0)
    throw std::runtime_error("consumer process failed");
  result.cpu_percent =
      (cpu_seconds() - cpu_start) / result.seconds * 100.0;
  return result;
}

Result run_mutex(std::size_t size, std::uint64_t count) {
  const auto storage = ipc::MutexChannel::storage_size(size);
  ipc::SharedMemory status_memory(sizeof(SharedStatus));
  auto *status = new (status_memory.data()) SharedStatus{};
  const auto mapping_size = sizeof(ipc::MutexChannel) + 64 + storage;
  ipc::SharedMemory request_memory(mapping_size);
  ipc::SharedMemory reply_memory(mapping_size);
  auto *request_storage =
      static_cast<std::byte *>(request_memory.data()) + 64;
  auto *reply_storage = static_cast<std::byte *>(reply_memory.data()) + 64;
  auto *request =
      new (request_memory.data()) ipc::MutexChannel(request_storage, size);
  auto *reply = new (reply_memory.data())
      ipc::MutexChannel(reply_storage, size);
  ipc::EventNotifier reply_ready;
  const auto pid = fork();
  if (pid < 0)
    throw std::runtime_error("fork failed");
  if (pid == 0) {
    try {
      std::vector<std::byte> message(size);
      for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
        request->read(message.data(), size);
        validate_message(message.data(), size, sequence);
        const auto ack = make_ack(sequence);
        reply->write(ack.data(), ack.size());
        reply_ready.notify();
      }
      _exit(0);
    } catch (...) {
      fail(status);
      reply_ready.notify();
      _exit(3);
    }
  }

  const auto cpu_start = cpu_seconds();
  Result result{0, {}, 0};
  result.latency_ns.reserve(static_cast<std::size_t>(count));
  std::array<std::byte, sizeof(std::uint64_t)> ack{};
  const auto begin = std::chrono::steady_clock::now();
  try {
    for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
      const auto message = make_message(size, sequence);
      const auto start = std::chrono::steady_clock::now();
      request->write(message.data(), size);
      reply_ready.wait();
      check_status(status);
      reply->read(ack.data(), ack.size());
      if (read_sequence(ack.data()) != sequence)
        throw std::runtime_error("acknowledgement mismatch");
      result.latency_ns.push_back(static_cast<std::uint64_t>(
          std::chrono::duration<double, std::nano>(
              std::chrono::steady_clock::now() - start)
              .count()));
    }
  } catch (...) {
    status->stop.store(true, std::memory_order_release);
    reply_ready.notify();
    waitpid(pid, nullptr, 0);
    throw;
  }
  result.seconds =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - begin)
          .count();
  int child_status = 0;
  waitpid(pid, &child_status, 0);
  if (!WIFEXITED(child_status) || WEXITSTATUS(child_status) != 0)
    throw std::runtime_error("consumer process failed");
  result.cpu_percent =
      (cpu_seconds() - cpu_start) / result.seconds * 100.0;
  return result;
}

Result run_socket(std::size_t size, std::uint64_t count) {
  auto pair = ipc::SocketTransport::pair();
  const auto pid = fork();
  if (pid < 0)
    throw std::runtime_error("fork failed");
  if (pid == 0) {
    try {
      std::vector<std::byte> message(size);
      std::array<std::byte, sizeof(std::uint64_t)> ack{};
      for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
        message = pair.second.recv(size);
        validate_message(message.data(), size, sequence);
        ack = make_ack(sequence);
        pair.second.send(ack);
      }
      _exit(0);
    } catch (...) {
      _exit(3);
    }
  }

  const auto cpu_start = cpu_seconds();
  Result result{0, {}, 0};
  result.latency_ns.reserve(static_cast<std::size_t>(count));
  const auto begin = std::chrono::steady_clock::now();
  try {
    for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
      const auto message = make_message(size, sequence);
      const auto start = std::chrono::steady_clock::now();
      pair.first.send(message);
      const auto ack = pair.first.recv(sizeof(sequence));
      if (read_sequence(ack.data()) != sequence)
        throw std::runtime_error("acknowledgement mismatch");
      result.latency_ns.push_back(static_cast<std::uint64_t>(
          std::chrono::duration<double, std::nano>(
              std::chrono::steady_clock::now() - start)
              .count()));
    }
  } catch (...) {
    waitpid(pid, nullptr, 0);
    throw;
  }
  result.seconds =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - begin)
          .count();
  int child_status = 0;
  waitpid(pid, &child_status, 0);
  if (!WIFEXITED(child_status) || WEXITSTATUS(child_status) != 0)
    throw std::runtime_error("consumer process failed");
  result.cpu_percent =
      (cpu_seconds() - cpu_start) / result.seconds * 100.0;
  return result;
}

std::uint64_t percentile(const Result &result, double p) {
  auto values = result.latency_ns;
  std::sort(values.begin(), values.end());
  return values[std::min(values.size() - 1,
                         static_cast<std::size_t>(p * values.size()))];
}

std::pair<double, double> mean_sd(const std::vector<double> &values) {
  const double mean = std::accumulate(values.begin(), values.end(), 0.0) /
                      static_cast<double>(values.size());
  if (values.size() < 2)
    return {mean, 0.0};
  double squared = 0;
  for (const auto value : values)
    squared += (value - mean) * (value - mean);
  return {mean, std::sqrt(squared / static_cast<double>(values.size() - 1))};
}

Summary summarize(const std::vector<Result> &runs, std::uint64_t count) {
  std::vector<double> throughput, p50, p99, cpu;
  for (const auto &run : runs) {
    throughput.push_back(static_cast<double>(count) / run.seconds);
    p50.push_back(static_cast<double>(percentile(run, .50)));
    p99.push_back(static_cast<double>(percentile(run, .99)));
    cpu.push_back(run.cpu_percent);
  }
  const auto [throughput_mean, throughput_sd] = mean_sd(throughput);
  const auto [p50_mean, p50_sd] = mean_sd(p50);
  const auto [p99_mean, p99_sd] = mean_sd(p99);
  const auto [cpu_mean, cpu_sd] = mean_sd(cpu);
  return {throughput_mean, throughput_sd, p50_mean, p50_sd,
          p99_mean,       p99_sd,       cpu_mean, cpu_sd};
}

std::string cpu_model() {
  std::ifstream cpuinfo("/proc/cpuinfo");
  std::string line;
  while (std::getline(cpuinfo, line)) {
    const auto separator = line.find(':');
    if (separator == std::string::npos)
      continue;
    const auto key = line.substr(0, separator);
    if (key.find("model name") == 0 || key.find("Hardware") == 0)
      return line.substr(separator + 2);
  }
  return "unknown";
}

void print_host(bool csv) {
  utsname system{};
  if (::uname(&system) != 0)
    throw std::runtime_error("uname failed");
  const auto processors = ::sysconf(_SC_NPROCESSORS_ONLN);
  if (csv) {
    std::cout << "# system=" << system.sysname << ' ' << system.release << '\n'
              << "# machine=" << system.machine << '\n'
              << "# cpu=" << cpu_model() << '\n'
              << "# online_processors=" << processors << '\n';
  } else {
    std::cout << "System: " << system.sysname << ' ' << system.release
              << " (" << system.machine << ")\nCPU: " << cpu_model()
              << "\nOnline processors: " << processors << '\n';
  }
}

void run_mode(const std::string &mode, std::size_t size, std::uint64_t count,
              Result &result) {
  if (mode == "socket")
    result = run_socket(size, count);
  else if (mode == "shm-mutex")
    result = run_mutex(size, count);
  else if (mode == "spsc")
    result = run_shared_ring<ipc::SpscRing>(size, count, false);
  else if (mode == "spsc-unpadded")
    result = run_shared_ring<ipc::UnpaddedSpscRing>(size, count, false);
  else if (mode == "spsc-eventfd")
    result = run_shared_ring<ipc::SpscRing>(size, count, true);
  else if (mode == "spsc-unpadded-eventfd")
    result = run_shared_ring<ipc::UnpaddedSpscRing>(size, count, true);
  else
    throw std::runtime_error("unknown mode: " + mode);
}

} // namespace

int main(int argc, char **argv) {
  try {
    std::string mode = "all";
    std::size_t size = 1024;
    std::uint64_t count = 10000;
    std::size_t runs = 1;
    std::size_t warmups = 0;
    bool all_sizes = false;
    bool csv = false;
    for (int i = 1; i < argc; ++i) {
      const std::string argument = argv[i];
      if (argument == "--csv") {
        csv = true;
      } else if ((argument == "--mode" || argument == "--size" ||
                  argument == "--iterations" || argument == "--runs" ||
                  argument == "--warmup") &&
                 i + 1 < argc) {
        const std::string value = argv[++i];
        if (argument == "--mode")
          mode = value;
        else if (argument == "--size") {
          if (value == "all")
            all_sizes = true;
          else
            size = std::stoull(value);
        } else if (argument == "--iterations") {
          count = std::stoull(value);
        } else if (argument == "--runs") {
          runs = std::stoull(value);
        } else {
          warmups = std::stoull(value);
        }
      } else {
        throw std::runtime_error(
            "usage: ipc_bench --mode socket|shm-mutex|spsc|"
            "spsc-unpadded|spsc-eventfd|spsc-unpadded-eventfd|all "
            "--size N|all --iterations N [--runs N] [--warmup N] [--csv]");
      }
    }
    if ((!all_sizes && (size < sizeof(std::uint64_t) || size > kMaxPayload)) ||
        count == 0 || runs == 0)
      throw std::runtime_error(
          "size must be 8..65536 and iterations must be positive");
    const std::vector<std::size_t> sizes =
        all_sizes ? std::vector<std::size_t>{64, 256, 1024, 4096, 65536}
                  : std::vector<std::size_t>{size};
    const std::vector<std::string> modes =
        mode == "all"
            ? std::vector<std::string>{"socket", "shm-mutex", "spsc",
                                       "spsc-unpadded", "spsc-eventfd",
                                       "spsc-unpadded-eventfd"}
            : std::vector<std::string>{mode};
    print_host(csv);
    if (csv)
      std::cout << "mode,size,iterations,runs,warmups,throughput_mean,"
                   "throughput_sd,p50_mean_ns,p50_sd_ns,p99_mean_ns,p99_sd_ns,"
                   "cpu_mean_percent,cpu_sd_percent\n";
    else
      std::cout << "Mode Size Iterations Runs Warmups Throughput(rt/s, mean +/-"
                   " SD) p50(ns, mean +/- SD) p99(ns, mean +/- SD) CPU(%, mean"
                   " +/- SD)\n";
    for (const auto current_size : sizes) {
      for (const auto &current_mode : modes) {
        for (std::size_t i = 0; i < warmups; ++i) {
          Result ignored;
          run_mode(current_mode, current_size, count, ignored);
        }
        std::vector<Result> results;
        results.reserve(runs);
        for (std::size_t i = 0; i < runs; ++i) {
          Result result;
          run_mode(current_mode, current_size, count, result);
          results.push_back(std::move(result));
        }
        const auto summary = summarize(results, count);
        if (csv) {
          std::cout << current_mode << ',' << current_size << ',' << count
                    << ',' << runs << ',' << warmups << ','
                    << summary.throughput_mean << ',' << summary.throughput_sd
                    << ',' << summary.p50_mean << ',' << summary.p50_sd << ','
                    << summary.p99_mean << ',' << summary.p99_sd << ','
                    << summary.cpu_mean << ',' << summary.cpu_sd << '\n';
        } else {
          std::cout << std::fixed << std::setprecision(2) << current_mode << ' '
                    << current_size << ' ' << count << ' ' << runs << ' '
                    << warmups << ' ' << summary.throughput_mean << " +/- "
                    << summary.throughput_sd << ' ' << summary.p50_mean
                    << " +/- " << summary.p50_sd << ' ' << summary.p99_mean
                    << " +/- " << summary.p99_sd << ' ' << summary.cpu_mean
                    << " +/- " << summary.cpu_sd << '\n';
        }
      }
    }
  } catch (const std::exception &error) {
    std::cerr << "ipc_bench: " << error.what() << '\n';
    return 1;
  }
  return 0;
}
