#include "ipc/event_notifier.hpp"
#include "ipc/mutex_channel.hpp"
#include "ipc/socket_transport.hpp"
#include "ipc/spsc_ring.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <algorithm>

namespace {

void check(bool condition, const char *message) {
  if (!condition)
    throw std::runtime_error(message);
}

void test_ring_boundaries() {
  ipc::SpscRing ring(8);
  std::array<std::byte, 8> input{};
  std::array<std::byte, 8> output{};
  check(ring.push(nullptr, 0), "zero-length push failed");
  check(ring.pop(nullptr, 0), "zero-length pop failed");
  check(ring.push(input.data(), input.size()), "full push failed");
  check(!ring.push(input.data(), 1), "full ring accepted data");
  check(ring.pop(output.data(), 4), "partial pop failed");
  check(ring.push(input.data(), 4), "wraparound push failed");
  check(ring.pop(output.data(), 8), "wraparound pop failed");
  check(!ring.pop(output.data(), 1), "empty ring returned data");
  check(!ring.push(input.data(), 9), "oversized push accepted");
}

void test_ring_concurrency() {
  ipc::UnpaddedSpscRing ring(256);
  constexpr std::size_t count = 10000;
  std::thread producer([&] {
    for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
      std::array<std::byte, sizeof(sequence)> message{};
      std::memcpy(message.data(), &sequence, sizeof(sequence));
      while (!ring.push(message.data(), message.size()))
        std::this_thread::yield();
    }
  });
  for (std::uint64_t expected = 0; expected < count; ++expected) {
    std::array<std::byte, sizeof(expected)> message{};
    while (!ring.pop(message.data(), message.size()))
      std::this_thread::yield();
    std::uint64_t actual = 0;
    std::memcpy(&actual, message.data(), sizeof(actual));
    check(actual == expected, "concurrent ring message order mismatch");
  }
  producer.join();
}

void test_socket_transport() {
  auto pair = ipc::SocketTransport::pair();
  const auto pid = fork();
  check(pid >= 0, "socket test fork failed");
  if (pid == 0) {
    try {
      const auto message = pair.second.recv(4);
      check(message[0] == std::byte{1}, "socket payload mismatch");
      pair.second.send(message);
      _exit(0);
    } catch (...) {
      _exit(1);
    }
  }
  const std::array<std::byte, 4> message{std::byte{1}, std::byte{2},
                                          std::byte{3}, std::byte{4}};
  pair.first.send(message);
  const auto reply = pair.first.recv(message.size());
  check(std::equal(reply.begin(), reply.end(), message.begin()),
        "socket acknowledgement mismatch");
  int status = 0;
  waitpid(pid, &status, 0);
  check(WIFEXITED(status) && WEXITSTATUS(status) == 0,
        "socket child failed");
}

void test_mutex_channel() {
  ipc::MutexChannel request(16);
  ipc::MutexChannel reply_channel(16);
  const std::array<std::byte, 4> message{std::byte{5}, std::byte{6},
                                          std::byte{7}, std::byte{8}};
  const auto pid = fork();
  check(pid >= 0, "mutex test fork failed");
  if (pid == 0) {
    try {
      std::array<std::byte, 4> received{};
      request.read(received.data(), received.size());
      check(received == message, "mutex payload mismatch");
      reply_channel.write(received.data(), received.size());
      _exit(0);
    } catch (...) {
      _exit(1);
    }
  }
  request.write(message.data(), message.size());
  std::array<std::byte, 4> response{};
  reply_channel.read(response.data(), response.size());
  check(response == message, "mutex acknowledgement mismatch");
  int status = 0;
  waitpid(pid, &status, 0);
  check(WIFEXITED(status) && WEXITSTATUS(status) == 0, "mutex child failed");
}

void test_event_notifier() {
  ipc::EventNotifier notifier;
  const auto pid = fork();
  check(pid >= 0, "eventfd test fork failed");
  if (pid == 0) {
    try {
      notifier.wait();
      _exit(0);
    } catch (...) {
      _exit(1);
    }
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(1));
  notifier.notify();
  int status = 0;
  waitpid(pid, &status, 0);
  check(WIFEXITED(status) && WEXITSTATUS(status) == 0,
        "eventfd child failed");
}

} // namespace

int main() {
  try {
    test_ring_boundaries();
    test_ring_concurrency();
    test_socket_transport();
    test_mutex_channel();
    test_event_notifier();
  } catch (const std::exception &error) {
    std::cerr << "ipc_test: " << error.what() << '\n';
    return 1;
  }
  return 0;
}
