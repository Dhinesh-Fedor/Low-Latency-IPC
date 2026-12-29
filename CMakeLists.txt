cmake_minimum_required(VERSION 3.16)
project(low_latency_ipc LANGUAGES CXX)

# Benchmark results are meaningless without optimization.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_compile_options(-Wall -Wextra -Wpedantic)
enable_testing()

option(ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
if(ENABLE_SANITIZERS)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()

include_directories(include src)

add_library(ipc_core
  src/socket_transport.cpp
  src/shared_memory.cpp
  src/mutex_channel.cpp
  src/spsc_ring.cpp
  src/event_notifier.cpp
  src/statistics.cpp
)
target_link_libraries(ipc_core PRIVATE pthread)

add_executable(bench main.cpp benchmarks/benchmark.cpp)
target_link_libraries(bench PRIVATE ipc_core pthread)

add_executable(ipc_bench benchmarks/ipc_bench.cpp)
target_link_libraries(ipc_bench PRIVATE ipc_core pthread)

add_executable(ring_test tests/ring_test.cpp)
target_link_libraries(ring_test PRIVATE ipc_core pthread)
add_test(NAME ring_test COMMAND ring_test)

add_executable(ipc_test tests/ipc_test.cpp)
target_link_libraries(ipc_test PRIVATE ipc_core pthread)
add_test(NAME ipc_test COMMAND ipc_test)

# The tests use assert(), which Release builds would otherwise remove.
target_compile_options(ring_test PRIVATE -UNDEBUG)
target_compile_options(ipc_test PRIVATE -UNDEBUG)
