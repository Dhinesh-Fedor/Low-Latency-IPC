# Low-Latency Shared-Memory IPC

This project compares request/response communication between two processes using:

- **Unix-domain stream sockets**
- **Shared memory with a process-shared mutex and condition variable**
- **A shared-memory single-producer/single-consumer (SPSC) ring buffer**

The benchmark explores synchronization, data transfer, cache-line padding, and notification overhead. It is a benchmark project, not a general-purpose IPC library.

## Implementation

- SPSC ring with acquire/release atomics and padded or unpadded indices.
- Retry polling with `std::this_thread::yield()` or `eventfd` notification.
- The mutex channel passes data under a process-shared mutex and condition variable; its benchmark also signals each reply through `eventfd`.
- Sequence-numbered requests with payload validation and a fixed 8-byte acknowledgement across the main benchmark modes.
- Throughput, p50/p99 round-trip latency, and aggregate CPU utilization measured at runtime.

## Requirements

- Linux, C++20, CMake 3.16+

## Build and test

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

The default build type is `Release`, because unoptimized benchmark results are misleading.

CTest runs `ring_test` and `ipc_test`. The project builds four executables:

- `ipc_bench` — main cross-process benchmark.
- `bench` — smaller in-process microbenchmark; its results are not directly comparable with `ipc_bench`.
- `ring_test` — ring-buffer boundary and wraparound tests.
- `ipc_test` — IPC message-integrity and producer/consumer tests.

## Run the benchmark

```bash
./build/ipc_bench --mode socket --size 1024 --iterations 100000
./build/ipc_bench --mode shm-mutex --size 1024 --iterations 100000
./build/ipc_bench --mode spsc --size 4096 --iterations 100000
./build/ipc_bench --mode all --size all --iterations 100000 --runs 7 --warmup 2
./build/ipc_bench --mode all --size all --iterations 100000 --runs 7 --warmup 2 --csv
```

Available modes: `socket`, `shm-mutex`, `spsc`, `spsc-unpadded`, `spsc-eventfd`, and `spsc-unpadded-eventfd`. 
`--size all` tests 64, 256, 1024, 4096, and 65536-byte payloads. 
`--runs N` repeats each measurement and reports the mean and sample standard deviation. 
`--warmup N` runs and discards N measurements for each mode and payload size before collecting results. 
Defaults are one measured run and no warm-ups. CSV output includes host metadata as comment lines followed by the result table.

### Measurement method and example results

Each run forks a fresh consumer and performs the same request/acknowledgement workload. Results show mean ± sample standard deviation across runs; CPU use includes both processes. Processes are not CPU-pinned, so results vary with host and system load. CPU use may exceed 100% because both processes are counted.

Example results: Linux `7.3.10-arch1-1`, x86_64, Intel Core i5-11400H, Release build; five runs and one warm-up. Each run has 100,000 round trips, or 10,000 at 64 KiB. Cells show mean round trips per second ± sample standard deviation:

| Payload |       Unix socket |      Shared mutex |       SPSC polling |     SPSC eventfd |
| ------: | ----------------: | ----------------: | -----------------: | ---------------: |
|    64 B |  263,307 ± 12,237 |  225,600 ± 20,001 | 2,050,616 ± 24,798 |  276,591 ± 9,142 |
|   1 KiB |   222,529 ± 1,708 |  224,871 ± 13,860 | 1,152,771 ± 29,732 | 259,335 ± 10,020 |
|   4 KiB |   134,527 ± 8,298 |   178,787 ± 3,765 |    488,632 ± 3,325 |  194,144 ± 3,784 |
|  64 KiB |      31,999 ± 801 |      36,675 ± 641 |       41,697 ± 508 |     37,409 ± 558 |

At 64 B, SPSC polling latency was 424 ns at p50 and 604 ns at p99, versus 3.63 µs and 6.19 µs for sockets. The advantage shrinks as payloads grow, because copying and checking the data starts to dominate. Polling also keeps about two CPU cores busy, while the eventfd variant uses less than one.

The machine was running other work during these measurements, so treat them as illustrative and use an idle system for stronger comparisons.

### Copying in the ring

The ring originally copied one byte at a time and computed `% capacity` for every byte. It now uses at most two `memcpy` calls per message: up to the end of the buffer, then the wrapped part. Median of three alternating Release runs, in SPSC polling round trips per second:

| Payload | Byte loop |  `memcpy` | Speedup |
| ------: | --------: | --------: | ------: |
|    64 B | 1,311,252 | 2,047,621 |    1.6x |
|   4 KiB |    46,376 |   478,362 |   10.3x |
|  64 KiB |     2,939 |    40,899 |   13.9x |

## Make targets

```bash
make all
make test-ring
make test-socket SIZE=1024 ITERATIONS=10000
make test-shm-mutex SIZE=1024 ITERATIONS=10000
make test-spsc SIZE=1024 ITERATIONS=10000
make test-spsc-unpadded SIZE=1024 ITERATIONS=10000
make test-spsc-eventfd SIZE=1024 ITERATIONS=10000
make test-spsc-unpadded-eventfd SIZE=1024 ITERATIONS=10000
```

**Correctness tests:** Run `ctest --test-dir build --output-on-failure` to run both test executables. The `make test-socket`, `make test-shm-mutex`, and `make test-spsc*` targets run benchmarks; despite their names, they are not correctness tests. `make test-ring` runs CTest.

## Limitations

- Uses Linux-specific APIs including `mmap`, `fork`, Unix sockets, process-shared pthread synchronization, and `eventfd`.
- Does not recover a process-shared mutex or condition variable if a process exits while holding it.
- Measures a two-process SPSC request/acknowledgement workload; results are sensitive to system conditions and do not represent every IPC workload.

## License

MIT
