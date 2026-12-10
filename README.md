# Low-Latency Shared-Memory IPC

This project compares request/response communication between two processes using:

- **Unix-domain stream sockets**
- **Shared memory with a process-shared mutex and condition variable**
- **A shared-memory single-producer/single-consumer (SPSC) ring buffer**

The benchmark explores synchronization, data transfer, cache-line padding, and notification overhead. It is a benchmark project, not a general-purpose IPC library.

## Implementation

- SPSC ring with acquire/release atomics and padded or unpadded indices.
- Retry polling with `std::this_thread::yield()` or `eventfd` notification.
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

Each measured run starts a fresh consumer process and performs the same synchronous request/acknowledgement loop for the selected number of iterations. Throughput uses total wall-clock time. p50 and p99 are calculated within each run; the displayed latency values are their means across runs, with sample standard deviations. CPU utilization is aggregated across the benchmark and consumer processes and summarized the same way. The benchmark does not pin processes to CPUs or control system load, so run it on an otherwise idle machine and compare results from the same host and software build.

Example measured on Linux `7.3.6-arch1-2`, x86_64, an 11th Gen Intel Core i5-11400H, with 12 online processors. Each cell is mean round trips/s ± sample standard deviation across five runs, after one warm-up; each run performed 1,000 round trips:

| Payload |      Unix socket |      Shared mutex |      SPSC polling |      SPSC eventfd |
| ------: | ---------------: | ---------------: | ---------------: | ---------------: |
|    64 B | 249,809 ± 7,371 | 239,200 ± 4,186 | 860,529 ± 6,497 | 247,009 ± 2,673 |
|   1 KiB | 149,275 ± 3,169 | 174,669 ± 1,944 | 146,024 ± 1,505 |  95,399 ± 1,722 |
|   4 KiB |  75,549 ± 1,709 |  92,016 ± 1,001 |  40,852 ± 457 |  35,412 ± 299 |
|  64 KiB |  11,218 ± 115 |  10,742 ± 194 |   2,644 ± 23 |   2,530 ± 21 |

At 64 bytes, the SPSC polling mode's mean p99 latency was 1.20 ± 0.04 microseconds; the socket baseline was 8.24 ± 1.45 microseconds. At 64 KiB the SPSC mode was slower than the socket and mutex modes, illustrating that results depend on payload size and this implementation's copy-based ring workload. These are example measurements, not performance guarantees. The five-run sample is useful for demonstrating run-to-run variation, but stronger comparisons should use more iterations and runs on a controlled, otherwise idle system.

CPU utilization can exceed 100% because it sums CPU time consumed by both processes.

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
