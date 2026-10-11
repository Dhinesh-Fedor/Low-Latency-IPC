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
./build/ipc_bench --mode all --size all --iterations 10000
./build/ipc_bench --mode all --size all --iterations 10000 --csv
```

Available modes: `socket`, `shm-mutex`, `spsc`, `spsc-unpadded`, `spsc-eventfd`, and `spsc-unpadded-eventfd`. `--size all` tests 64, 256, 1024, 4096, and 65536-byte payloads. CSV output is available with `--csv`.

### Example output

Sample output from a short 64-byte, 1,000-iteration run:

```text
Mode                         Size (bytes)   Iterations   Round Trips/s   p50 Latency (ns)   p99 Latency (ns)   CPU (%)
socket                       64             1,000         55,380.7        11,938             131,983             93.6986
shm-mutex                    64             1,000         48,013.9        18,157             129,019             76.5150
spsc                         64             1,000        748,612.0           791               3,215            206.0930
spsc-unpadded                64             1,000        877,095.0           761               1,161            202.9600
spsc-eventfd                 64             1,000         61,984.8        13,269              73,958             76.2413
spsc-unpadded-eventfd        64             1,000         34,948.8        18,016              47,860             52.9999
```

*Note: These are sample measurements from a single run. Results vary with CPU architecture, scheduling, and system load. CPU utilization can exceed 100% when multiple processes use CPU time concurrently.*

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

Despite the `test-` prefix, only `make test-ring` runs the registered correctness tests; the other `test-*` targets run benchmark modes. Use CTest to run both correctness test executables.

## Limitations

- Uses Linux-specific APIs including `mmap`, `fork`, Unix sockets, process-shared pthread synchronization, and `eventfd`.
- Does not recover a process-shared mutex or condition variable if a process exits while holding it.
- Measures a two-process SPSC request/acknowledgement workload; results are sensitive to system conditions and do not represent every IPC workload.

## License

MIT
