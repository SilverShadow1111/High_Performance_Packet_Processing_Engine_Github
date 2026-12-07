# High-Performance Packet Processing Engine

A C++20/Linux systems programming project that develops a UDP packet receiver from a simple single-threaded loop into a measured producer-consumer pipeline. The repository emphasizes concurrency correctness, reproducible experiments, and evidence-driven optimization, with documented benchmark results, validation rules, and limitations.

The engine is intentionally compact. Its `PacketProcessor` currently performs lightweight accounting rather than application-specific computation, making queue synchronization, socket I/O, scheduling, allocation, and shutdown behavior visible enough to study.

## Project Overview

The receiver listens on UDP loopback, validates a 12-byte big-endian wire header, deserializes an owning `Packet`, and records packet and payload statistics. It supports two execution architectures:

- **Single-threaded:** receive, validate, deserialize, and process on the main thread.
- **Pipeline:** one UDP producer feeds a bounded blocking queue shared by 1–256 long-lived `std::jthread` consumers, each with thread-confined processor state.

The pipeline can independently batch queue transfers and Linux UDP reception, reuse selected vector capacities, and choose between the original `Broadcast` queue notification policy and waiter-aware `Handoff`. Defaults preserve the simplest historical paths: single-threaded mode, or one pipeline worker with queue batch size 1, I/O batch size 1, no reuse, and Broadcast notification.

## Key Features

- C++20 ownership and concurrency: RAII, move semantics, `std::span`, `std::jthread`, atomics, condition variables, and cross-thread exception propagation.
- Bounded blocking MPMC `PacketQueue` with FIFO ownership transfer, close-and-drain semantics, single-packet and partial batch APIs, and caller-owned reusable dequeue buffers.
- Linux UDP reception through `recvmsg()` or `recvmmsg()` with per-datagram truncation and protocol validation.
- Independent queue batching (`--batch-size`) and receive batching (`--io-batch-size`).
- Optional single-threaded payload-capacity reuse and worker-local consumer-vector reuse.
- Backward-compatible Broadcast notification plus waiter-aware Handoff notification.
- Graceful SIGINT shutdown: stop reception, flush pending packets, close, drain, join, reduce statistics, and report.
- GoogleTest coverage for serialization, processing, queue semantics, batching, close/drain behavior, concurrency, and Handoff progress.
- A standard-library benchmark runner with randomized repetition blocks, strict accounting validation, raw logs, CSV summaries, and environment metadata.
- Six stages of formal performance experiments, comprising 1,050 benchmark trials across 210 configurations, with Matplotlib performance visualizations.

## System Architecture

```mermaid
flowchart TD
    S[UDP sender] --> K[Linux socket receive buffer]
    K --> R[Main thread: recvmsg or recvmmsg]
    R --> V[Per-datagram validation and deserialization]
    V --> M{Pipeline enabled?}

    M -->|No: default| SP[Thread-local PacketProcessor]
    SP --> SS[Final statistics]

    M -->|Yes| PB[Optional producer-local queue batch]
    PB --> Q[Bounded blocking PacketQueue<br/>Broadcast or waiter-aware Handoff]
    Q --> W0[Worker 0<br/>local processor and statistics]
    Q --> W1[Worker 1<br/>local processor and statistics]
    Q --> WN[Worker N<br/>local processor and statistics]
    W0 --> A[Reduce after all workers join]
    W1 --> A
    WN --> A
    A --> PS[Aggregate and per-worker statistics]
```

The main thread is the only socket reader and queue producer. Queue batch size controls how many valid `Packet` objects are transferred per queue operation; I/O batch size controls how many datagrams `recvmmsg()` may return per receive call. These dimensions are independent. Workers process packets after the queue mutex has been released, and each worker exclusively owns its processor, completion timestamp, exception slot, and optional reusable consumer vector.

The queue is implemented with `std::queue`, one mutex, and separate `not_empty`/`not_full` condition variables. Broadcast preserves the original batch `notify_all()` behavior. Handoff tracks predicate waiters under the same mutex and uses `notify_one()` plus notification chaining when queue state can satisfy another waiter. It does not promise fairness or starvation freedom. `close()` always wakes all waiters so queued packets can be drained safely.

FIFO dequeue order does not imply FIFO processing completion, per-flow ordering, or equal worker distribution.

## Performance Highlights

All ratios below use matching groups within the same experiment unless explicitly described as historical context. They are **receiver throughput ratios under a fixed submitted UDP load**, not fixed-effective-work execution-time speedups; packet loss changes how much work the receiver actually completes.

| Experiment | Matched comparison | Mean receiver PPS | Mean estimated loss | Result |
| --- | --- | ---: | ---: | --- |
| V3 queue batching | W4, batch 1 → 128 | 128,705.434 → 902,010.360 | 89.23862% → 0.29202% | 7.0083× throughput |
| V4 UDP I/O batching | W4/Q32, I/O 1 → 128 | 563,202.584 → 709,209.732 | 39.02740% → 21.45946% | 1.2592× throughput |
| V5 payload reuse | 256-byte baseline → reuse | ratio 0.987569 | 0.55918% → 1.42198% | 99.9999% fewer observed capacity-growth events, but 1.24% lower throughput |
| V6 notification | W8/Q32/I1, Broadcast → Handoff | 345,447.331 → 939,322.356 | 63.13576% → 0.90794% | 2.7191× throughput |

V3 shows why batching was introduced: amortizing queue operations substantially mitigated the negative scaling of fine-grained packet handoff. It did not establish linear scaling or a universal best batch size.

![Queue batching throughput across worker counts](docs/figures/02_queue_batching.png)

V6 provides the strongest matched notification result, but it is configuration-dependent: Handoff improved 13 of 24 matched groups and reduced throughput in 11. For example, W8/Q128/I32 worker imbalance fell from 59.6555% to 1.8383%, while mean throughput also fell from 885,127.752 to 835,533.432 PPS. Better load balance alone is not proof of better scalability.

![Broadcast versus Handoff at queue batch 32 and I/O batch 32](docs/figures/05_notification_handoff.png)

Exploratory V6 function-level profiling supports the intended mechanism. At W8/Q32/I32, the normalized sampled CPU cost attributed to the observed producer wake-up branch fell from 1.852999 to 0.252740 microseconds per processed packet (86.36%). At Q128 it fell from 0.485995 to 0.056251 microseconds (88.43%), even though throughput regressed. These are single-run, sampling-weight estimates for one observed branch—not exact function timings, wake-up counts, or a complete causal decomposition.

![Exploratory normalized producer wake-up cost](docs/figures/06_synchronization_cost.png)

Memory reuse is deliberately presented as a mixed result. V5 reduced payload or outer consumer-vector capacity-growth rates by roughly 99.89%–99.9999%, but matched throughput ratios ranged from 0.9555 to 1.1037. The retained opt-in mechanisms work as capacity-reuse tools; the measurements do not justify enabling them by default or identifying userspace allocation as the dominant pipeline bottleneck.

Additional figures:

- [V2 multi-worker scaling](docs/figures/01_multi_worker_scaling.png)
- [V4 UDP I/O batching](docs/figures/03_udp_io_batching.png)
- [V5 memory reuse A/B ratios](docs/figures/04_memory_reuse.png)

## Optimization Journey (V1–V6)

| Stage | Question | Main evidence |
| --- | --- | --- |
| V1 — Single-threaded | What is the original receiver baseline? | Measured single-threaded throughput, loss, and variability for four payload sizes. |
| V2 — Multi-worker | Does adding consumers improve this lightweight workload? | At 256 bytes, pipeline W1 → W8 fell from 935,125.840 to 125,257.653 PPS (−86.61%). |
| V3 — Queue batching | Can queue-operation amortization recover throughput? | Large batches substantially reduced queue operations and mitigated negative scaling. |
| V4 — Batch UDP I/O | What changes when `recvmmsg()` is independent of queue batching? | Highest mean was W1/Q1/I32 at 1,111,487.192 PPS, 14.71% above the contemporary single-threaded reference; gains were not universal. |
| V5 — Memory reuse | Do fewer vector capacity-growth events improve throughput? | Capacity growth collapsed, while throughput changes remained small and mixed. |
| V6 — Advanced queue | Can waiter-aware notification reduce wake-up cost? | Selected multi-worker Q32 groups improved strongly; other groups were neutral or regressed. |

Cross-version values describe the engineering history, not controlled A/B comparisons: commits, instrumentation, sender rates, processed workloads, and system state differ. Within each experiment, comparisons use matching configurations, and high-loss trials and outliers are retained in the analysis.

## Build and Run

Requirements are a Linux environment, a C++20 compiler, CMake 3.16 or newer, and pthreads. The first configure may need network access because CMake fetches GoogleTest 1.15.2.

```bash
# Debug
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel

# Release
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release --parallel
```

The receiver binds to `127.0.0.1:9000`. Start it in one terminal, run the sender in another, then press Ctrl+C in the receiver terminal to request graceful shutdown.

```bash
# Original single-threaded path
./build-release/udp_receiver --quiet
./build-release/udp_sender 100000 256

# Multi-worker pipeline with queue and UDP I/O batching
./build-release/udp_receiver \
    --pipeline --quiet \
    --workers 4 \
    --queue-capacity 4096 \
    --batch-size 32 \
    --io-batch-size 32 \
    --queue-notification handoff
./build-release/udp_sender 1000000 256
```

Receiver options:

| Option | Meaning |
| --- | --- |
| `--quiet` | Suppress per-packet output; keep startup and final statistics. |
| `--pipeline` | Enable the producer-consumer path. |
| `--queue-capacity N` | Bounded capacity in individual packets; default 4096. |
| `--workers N` | Consumer threads, 1–256; default 1. |
| `--batch-size N` | Queue batch size, 1–1024; default 1. |
| `--io-batch-size N` | Receive batch size, 1–1024; 1 uses `recvmsg()`, larger values use `recvmmsg()`. |
| `--queue-notification broadcast\|handoff` | Queue notification policy; default Broadcast. |
| `--reuse-payload-buffer` | Reuse payload capacity in single-threaded mode only. |
| `--reuse-consumer-buffer` | Reuse each worker's outer dequeue vector; requires pipeline mode and queue batch size greater than 1. |

The two reuse flags are mutually exclusive. Pipeline-only options are rejected outside pipeline mode. The sender syntax is `udp_sender [packet_count] [payload_size]`; payload size may be 0–2036 bytes.

## Testing

```bash
ctest --test-dir build --output-on-failure
ctest --test-dir build-release --output-on-failure

# Focused repeated queue-notification checks
./build/packet_tests \
    --gtest_filter='PacketQueueHandoffTest.*' \
    --gtest_repeat=20 \
    --gtest_break_on_failure
```

The suite covers packet construction, serialization and reusable deserialization, processor accounting, bounded queue behavior, single and batch ownership transfer, caller-owned batch reuse, blocking and close/drain paths, finite MPMC exact-once checks, and Handoff progress. These tests are evidence for covered cases, not a proof over every possible thread interleaving; no ThreadSanitizer result is claimed here.

## Benchmarking and Profiling

`benchmarks/run_benchmark.py` uses only the Python standard library. It launches fresh receiver processes sequentially, captures raw stdout/stderr directly to files, validates accounting and configuration output, retains failed trials, and writes `raw_results.csv`, `summary.csv`, `worker_results.csv`, and `environment.json` in a unique results directory.

Available modes are `single-threaded`, `scalability`, `batching`, `io-batching`, `memory-reuse`, and `queue-notification`:

```bash
# Backward-compatible default benchmark
python3 benchmarks/run_benchmark.py

# Current Broadcast/Handoff factorial benchmark
python3 benchmarks/run_benchmark.py --mode queue-notification
```

The default queue-notification experiment contains 48 configurations and 240 sequential trials: workers 1/2/4/8, queue batches 1/32/128, I/O batches 1/32, both policies, and five seeded repetitions.

The historical benchmark datasets and raw logs are stored locally and are not included in the repository. The generated performance figures are retained in `docs/figures/`. The figure-generation script, `benchmarks/plot_results.py`, requires Matplotlib and the corresponding historical benchmark datasets.

Representative manual profiling commands are:

```bash
sudo perf stat \
    -e task-clock,context-switches,cpu-migrations,page-faults \
    -- ./build-release/udp_receiver \
    --pipeline --quiet --workers 8 --queue-capacity 4096 \
    --batch-size 32 --io-batch-size 32 \
    --queue-notification handoff

sudo perf record -e cpu-clock -F 999 -g \
    -o /tmp/packet.perf.data \
    -- ./build-release/udp_receiver \
    --pipeline --quiet --workers 8 --queue-capacity 4096 \
    --batch-size 32 --io-batch-size 32 \
    --queue-notification handoff

sudo perf report -i /tmp/packet.perf.data \
    --stdio --no-children --sort comm,dso,symbol | head -n 100

nstat -az | grep -E 'Udp(InDatagrams|InErrors|RcvbufErrors|SndbufErrors)'
```

The profiling experiments were exploratory and used software `cpu-clock`/task counters under WSL2. They did not provide hardware IPC, cache-miss, lock-wait-duration, or memory-bandwidth measurements.

## Repository Structure

```text
.
├── include/packet/           Packet, queue, processor, and serialization APIs
├── src/                      Core implementations, UDP receiver, and sender
├── tests/                    GoogleTest unit and concurrency tests
├── examples/                 Small threading demonstration
├── benchmarks/
│   ├── run_benchmark.py      Reproducible benchmark controller
│   ├── plot_results.py       Performance figure generator
│   └── baselines/            Local benchmark data (Git-ignored)
├── docs/figures/             Generated performance figures
└── CMakeLists.txt            C++20 targets and test configuration
```

## Limitations and Future Work

- Measurements were made on WSL2 localhost UDP, not a physical NIC or production deployment. CPU affinity, NUMA placement, frequency control, and hardware performance counters were not controlled.
- UDP provides no delivery guarantee or network-level backpressure. Sender success does not imply receiver delivery; a blocked application producer can allow the kernel receive buffer to overflow. Packet loss must be interpreted alongside throughput.
- The workload performs lightweight accounting. Synchronization and wake-up costs can dominate here but may amortize differently under realistic packet processing.
- Receiver active time starts at the first valid receive observation and ends at final processing completion. A partial producer batch may wait for the existing approximately 200 ms socket timeout; that idle-flush time remains in the measurement.
- Multiple workers do not preserve processing-completion order or provide flow affinity. Handoff does not guarantee fairness or remove mutex contention.
- Formal benchmark experiments use five repetitions per configuration. Profiling comparisons are individual exploratory runs, function reports were truncated, and on-CPU sampling does not measure blocked waiting time or packet latency.
- Namespace-wide UDP counters strongly support receive-buffer overflow in documented experiments but do not attribute drops to one socket.
- No result establishes production readiness, linear scalability, a globally optimal batch size, or physical-network performance.

Useful next experiments include controlled native-Linux/physical-NIC evaluation, CPU affinity and NUMA studies, latency distributions, hardware-counter profiling, realistic processing workloads, and alternative queue storage or payload-lifetime designs only where new measurements justify their complexity.