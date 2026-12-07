# Reproducible UDP Benchmarking

`run_benchmark.py` automates sequential localhost UDP experiments for both the original single-threaded receiver and the multi-worker pipeline. It uses only the Python 3 standard library, starts a fresh receiver for every trial, validates the C++ output, preserves raw evidence, and calculates aggregate statistics.

The default invocation remains the Milestone 4.2 single-threaded benchmark. Scalability experiments are opt-in through `--mode scalability`; this does not alter or overwrite the archived single-threaded baseline.

## Release build requirement

Benchmarks should use a Release build:

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release --parallel
ctest --test-dir build-release --output-on-failure
```

The runner checks that `udp_sender` and `udp_receiver` exist and are executable. `environment.json` records CMake cache and Git metadata when available, but a clean working tree does not prove that the binaries were built from the recorded commit.

## Benchmark modes

### Single-threaded mode (default)

```bash
python3 benchmarks/run_benchmark.py
```

Defaults: 100,000 packets, payloads 64/256/512/1024 bytes, five repetitions, `build-release`, and a two-second drain delay. Trials retain the original payload-major order, producing 20 trials. The receiver command is `udp_receiver --quiet`.

### Scalability mode

```bash
python3 benchmarks/run_benchmark.py --mode scalability
```

Scalability defaults add pipeline worker counts 1/2/4/8, queue capacity 4096, and random seed 42. Every payload has five configurations: the contemporary single-threaded architecture plus four pipeline configurations. The complete matrix therefore contains 20 configurations and 100 trials.

Pipeline receivers use:

```text
udp_receiver --pipeline --quiet --workers W --queue-capacity C
```

Each repetition is a complete block containing every configuration once. A local seeded random-number generator shuffles each block independently. Trials still execute strictly one at a time; no receivers or senders run concurrently. The single-threaded architecture reference and the one-worker pipeline reference are intentionally separate because the latter includes queue synchronization and a consumer thread.

## Command-line options

| Option | Meaning | Default |
| --- | --- | --- |
| `--mode {single-threaded,scalability}` | Experiment design | `single-threaded` |
| `--packet-count N` | Positive sender submission count per trial | `100000` |
| `--payload-sizes N [N ...]` | Unique payload sizes from 0 through 2036 | `64 256 512 1024` |
| `--repetitions N` | Complete repetitions | `5` |
| `--workers N [N ...]` | Unique pipeline worker counts, each 1–256; scalability only and must include 1 | `1 2 4 8` |
| `--queue-capacity N` | Positive pipeline capacity; scalability only | `4096` |
| `--seed N` | Integer shuffle seed; scalability only | `42` |
| `--binary-dir PATH` | Directory containing both executables | `build-release` |
| `--output-dir PATH` | Parent for unique result directories | `benchmarks/results` |
| `--drain-delay SECONDS` | Nonnegative wait after sender completion | `2` |
| `--readiness-timeout SECONDS` | Bound for the listening message | `5` |
| `--sender-timeout SECONDS` | Bound for one sender process | `120` |
| `--shutdown-timeout SECONDS` | Bound for each receiver cleanup stage | `5` |

Worker counts may not be duplicated and worker 1 is mandatory in scalability mode because it is the denominator of worker scaling. `--workers`, `--queue-capacity`, and `--seed` are rejected in single-threaded mode. Relative paths are resolved from the project root, not the current shell directory.

## Process lifecycle and cleanup

For every planned trial, the runner:

1. starts a fresh receiver through `stdbuf -oL -eL`;
2. waits for the exact existing readiness line with a bounded timeout;
3. runs `udp_sender PACKET_COUNT PAYLOAD_SIZE` and captures its output;
4. waits for the configured drain delay;
5. sends SIGINT directly to the receiver;
6. collects output with bounded termination and kill escalation;
7. parses and validates the trial, then saves all raw streams.

Cleanup also runs after readiness, sender, parsing, timeout, and interruption failures. A recoverable failed trial is recorded and later trials continue. The benchmark exits nonzero if the user interrupts it, a fatal framework error prevents completion, or no trial succeeds.

The drain delay is not an acknowledgement protocol. It cannot guarantee that UDP delivery or application draining is complete.

### Receiver output capture

Receiver stdout and stderr are redirected directly to the trial's raw log files when `Popen` starts. The receiver therefore does not use Python pipe readers, background threads, `communicate()`, or in-memory output chunks.

During startup, the controller periodically reads newly available bytes from the stdout log and searches for the existing readiness text. The check has a bounded timeout and also detects receiver exit before readiness. `stdbuf -oL -eL` remains responsible for making the C++ startup lines promptly visible in the file.

After sender execution, drain delay, and bounded SIGINT/terminate/kill shutdown, the controller closes its log-file handles and reads the completed files for strict parsing. Since the logs are the capture destination from process start to exit, there is no handoff between competing Python buffering APIs. Sender capture retains its existing independent `communicate()` path.

## Output files

Each invocation creates a unique UTC-named directory under the selected output parent:

```text
benchmarks/results/<UTC-run-id>/
├── environment.json
├── raw_results.csv
├── summary.csv
├── worker_results.csv       # scalability mode only
└── raw/
    ├── ..._sender.stdout.txt
    ├── ..._sender.stderr.txt
    ├── ..._receiver.stdout.txt
    └── ..._receiver.stderr.txt
```

Existing directories are never reused or deleted. Failed trials retain their raw logs and failure description.

### `raw_results.csv`

There is one row per attempted trial. Existing sender, receiver, timing, throughput, packet-loss, exit-code, and raw-log columns remain. Schema extensions include:

- `trial_id`, `execution_order`, and `repetition`;
- `receiver_mode`, `worker_count`, and `queue_capacity`;
- pipeline `received_valid_packets` and `enqueued_packets`;
- `worker_load_imbalance_percent`;
- `status` and `error_description`.

Pipeline-only fields are empty for single-threaded rows. `N/A` receiver rates become empty CSV fields rather than fabricated zeros. `trial_number` is retained as a backward-compatible alias of `repetition`.

### `worker_results.csv`

Scalability runs write long-format records with one row per parsed worker from each successfully validated pipeline trial:

```text
trial_id,repetition,payload_size,worker_count,queue_capacity,
worker_id,processed_packets,processed_payload_bytes
```

Single-threaded trials do not receive synthetic worker records. Failed pipeline trials remain visible in `raw_results.csv` and raw logs but contribute no worker rows.

### `summary.csv`

Rows are grouped by receiver mode, payload size, worker count, and queue capacity where applicable. Failed trials are counted but excluded from performance aggregation. The file preserves mean, median, sample standard deviation, receiver coefficient of variation, minima, maxima, throughput, loss, and observation counts. It additionally aggregates worker load imbalance:

```text
I = (maximum worker packets - average worker packets)
    / average worker packets * 100
```

Load imbalance is unavailable when no packet was processed. Sample standard deviation requires at least two observations. Coefficient of variation is unavailable with insufficient observations or a zero mean. Empty cells mean unavailable, not zero.

Receiver coefficient of variation is stored as the ratio `sample_stdev / mean`, not as a percentage.

Scalability rows also contain ratios of group means:

```text
architecture_speedup(W)
    = mean pipeline receiver PPS(W)
      / mean contemporary single-threaded receiver PPS

worker_speedup(W)
    = mean pipeline receiver PPS(W)
      / mean pipeline receiver PPS(1)

worker_efficiency_percent(W)
    = worker_speedup(W) / W * 100
```

References are matched by payload size and, for worker scaling, queue capacity. Derived values remain empty if a reference lacks a valid nonzero mean. These are throughput ratios, not traditional fixed-effective-work runtime speedups; worker efficiency is not CPU utilization.

### `environment.json`

Metadata includes OS/kernel, CPU, Python, CMake, compiler, requested binary directory, available CMake build information, Git state, all benchmark arguments, executable paths, experiment matrix, seed, planned order, and actual completed order. Missing environment facts are recorded as `unavailable`.

## Trial validation

All successful trials require zero sender and receiver exits, requested submission count, exact serialized-byte accounting, nonnegative finite numeric metrics, payload-byte accounting, and `processed <= submitted`. Missing or malformed output never silently becomes zero. High estimated packet loss is a valid observation and does not by itself fail a trial.

Pipeline trials additionally require:

```text
received_valid_packets == enqueued_packets == processed_packets
sum(worker packets) == processed_packets
sum(worker payload bytes) == processed_payload_bytes
worker payload bytes == worker packets * payload_size
```

The reported worker count and queue capacity must match the request, and exactly one worker row must exist for every ID from 0 through W-1, including zero-work workers. Missing, duplicate, or out-of-range IDs fail validation.

## Interpretation and limitations

Sender serialized MB/s includes the 12-byte header; receiver payload MB/s counts payload only. A successful `sendto()` means the local kernel accepted the datagram, not that the application processed it. Estimated loss cannot identify whether loss occurred in a kernel buffer, scheduling gap, or another boundary, and there is no sequence-number-based tracking.

This experiment uses a fixed submission count, but actual processed counts and sender rates can differ. Sender and receiver timing boundaries also differ. It is therefore a throughput experiment, not strict fixed-effective-work strong scaling. WSL2 loopback does not represent a physical NIC. The runner does not set CPU affinity, perform an explicit warm-up, tune socket buffers, or collect profiles. Measurements can show a symptom but cannot establish its underlying bottleneck.

Repeated randomized blocks reduce systematic order bias and expose variability; they do not remove it. Preserve raw results and review failed trials before making performance claims. Do not archive a formal multi-worker baseline until an actual run has been reviewed.

## Manual verification

The following commands are documentation only; run them manually from the project root.

1. Validate Python syntax:

```bash
python3 -m py_compile \
  benchmarks/run_benchmark.py
```

2. Run a backward-compatible single-threaded smoke test (one configuration and one trial):

```bash
python3 benchmarks/run_benchmark.py \
  --packet-count 1000 \
  --payload-sizes 64 \
  --repetitions 1 \
  --drain-delay 1
```

3. Run a small scalability smoke test (three configurations and three trials: single-threaded, pipeline W=1, pipeline W=2):

```bash
python3 benchmarks/run_benchmark.py \
  --mode scalability \
  --packet-count 1000 \
  --payload-sizes 64 \
  --workers 1 2 \
  --repetitions 1 \
  --drain-delay 1
```

4. Check deterministic planning by running the same small matrix twice with the same seed and comparing `execution.planned_order` in both generated `environment.json` files:

```bash
python3 benchmarks/run_benchmark.py --mode scalability \
  --packet-count 1000 --payload-sizes 64 --workers 1 2 \
  --repetitions 2 --seed 42 --output-dir /tmp/packet-bench-plan-a

python3 benchmarks/run_benchmark.py --mode scalability \
  --packet-count 1000 --payload-sizes 64 --workers 1 2 \
  --repetitions 2 --seed 42 --output-dir /tmp/packet-bench-plan-b

python3 - <<'PY'
import json
from pathlib import Path

def planned_order(parent: str):
    environment_file = max(Path(parent).glob("*/environment.json"))
    return json.loads(environment_file.read_text())["execution"]["planned_order"]

assert planned_order("/tmp/packet-bench-plan-a") == planned_order(
    "/tmp/packet-bench-plan-b"
)
print("planned orders match")
PY
```

The planned configuration order should match; timestamps, measured values, and possibly completion status need not.

5. Run the complete default scalability experiment (20 configurations, 100 trials):

```bash
python3 benchmarks/run_benchmark.py --mode scalability
```

Acceptance checks: planned/completed counts are sensible; every attempted trial has four raw log files; failed trials remain in `raw_results.csv`; successful pipeline rows satisfy global and worker reductions; `worker_results.csv` contains only actual validated pipeline workers; summary observation counts match available data; and the default scalability environment records seed 42, 20 configurations, and 100 planned trials.
