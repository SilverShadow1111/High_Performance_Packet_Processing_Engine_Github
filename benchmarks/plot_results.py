#!/usr/bin/env python3
"""Generate the M7.1 performance figures from archived benchmark data."""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
BASELINE_ROOT = REPOSITORY_ROOT / "benchmarks" / "baselines"
OUTPUT_DIRECTORY = REPOSITORY_ROOT / "docs" / "figures"

BASELINE_DIRECTORIES = {
    "v1": BASELINE_ROOT / "v1-single-threaded",
    "v2": BASELINE_ROOT / "v2-multi-worker",
    "v3": BASELINE_ROOT / "v3-batch-processing",
    "v4": BASELINE_ROOT / "v4-batch-udp-io",
    "v5": BASELINE_ROOT / "v5-memory-reuse",
    "v6": BASELINE_ROOT / "v6-advanced-queue",
}

WORKER_COUNTS = (1, 2, 4, 8)
PAYLOAD_SIZES = (64, 256, 512, 1024)
QUEUE_BATCH_SIZES_V3 = (1, 8, 16, 32, 64, 128)
QUEUE_BATCH_SIZES = (1, 32, 128)
IO_BATCH_SIZES_V4 = (1, 8, 16, 32, 64, 128)

WORKER_COLORS = {
    1: "#0072B2",
    2: "#E69F00",
    4: "#009E73",
    8: "#CC79A7",
}
PAYLOAD_COLORS = {
    64: "#0072B2",
    256: "#E69F00",
    512: "#009E73",
    1024: "#CC79A7",
}
QUEUE_BATCH_COLORS = {
    1: "#0072B2",
    32: "#E69F00",
    128: "#009E73",
}
POLICY_COLORS = {
    "broadcast": "#0072B2",
    "handoff": "#D55E00",
}
MARKERS = ("o", "s", "^", "D")


def configure_style() -> None:
    """Apply one consistent, publication-oriented Matplotlib style."""

    plt.rcParams.update(
        {
            "figure.facecolor": "white",
            "axes.facecolor": "white",
            "savefig.facecolor": "white",
            "font.size": 10,
            "axes.titlesize": 14,
            "axes.labelsize": 11,
            "legend.fontsize": 9,
            "xtick.labelsize": 9,
            "ytick.labelsize": 9,
            "axes.linewidth": 0.8,
            "lines.linewidth": 2.0,
            "lines.markersize": 6,
            "errorbar.capsize": 3,
        }
    )


def validate_archive_layout() -> None:
    """Fail early if any V1-V6 archive or README is missing."""

    for version, directory in BASELINE_DIRECTORIES.items():
        readme_path = directory / "README.md"
        summary_path = directory / "summary.csv"
        if not readme_path.is_file():
            raise FileNotFoundError(
                f"missing {version} baseline README: {readme_path}"
            )
        if not summary_path.is_file():
            raise FileNotFoundError(
                f"missing {version} summary CSV: {summary_path}"
            )
        if not readme_path.read_text(encoding="utf-8").strip():
            raise ValueError(f"empty baseline README: {readme_path}")


def read_summary(
    version: str,
    required_fields: set[str],
) -> list[dict[str, str]]:
    """Read a baseline summary and require the fields used by its figure."""

    path = BASELINE_DIRECTORIES[version] / "summary.csv"
    with path.open(newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)
        fieldnames = set(reader.fieldnames or [])
        missing_fields = required_fields - fieldnames
        if missing_fields:
            missing = ", ".join(sorted(missing_fields))
            raise ValueError(f"{path} is missing required fields: {missing}")
        rows = list(reader)

    if not rows:
        raise ValueError(f"summary CSV contains no data rows: {path}")
    return rows


def select_one(
    rows: list[dict[str, str]],
    source: str,
    **criteria: Any,
) -> dict[str, str]:
    """Return exactly one row matching all criteria, or report bad data."""

    expected = {field: str(value) for field, value in criteria.items()}
    matches = [
        row
        for row in rows
        if all(row.get(field) == value for field, value in expected.items())
    ]
    if len(matches) != 1:
        description = ", ".join(
            f"{field}={value}" for field, value in expected.items()
        )
        raise ValueError(
            f"expected exactly one {source} row for {description}; "
            f"found {len(matches)}"
        )

    row = matches[0]
    successful_trials = integer_value(row, "successful_trials", source)
    failed_trials = integer_value(row, "failed_trials", source)
    if successful_trials <= 0 or failed_trials != 0:
        raise ValueError(
            f"{source} row is not a complete successful group: "
            f"successful={successful_trials}, failed={failed_trials}"
        )
    return row


def integer_value(row: dict[str, str], field: str, source: str) -> int:
    text = row.get(field, "")
    try:
        return int(text)
    except ValueError as error:
        raise ValueError(
            f"invalid integer in {source}, field {field}: {text!r}"
        ) from error


def numeric_value(row: dict[str, str], field: str, source: str) -> float:
    text = row.get(field, "")
    try:
        value = float(text)
    except ValueError as error:
        raise ValueError(
            f"invalid number in {source}, field {field}: {text!r}"
        ) from error
    if not math.isfinite(value):
        raise ValueError(
            f"non-finite number in {source}, field {field}: {text!r}"
        )
    return value


def receiver_mean_mpps(row: dict[str, str], source: str) -> float:
    return numeric_value(row, "mean_receiver_pps", source) / 1_000_000.0


def receiver_stdev_mpps(row: dict[str, str], source: str) -> float:
    return (
        numeric_value(row, "sample_stdev_receiver_pps", source)
        / 1_000_000.0
    )


def matched_throughput_ratio(
    baseline: dict[str, str],
    optimized: dict[str, str],
    source: str,
) -> float:
    baseline_pps = numeric_value(baseline, "mean_receiver_pps", source)
    optimized_pps = numeric_value(optimized, "mean_receiver_pps", source)
    if baseline_pps <= 0.0:
        raise ValueError(f"nonpositive baseline receiver PPS in {source}")
    return optimized_pps / baseline_pps


def style_axis(axis: Any) -> None:
    axis.set_axisbelow(True)
    axis.grid(axis="y", color="#D9D9D9", linewidth=0.8, alpha=0.8)
    axis.grid(axis="x", visible=False)
    axis.spines["top"].set_visible(False)
    axis.spines["right"].set_visible(False)


def save_figure(figure: Any, filename: str) -> None:
    OUTPUT_DIRECTORY.mkdir(parents=True, exist_ok=True)
    output_path = OUTPUT_DIRECTORY / filename
    figure.savefig(
        output_path,
        dpi=200,
        bbox_inches="tight",
        facecolor="white",
    )
    plt.close(figure)


def plot_multi_worker_scaling() -> None:
    fields = {
        "payload_size",
        "receiver_mode",
        "worker_count",
        "successful_trials",
        "failed_trials",
        "mean_receiver_pps",
        "sample_stdev_receiver_pps",
    }
    rows = read_summary("v2", fields)
    source = "V2 summary.csv"
    x_positions = list(range(len(WORKER_COUNTS)))

    figure, axis = plt.subplots(figsize=(8.4, 5.2))
    for marker, payload_size in zip(MARKERS, PAYLOAD_SIZES, strict=True):
        selected = [
            select_one(
                rows,
                source,
                payload_size=payload_size,
                receiver_mode="pipeline",
                worker_count=worker_count,
                queue_capacity=4096,
            )
            for worker_count in WORKER_COUNTS
        ]
        axis.errorbar(
            x_positions,
            [receiver_mean_mpps(row, source) for row in selected],
            yerr=[receiver_stdev_mpps(row, source) for row in selected],
            marker=marker,
            color=PAYLOAD_COLORS[payload_size],
            label=f"{payload_size} B payload",
        )

    axis.set_title("V2 Multi-Worker Scaling")
    axis.set_xlabel("Consumer workers")
    axis.set_ylabel("Mean receiver throughput (MPPS)")
    axis.set_xticks(x_positions, [str(value) for value in WORKER_COUNTS])
    axis.legend(title="Payload size", frameon=False, ncol=2)
    style_axis(axis)
    figure.text(
        0.5,
        0.01,
        "Error bars show sample standard deviation across five trials.",
        ha="center",
        fontsize=9,
        color="#4D4D4D",
    )
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    save_figure(figure, "01_multi_worker_scaling.png")


def plot_queue_batching() -> None:
    fields = {
        "payload_size",
        "receiver_mode",
        "worker_count",
        "queue_capacity",
        "batch_size",
        "successful_trials",
        "failed_trials",
        "mean_receiver_pps",
        "sample_stdev_receiver_pps",
    }
    rows = read_summary("v3", fields)
    source = "V3 summary.csv"
    x_positions = list(range(len(QUEUE_BATCH_SIZES_V3)))

    figure, axis = plt.subplots(figsize=(8.4, 5.2))
    for marker, worker_count in zip(MARKERS, WORKER_COUNTS, strict=True):
        selected = [
            select_one(
                rows,
                source,
                payload_size=256,
                receiver_mode="pipeline",
                worker_count=worker_count,
                queue_capacity=4096,
                batch_size=batch_size,
            )
            for batch_size in QUEUE_BATCH_SIZES_V3
        ]
        axis.errorbar(
            x_positions,
            [receiver_mean_mpps(row, source) for row in selected],
            yerr=[receiver_stdev_mpps(row, source) for row in selected],
            marker=marker,
            color=WORKER_COLORS[worker_count],
            label=f"{worker_count} worker{'s' if worker_count != 1 else ''}",
        )

    axis.set_title("V3 Queue Batching")
    axis.set_xlabel("Configured queue batch size (packets)")
    axis.set_ylabel("Mean receiver throughput (MPPS)")
    axis.set_xticks(
        x_positions,
        [str(value) for value in QUEUE_BATCH_SIZES_V3],
    )
    axis.legend(title="Consumers", frameon=False, ncol=2)
    style_axis(axis)
    figure.text(
        0.5,
        0.01,
        "256-byte payload; error bars show sample standard deviation.",
        ha="center",
        fontsize=9,
        color="#4D4D4D",
    )
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    save_figure(figure, "02_queue_batching.png")


def plot_udp_io_batching() -> None:
    fields = {
        "payload_size",
        "receiver_mode",
        "worker_count",
        "queue_capacity",
        "batch_size",
        "io_batch_size",
        "successful_trials",
        "failed_trials",
        "mean_receiver_pps",
        "sample_stdev_receiver_pps",
    }
    rows = read_summary("v4", fields)
    source = "V4 summary.csv"
    x_positions = list(range(len(IO_BATCH_SIZES_V4)))

    figure, axis = plt.subplots(figsize=(8.4, 5.2))
    for marker, queue_batch_size in zip(
        MARKERS[:3],
        QUEUE_BATCH_SIZES,
        strict=True,
    ):
        selected = [
            select_one(
                rows,
                source,
                payload_size=256,
                receiver_mode="pipeline",
                worker_count=4,
                queue_capacity=4096,
                batch_size=queue_batch_size,
                io_batch_size=io_batch_size,
            )
            for io_batch_size in IO_BATCH_SIZES_V4
        ]
        axis.errorbar(
            x_positions,
            [receiver_mean_mpps(row, source) for row in selected],
            yerr=[receiver_stdev_mpps(row, source) for row in selected],
            marker=marker,
            color=QUEUE_BATCH_COLORS[queue_batch_size],
            label=f"Queue batch {queue_batch_size}",
        )

    axis.set_title("V4 UDP I/O Batching (4 Workers)")
    axis.set_xlabel("Configured UDP I/O batch size (datagrams)")
    axis.set_ylabel("Mean receiver throughput (MPPS)")
    axis.set_xticks(
        x_positions,
        [str(value) for value in IO_BATCH_SIZES_V4],
    )
    axis.legend(title="Queue batching", frameon=False)
    style_axis(axis)
    figure.text(
        0.5,
        0.01,
        "256-byte payload; error bars show sample standard deviation.",
        ha="center",
        fontsize=9,
        color="#4D4D4D",
    )
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    save_figure(figure, "03_udp_io_batching.png")


def set_ratio_limits(axis: Any, values: list[float]) -> None:
    minimum = min([1.0, *values])
    maximum = max([1.0, *values])
    span = maximum - minimum
    padding = max(span * 0.18, 0.025)
    axis.set_ylim(minimum - padding, maximum + padding)


def plot_memory_reuse() -> None:
    fields = {
        "payload_size",
        "receiver_mode",
        "worker_count",
        "queue_capacity",
        "batch_size",
        "io_batch_size",
        "payload_buffer_reuse",
        "consumer_buffer_reuse",
        "successful_trials",
        "failed_trials",
        "mean_receiver_pps",
    }
    rows = read_summary("v5", fields)
    source = "V5 summary.csv"

    payload_ratios: list[float] = []
    for payload_size in PAYLOAD_SIZES:
        baseline = select_one(
            rows,
            source,
            payload_size=payload_size,
            receiver_mode="single-threaded",
            payload_buffer_reuse=False,
            consumer_buffer_reuse=False,
        )
        optimized = select_one(
            rows,
            source,
            payload_size=payload_size,
            receiver_mode="single-threaded",
            payload_buffer_reuse=True,
            consumer_buffer_reuse=False,
        )
        payload_ratios.append(
            matched_throughput_ratio(baseline, optimized, source)
        )

    consumer_categories = (
        (32, 1),
        (32, 32),
        (128, 1),
        (128, 32),
    )
    consumer_ratios: dict[int, list[float]] = {}
    for worker_count in WORKER_COUNTS:
        ratios: list[float] = []
        for batch_size, io_batch_size in consumer_categories:
            baseline = select_one(
                rows,
                source,
                payload_size=256,
                receiver_mode="pipeline",
                worker_count=worker_count,
                queue_capacity=4096,
                batch_size=batch_size,
                io_batch_size=io_batch_size,
                payload_buffer_reuse=False,
                consumer_buffer_reuse=False,
            )
            optimized = select_one(
                rows,
                source,
                payload_size=256,
                receiver_mode="pipeline",
                worker_count=worker_count,
                queue_capacity=4096,
                batch_size=batch_size,
                io_batch_size=io_batch_size,
                payload_buffer_reuse=False,
                consumer_buffer_reuse=True,
            )
            ratios.append(
                matched_throughput_ratio(baseline, optimized, source)
            )
        consumer_ratios[worker_count] = ratios

    figure, (payload_axis, consumer_axis) = plt.subplots(
        1,
        2,
        figsize=(12.0, 4.9),
    )

    payload_positions = list(range(len(PAYLOAD_SIZES)))
    payload_axis.bar(
        payload_positions,
        payload_ratios,
        color="#0072B2",
        width=0.65,
    )
    payload_axis.axhline(1.0, color="#333333", linestyle="--", linewidth=1.2)
    payload_axis.set_title("(a) Single-Threaded Payload Reuse")
    payload_axis.set_xlabel("Payload size")
    payload_axis.set_ylabel("Optimized / baseline mean PPS")
    payload_axis.set_xticks(
        payload_positions,
        [f"{value} B" for value in PAYLOAD_SIZES],
    )
    set_ratio_limits(payload_axis, payload_ratios)
    style_axis(payload_axis)

    consumer_positions = list(range(len(consumer_categories)))
    all_consumer_ratios: list[float] = []
    for marker, worker_count in zip(MARKERS, WORKER_COUNTS, strict=True):
        ratios = consumer_ratios[worker_count]
        all_consumer_ratios.extend(ratios)
        consumer_axis.plot(
            consumer_positions,
            ratios,
            marker=marker,
            color=WORKER_COLORS[worker_count],
            label=f"{worker_count} worker{'s' if worker_count != 1 else ''}",
        )
    consumer_axis.axhline(
        1.0,
        color="#333333",
        linestyle="--",
        linewidth=1.2,
    )
    consumer_axis.set_title("(b) Pipeline Consumer-Buffer Reuse")
    consumer_axis.set_xlabel("Queue batch / I/O batch")
    consumer_axis.set_ylabel("Optimized / baseline mean PPS")
    consumer_axis.set_xticks(
        consumer_positions,
        [f"Q{queue}/I{io}" for queue, io in consumer_categories],
    )
    consumer_axis.legend(title="Consumers", frameon=False, ncol=2)
    set_ratio_limits(consumer_axis, all_consumer_ratios)
    style_axis(consumer_axis)

    figure.suptitle("V5 Memory Reuse: Matched Throughput Ratios", fontsize=15)
    figure.text(
        0.5,
        0.01,
        "The dashed line is parity; values above and below 1.0 are retained.",
        ha="center",
        fontsize=9,
        color="#4D4D4D",
    )
    figure.tight_layout(rect=(0, 0.04, 1, 0.94))
    save_figure(figure, "04_memory_reuse.png")


def plot_notification_handoff() -> None:
    fields = {
        "payload_size",
        "receiver_mode",
        "worker_count",
        "queue_capacity",
        "batch_size",
        "io_batch_size",
        "payload_buffer_reuse",
        "consumer_buffer_reuse",
        "queue_notification",
        "successful_trials",
        "failed_trials",
        "mean_receiver_pps",
        "sample_stdev_receiver_pps",
    }
    rows = read_summary("v6", fields)
    source = "V6 summary.csv"
    x_positions = list(range(len(WORKER_COUNTS)))

    figure, axis = plt.subplots(figsize=(8.4, 5.2))
    for marker, policy in zip(("o", "s"), ("broadcast", "handoff"), strict=True):
        selected = [
            select_one(
                rows,
                source,
                payload_size=256,
                receiver_mode="pipeline",
                worker_count=worker_count,
                queue_capacity=4096,
                batch_size=32,
                io_batch_size=32,
                payload_buffer_reuse=False,
                consumer_buffer_reuse=False,
                queue_notification=policy,
            )
            for worker_count in WORKER_COUNTS
        ]
        axis.errorbar(
            x_positions,
            [receiver_mean_mpps(row, source) for row in selected],
            yerr=[receiver_stdev_mpps(row, source) for row in selected],
            marker=marker,
            color=POLICY_COLORS[policy],
            label=policy.capitalize(),
        )

    axis.set_title("V6 Queue Notification Policy (Q32, I/O Batch 32)")
    axis.set_xlabel("Consumer workers")
    axis.set_ylabel("Mean receiver throughput (MPPS)")
    axis.set_xticks(x_positions, [str(value) for value in WORKER_COUNTS])
    axis.legend(title="Notification", frameon=False)
    style_axis(axis)
    figure.text(
        0.5,
        0.01,
        "256-byte payload; error bars show sample standard deviation.",
        ha="center",
        fontsize=9,
        color="#4D4D4D",
    )
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    save_figure(figure, "05_notification_handoff.png")


def producer_wakeup_cost_us_per_packet(
    processed_packets: int,
    event_count_ns: int,
    producer_wakeup_percent: float,
) -> float:
    if processed_packets <= 0 or event_count_ns <= 0:
        raise ValueError("profiling inputs must be positive")
    if not 0.0 <= producer_wakeup_percent <= 100.0:
        raise ValueError("profiling percentage must be between 0 and 100")
    wakeup_event_ns = event_count_ns * producer_wakeup_percent / 100.0
    return wakeup_event_ns / 1000.0 / processed_packets


def plot_synchronization_cost() -> None:
    # Original single-run profiling inputs documented in the V6 README.
    profiles = {
        (32, "broadcast"): (389_492, 1_146_146_145, 62.97),
        (32, "handoff"): (990_057, 1_067_067_066, 23.45),
        (128, "broadcast"): (986_502, 1_079_079_078, 44.43),
        (128, "handoff"): (995_970, 880_880_880, 6.36),
    }
    queue_batches = (32, 128)
    policies = ("broadcast", "handoff")
    costs = {
        key: producer_wakeup_cost_us_per_packet(*values)
        for key, values in profiles.items()
    }

    figure, axis = plt.subplots(figsize=(8.2, 5.2))
    group_positions = list(range(len(queue_batches)))
    bar_width = 0.34

    for policy_index, policy in enumerate(policies):
        offset = (-0.5 if policy_index == 0 else 0.5) * bar_width
        positions = [position + offset for position in group_positions]
        values = [costs[queue_batch, policy] for queue_batch in queue_batches]
        bars = axis.bar(
            positions,
            values,
            width=bar_width,
            color=POLICY_COLORS[policy],
            label=policy.capitalize(),
        )
        for bar, value in zip(bars, values, strict=True):
            axis.text(
                bar.get_x() + bar.get_width() / 2.0,
                bar.get_height(),
                f"{value:.3f}",
                ha="center",
                va="bottom",
                fontsize=9,
            )

    axis.set_title("Exploratory Producer-Wakeup Sampled CPU Cost")
    axis.set_xlabel("Queue batch size (packets)")
    axis.set_ylabel("Sampled CPU cost (µs per processed packet)")
    axis.set_xticks(group_positions, [str(value) for value in queue_batches])
    axis.legend(title="Notification", frameon=False)
    style_axis(axis)
    figure.text(
        0.5,
        0.01,
        "V6 single-run cpu-clock profiles I–L; on-CPU estimates, not blocked wait time.",
        ha="center",
        fontsize=9,
        color="#4D4D4D",
    )
    figure.tight_layout(rect=(0, 0.04, 1, 1))
    save_figure(figure, "06_synchronization_cost.png")


def main() -> None:
    validate_archive_layout()
    configure_style()
    plot_multi_worker_scaling()
    plot_queue_batching()
    plot_udp_io_batching()
    plot_memory_reuse()
    plot_notification_handoff()
    plot_synchronization_cost()


if __name__ == "__main__":
    main()
