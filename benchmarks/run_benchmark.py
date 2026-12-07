#!/usr/bin/env python3
"""Run reproducible localhost UDP benchmark trials for the packet engine."""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import platform
import random
import re
import shutil
import signal
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


WIRE_HEADER_SIZE = 12
MAXIMUM_PAYLOAD_SIZE = 2036
READY_MESSAGE = "Listening on 127.0.0.1:9000..."
DEFAULT_WORKER_COUNTS = [1, 2, 4, 8]
DEFAULT_BATCH_SIZES = [1, 8, 16, 32, 64, 128]
DEFAULT_IO_BATCHING_QUEUE_BATCH_SIZES = [1, 32, 128]
DEFAULT_IO_BATCH_SIZES = [1, 8, 16, 32, 64, 128]
DEFAULT_MEMORY_REUSE_QUEUE_BATCH_SIZES = [32, 128]
DEFAULT_MEMORY_REUSE_IO_BATCH_SIZES = [1, 32]
DEFAULT_QUEUE_NOTIFICATION_BATCH_SIZES = [1, 32, 128]
DEFAULT_QUEUE_NOTIFICATION_IO_BATCH_SIZES = [1, 32]
QUEUE_NOTIFICATION_POLICIES = ("broadcast", "handoff")
DEFAULT_CONSUMER_PAYLOAD_SIZE = 256
DEFAULT_QUEUE_CAPACITY = 4096
DEFAULT_RANDOM_SEED = 42
MAXIMUM_WORKER_COUNT = 256
MAXIMUM_BATCH_SIZE = 1024
MAXIMUM_IO_BATCH_SIZE = 1024
READINESS_POLL_SECONDS = 0.05
SIX_DECIMAL_ROUNDING_TOLERANCE = 0.0000005 + 1e-12

RAW_RESULT_FIELDS = [
    "trial_id",
    "execution_order",
    "repetition",
    "requested_packet_count",
    "payload_size",
    "trial_number",
    "receiver_mode",
    "worker_count",
    "queue_capacity",
    "status",
    "error_description",
    "sender_return_code",
    "receiver_return_code",
    "sender_submitted_packets",
    "sender_serialized_bytes",
    "sender_elapsed_seconds",
    "sender_packets_per_second",
    "sender_serialized_throughput_mb_s",
    "received_valid_packets",
    "enqueued_packets",
    "receiver_processed_packets",
    "receiver_processed_payload_bytes",
    "receiver_active_elapsed_seconds",
    "receiver_packets_per_second",
    "receiver_payload_throughput_mb_s",
    "unprocessed_packet_count",
    "estimated_packet_loss_percent",
    "worker_load_imbalance_percent",
    "sender_stdout_file",
    "sender_stderr_file",
    "receiver_stdout_file",
    "receiver_stderr_file",
]

SUMMARY_FIELDS = [
    "payload_size",
    "receiver_mode",
    "worker_count",
    "queue_capacity",
    "attempted_trials",
    "successful_trials",
    "failed_trials",
    "sender_rate_observations",
    "receiver_rate_observations",
    "sender_throughput_observations",
    "receiver_throughput_observations",
    "packet_loss_observations",
    "mean_sender_pps",
    "median_sender_pps",
    "sample_stdev_sender_pps",
    "mean_receiver_pps",
    "median_receiver_pps",
    "sample_stdev_receiver_pps",
    "receiver_pps_coefficient_of_variation",
    "mean_sender_serialized_throughput_mb_s",
    "mean_receiver_payload_throughput_mb_s",
    "mean_estimated_packet_loss_percent",
    "minimum_receiver_pps",
    "maximum_receiver_pps",
    "worker_load_imbalance_observations",
    "mean_worker_load_imbalance_percent",
    "median_worker_load_imbalance_percent",
    "sample_stdev_worker_load_imbalance_percent",
    "architecture_speedup",
    "worker_speedup",
    "worker_efficiency_percent",
]

WORKER_RESULT_FIELDS = [
    "trial_id",
    "repetition",
    "payload_size",
    "worker_count",
    "queue_capacity",
    "worker_id",
    "processed_packets",
    "processed_payload_bytes",
]

BATCH_RAW_RESULT_FIELDS = [
    *RAW_RESULT_FIELDS,
    "batch_size",
    "enqueue_operations",
    "dequeue_operations",
    "average_enqueue_batch_size",
    "average_dequeue_batch_size",
    "enqueue_operation_reduction_pct",
    "dequeue_operation_reduction_pct",
]

BATCH_SUMMARY_FIELDS = [
    *SUMMARY_FIELDS,
    "batch_size",
    "enqueue_operation_observations",
    "dequeue_operation_observations",
    "average_enqueue_batch_size_observations",
    "average_dequeue_batch_size_observations",
    "enqueue_operation_reduction_observations",
    "dequeue_operation_reduction_observations",
    "mean_enqueue_operations",
    "mean_dequeue_operations",
    "mean_average_enqueue_batch_size",
    "mean_average_dequeue_batch_size",
    "mean_enqueue_operation_reduction_percent",
    "mean_dequeue_operation_reduction_percent",
    "batching_speedup",
    "worker_scaling_ratio",
    "parallel_efficiency_percent",
    "architecture_ratio",
]

BATCH_WORKER_RESULT_FIELDS = [
    *WORKER_RESULT_FIELDS,
    "batch_size",
]

IO_BATCH_RAW_RESULT_FIELDS = [
    *BATCH_RAW_RESULT_FIELDS,
    "io_batch_size",
    "received_datagrams",
    "receive_calls",
    "successful_receive_calls",
    "average_receive_batch_size",
    "receive_operation_reduction_percent",
]

IO_BATCH_SUMMARY_FIELDS = [
    *BATCH_SUMMARY_FIELDS,
    "io_batch_size",
    "received_datagrams_observations",
    "receive_calls_observations",
    "successful_receive_calls_observations",
    "average_receive_batch_size_observations",
    "receive_operation_reduction_percent_observations",
    "mean_received_datagrams",
    "mean_receive_calls",
    "mean_successful_receive_calls",
    "mean_average_receive_batch_size",
    "mean_receive_operation_reduction_percent",
    "io_batching_speedup",
    "queue_batching_speedup",
    "combined_batching_speedup",
    "batching_interaction_factor",
    "stdev_average_receive_batch_size",
    "median_average_receive_batch_size",
    "cv_average_receive_batch_size_percent",
]

IO_BATCH_WORKER_RESULT_FIELDS = [
    *BATCH_WORKER_RESULT_FIELDS,
    "io_batch_size",
]

MEMORY_REUSE_RAW_RESULT_FIELDS = [
    *IO_BATCH_RAW_RESULT_FIELDS,
    "payload_buffer_reuse",
    "consumer_buffer_reuse",
    "payload_capacity_growth_events",
    "consumer_buffer_capacity_growth_events",
    "payload_growth_events_per_1000_packets",
    "consumer_growth_events_per_1000_packets",
]

MEMORY_REUSE_SUMMARY_FIELDS = [
    *IO_BATCH_SUMMARY_FIELDS,
    "payload_buffer_reuse",
    "consumer_buffer_reuse",
    "payload_capacity_growth_events_observations",
    "consumer_buffer_capacity_growth_events_observations",
    "payload_growth_events_per_1000_packets_observations",
    "consumer_growth_events_per_1000_packets_observations",
    "mean_payload_capacity_growth_events",
    "mean_consumer_buffer_capacity_growth_events",
    "mean_payload_growth_events_per_1000_packets",
    "mean_consumer_growth_events_per_1000_packets",
    "memory_reuse_speedup",
    "payload_growth_reduction_percent",
    "consumer_growth_reduction_percent",
]

MEMORY_REUSE_WORKER_RESULT_FIELDS = [
    *IO_BATCH_WORKER_RESULT_FIELDS,
    "payload_buffer_reuse",
    "consumer_buffer_reuse",
]

QUEUE_NOTIFICATION_RAW_RESULT_FIELDS = [
    *MEMORY_REUSE_RAW_RESULT_FIELDS,
    "queue_notification",
]

QUEUE_NOTIFICATION_SUMMARY_FIELDS = [
    *MEMORY_REUSE_SUMMARY_FIELDS,
    "queue_notification",
    "notification_speedup",
]

QUEUE_NOTIFICATION_WORKER_RESULT_FIELDS = [
    *MEMORY_REUSE_WORKER_RESULT_FIELDS,
    "queue_notification",
]

PIPELINE_CONFIGURATION_PATTERN = re.compile(
    r"^Pipeline mode enabled with (\d+) worker\(s\) "
    r"and queue capacity (\d+)$"
)
WORKER_STATISTICS_PATTERN = re.compile(
    r"^Worker (\d+): packets=(\d+), payload_bytes=(\d+)$"
)
PIPELINE_BATCH_SIZE_PATTERN = re.compile(r"^Pipeline batch size: (\d+)$")
PIPELINE_IO_BATCH_SIZE_PATTERN = re.compile(
    r"^Pipeline I/O batch size: (\d+)$"
)
PAYLOAD_BUFFER_REUSE_PATTERN = re.compile(
    r"^Payload buffer reuse: (enabled|disabled)$"
)
CONSUMER_BUFFER_REUSE_PATTERN = re.compile(
    r"^Consumer buffer reuse: (enabled|disabled)$"
)
PIPELINE_QUEUE_NOTIFICATION_PATTERN = re.compile(
    r"^Pipeline queue notification: (broadcast|handoff)$"
)


@dataclass
class ProcessCapture:
    return_code: int | None
    stdout: str
    stderr: str
    timed_out: bool = False


@dataclass(frozen=True)
class ExperimentConfiguration:
    receiver_mode: str
    payload_size: int
    worker_count: int | None = None
    queue_capacity: int | None = None
    batch_size: int | None = None
    io_batch_size: int | None = None
    payload_buffer_reuse: bool | None = None
    consumer_buffer_reuse: bool | None = None
    queue_notification: str | None = None

    def identifier(self) -> str:
        if self.receiver_mode == "single-threaded":
            identifier = f"payload_{self.payload_size:04d}_single"
        else:
            identifier = (
                f"payload_{self.payload_size:04d}_pipeline_"
                f"w{self.worker_count:03d}_q{self.queue_capacity}"
            )
            if self.batch_size is not None:
                identifier += f"_b{self.batch_size:04d}"
            if self.io_batch_size is not None:
                identifier += f"_io{self.io_batch_size:04d}"
        if self.payload_buffer_reuse is not None:
            identifier += f"_pr{int(self.payload_buffer_reuse)}"
        if self.consumer_buffer_reuse is not None:
            identifier += f"_cr{int(self.consumer_buffer_reuse)}"
        if self.queue_notification is not None:
            identifier += f"_qn_{self.queue_notification}"
        return identifier

    def receiver_arguments(self) -> list[str]:
        if self.receiver_mode == "single-threaded":
            arguments = ["--quiet"]
        else:
            arguments = [
                "--pipeline",
                "--quiet",
                "--workers",
                str(self.worker_count),
                "--queue-capacity",
                str(self.queue_capacity),
            ]
            if self.batch_size is not None:
                arguments.extend(["--batch-size", str(self.batch_size)])
            if self.io_batch_size is not None:
                arguments.extend(["--io-batch-size", str(self.io_batch_size)])
            if self.queue_notification is not None:
                arguments.extend(
                    ["--queue-notification", self.queue_notification]
                )
        if self.payload_buffer_reuse:
            arguments.append("--reuse-payload-buffer")
        if self.consumer_buffer_reuse:
            arguments.append("--reuse-consumer-buffer")
        return arguments

    def metadata(self) -> dict[str, Any]:
        metadata = {
            "configuration_id": self.identifier(),
            "receiver_mode": self.receiver_mode,
            "payload_size": self.payload_size,
            "worker_count": self.worker_count,
            "queue_capacity": self.queue_capacity,
        }
        if self.batch_size is not None:
            metadata["batch_size"] = self.batch_size
        if self.io_batch_size is not None:
            metadata["io_batch_size"] = self.io_batch_size
        if self.payload_buffer_reuse is not None:
            metadata["payload_buffer_reuse"] = self.payload_buffer_reuse
        if self.consumer_buffer_reuse is not None:
            metadata["consumer_buffer_reuse"] = self.consumer_buffer_reuse
        if self.queue_notification is not None:
            metadata["queue_notification"] = self.queue_notification
        return metadata


@dataclass(frozen=True)
class PlannedTrial:
    trial_id: str
    execution_order: int
    repetition: int
    configuration: ExperimentConfiguration

    def metadata(self) -> dict[str, Any]:
        return {
            "trial_id": self.trial_id,
            "execution_order": self.execution_order,
            "repetition": self.repetition,
            **self.configuration.metadata(),
        }


class SenderInterrupted(Exception):
    def __init__(self, capture: ProcessCapture) -> None:
        super().__init__("benchmark interrupted while sender was running")
        self.capture = capture


def positive_integer(text: str) -> int:
    try:
        value = int(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error
    if value <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return value


def integer_value(text: str) -> int:
    try:
        return int(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error


def payload_size_value(text: str) -> int:
    try:
        value = int(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error
    if not 0 <= value <= MAXIMUM_PAYLOAD_SIZE:
        raise argparse.ArgumentTypeError(
            f"must be between 0 and {MAXIMUM_PAYLOAD_SIZE}"
        )
    return value


def nonnegative_float(text: str) -> float:
    try:
        value = float(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be a number") from error
    if not math.isfinite(value) or value < 0.0:
        raise argparse.ArgumentTypeError("must be a finite nonnegative number")
    return value


def positive_float(text: str) -> float:
    value = nonnegative_float(text)
    if value == 0.0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return value


def create_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run sequential localhost UDP packet benchmark trials."
    )
    parser.add_argument(
        "--mode",
        choices=(
            "single-threaded",
            "scalability",
            "batching",
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ),
        default="single-threaded",
        help="benchmark mode (default: single-threaded)",
    )
    parser.add_argument(
        "--packet-count",
        type=positive_integer,
        default=None,
        help=(
            "packets requested in each trial "
            "(default: 100000; memory-reuse and queue-notification: "
            "1000000)"
        ),
    )
    parser.add_argument(
        "--payload-sizes",
        type=payload_size_value,
        nargs="+",
        default=None,
        metavar="BYTES",
        help=(
            "payload sizes in bytes (default: 64 256 512 1024; "
            "queue-notification: 256)"
        ),
    )
    parser.add_argument(
        "--repetitions",
        type=positive_integer,
        default=5,
        help="trials per payload size (default: 5)",
    )
    parser.add_argument(
        "--workers",
        type=positive_integer,
        nargs="+",
        default=None,
        metavar="COUNT",
        help=(
            "pipeline worker counts in scalability, batching, io-batching, "
            "memory-reuse, or queue-notification mode "
            "(default: 1 2 4 8)"
        ),
    )
    parser.add_argument(
        "--batch-sizes",
        type=positive_integer,
        nargs="+",
        default=None,
        metavar="COUNT",
        help=(
            "queue batch sizes in batching, io-batching, memory-reuse, or "
            "queue-notification mode "
            "(batching default: 1 8 16 32 64 128; "
            "io-batching and queue-notification default: 1 32 128; "
            "memory-reuse default: 32 128)"
        ),
    )
    parser.add_argument(
        "--io-batch-sizes",
        type=positive_integer,
        nargs="+",
        default=None,
        metavar="COUNT",
        help=(
            "UDP receive batch sizes in io-batching, memory-reuse, or "
            "queue-notification mode "
            "(io-batching default: 1 8 16 32 64 128; "
            "memory-reuse and queue-notification default: 1 32)"
        ),
    )
    parser.add_argument(
        "--consumer-payload-size",
        type=payload_size_value,
        default=None,
        metavar="BYTES",
        help=(
            "payload size for the memory-reuse consumer experiment "
            "(default: 256)"
        ),
    )
    parser.add_argument(
        "--queue-capacity",
        type=positive_integer,
        default=None,
        metavar="PACKETS",
        help=(
            "pipeline queue capacity in scalability, batching, io-batching, "
            "memory-reuse, or queue-notification mode "
            "(default: 4096)"
        ),
    )
    parser.add_argument(
        "--seed",
        type=integer_value,
        default=None,
        help="randomized execution-order seed (default: 42)",
    )
    parser.add_argument(
        "--binary-dir",
        default="build-release",
        help="directory containing udp_sender and udp_receiver",
    )
    parser.add_argument(
        "--output-dir",
        default="benchmarks/results",
        help="parent directory for unique result directories",
    )
    parser.add_argument(
        "--drain-delay",
        type=nonnegative_float,
        default=2.0,
        help="seconds to let the receiver drain after the sender exits",
    )
    parser.add_argument(
        "--readiness-timeout",
        type=positive_float,
        default=5.0,
        help="seconds to wait for the receiver listening message",
    )
    parser.add_argument(
        "--sender-timeout",
        type=positive_float,
        default=120.0,
        help="maximum seconds allowed for one sender process",
    )
    parser.add_argument(
        "--shutdown-timeout",
        type=positive_float,
        default=5.0,
        help="seconds allowed for each receiver shutdown stage",
    )
    return parser


def resolve_from_project_root(project_root: Path, value: str) -> Path:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = project_root / path
    return path.resolve()


def validate_configuration(
    parser: argparse.ArgumentParser,
    args: argparse.Namespace,
    project_root: Path,
) -> tuple[Path, Path, Path, Path, str]:
    if args.packet_count is None:
        args.packet_count = (
            1_000_000
            if args.mode in ("memory-reuse", "queue-notification")
            else 100_000
        )

    if args.payload_sizes is None:
        args.payload_sizes = (
            [256]
            if args.mode == "queue-notification"
            else [64, 256, 512, 1024]
        )

    if len(set(args.payload_sizes)) != len(args.payload_sizes):
        parser.error("--payload-sizes must not contain duplicate values")

    if (
        args.mode
        not in (
            "batching",
            "io-batching",
            "memory-reuse",
            "queue-notification",
        )
        and args.batch_sizes is not None
    ):
        parser.error(
            "--batch-sizes requires --mode batching, io-batching, "
            "memory-reuse, or queue-notification"
        )

    if (
        args.mode
        not in ("io-batching", "memory-reuse", "queue-notification")
        and args.io_batch_sizes is not None
    ):
        parser.error(
            "--io-batch-sizes requires --mode io-batching, memory-reuse, "
            "or queue-notification"
        )

    if args.mode != "memory-reuse" and args.consumer_payload_size is not None:
        parser.error("--consumer-payload-size requires --mode memory-reuse")

    if args.mode == "memory-reuse":
        if args.consumer_payload_size is None:
            args.consumer_payload_size = DEFAULT_CONSUMER_PAYLOAD_SIZE

    if args.mode == "single-threaded":
        incompatible_options: list[str] = []
        if args.workers is not None:
            incompatible_options.append("--workers")
        if args.queue_capacity is not None:
            incompatible_options.append("--queue-capacity")
        if args.seed is not None:
            incompatible_options.append("--seed")
        if incompatible_options:
            parser.error(
                f"{', '.join(incompatible_options)} require "
                "--mode scalability, --mode batching, --mode io-batching, "
                "--mode memory-reuse, or --mode queue-notification"
            )
    else:
        if args.workers is None:
            args.workers = list(DEFAULT_WORKER_COUNTS)
        if len(set(args.workers)) != len(args.workers):
            parser.error("--workers must not contain duplicate values")
        if any(
            worker_count > MAXIMUM_WORKER_COUNT
            for worker_count in args.workers
        ):
            parser.error(
                f"--workers values must be between 1 and {MAXIMUM_WORKER_COUNT}"
            )
        if (
            args.mode not in ("memory-reuse", "queue-notification")
            and 1 not in args.workers
        ):
            parser.error(
                "--workers must include 1 for the pipeline worker reference"
            )
        if args.queue_capacity is None:
            args.queue_capacity = DEFAULT_QUEUE_CAPACITY
        if args.seed is None:
            args.seed = DEFAULT_RANDOM_SEED

        if args.mode in (
            "batching",
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            if args.batch_sizes is None:
                if args.mode == "batching":
                    args.batch_sizes = list(DEFAULT_BATCH_SIZES)
                elif args.mode == "io-batching":
                    args.batch_sizes = list(
                        DEFAULT_IO_BATCHING_QUEUE_BATCH_SIZES
                    )
                elif args.mode == "memory-reuse":
                    args.batch_sizes = list(
                        DEFAULT_MEMORY_REUSE_QUEUE_BATCH_SIZES
                    )
                else:
                    args.batch_sizes = list(
                        DEFAULT_QUEUE_NOTIFICATION_BATCH_SIZES
                    )
            if len(set(args.batch_sizes)) != len(args.batch_sizes):
                parser.error("--batch-sizes must not contain duplicate values")
            if any(
                batch_size > MAXIMUM_BATCH_SIZE
                for batch_size in args.batch_sizes
            ):
                parser.error(
                    "--batch-sizes values must be between 1 and "
                    f"{MAXIMUM_BATCH_SIZE}"
                )
            if args.mode == "memory-reuse" and any(
                batch_size < 2 for batch_size in args.batch_sizes
            ):
                parser.error(
                    "--batch-sizes values must be between 2 and "
                    f"{MAXIMUM_BATCH_SIZE} in memory-reuse mode"
                )
            if (
                args.mode in ("batching", "io-batching")
                and 1 not in args.batch_sizes
            ):
                parser.error(
                    "--batch-sizes must include 1 for the batching reference"
                )

        if args.mode in (
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            if args.io_batch_sizes is None:
                if args.mode == "io-batching":
                    args.io_batch_sizes = list(DEFAULT_IO_BATCH_SIZES)
                elif args.mode == "memory-reuse":
                    args.io_batch_sizes = list(
                        DEFAULT_MEMORY_REUSE_IO_BATCH_SIZES
                    )
                else:
                    args.io_batch_sizes = list(
                        DEFAULT_QUEUE_NOTIFICATION_IO_BATCH_SIZES
                    )
            if len(set(args.io_batch_sizes)) != len(args.io_batch_sizes):
                parser.error(
                    "--io-batch-sizes must not contain duplicate values"
                )
            if any(
                io_batch_size > MAXIMUM_IO_BATCH_SIZE
                for io_batch_size in args.io_batch_sizes
            ):
                parser.error(
                    "--io-batch-sizes values must be between 1 and "
                    f"{MAXIMUM_IO_BATCH_SIZE}"
                )
            if args.mode == "io-batching" and 1 not in args.io_batch_sizes:
                parser.error(
                    "--io-batch-sizes must include 1 for the I/O batching "
                    "reference"
                )

    binary_dir = resolve_from_project_root(project_root, args.binary_dir)
    output_dir = resolve_from_project_root(project_root, args.output_dir)
    sender_path = binary_dir / "udp_sender"
    receiver_path = binary_dir / "udp_receiver"

    for description, executable in (
        ("sender", sender_path),
        ("receiver", receiver_path),
    ):
        if not executable.is_file():
            parser.error(f"{description} executable does not exist: {executable}")
        if not os.access(executable, os.X_OK):
            parser.error(f"{description} is not executable: {executable}")

    stdbuf_path = shutil.which("stdbuf")
    if stdbuf_path is None:
        parser.error("stdbuf is required to detect receiver readiness on Linux")

    return binary_dir, output_dir, sender_path, receiver_path, stdbuf_path


def build_experiment_matrix(
    args: argparse.Namespace,
) -> list[ExperimentConfiguration]:
    configurations: list[ExperimentConfiguration] = []

    if args.mode == "queue-notification":
        for payload_size in args.payload_sizes:
            for worker_count in args.workers:
                for batch_size in args.batch_sizes:
                    for io_batch_size in args.io_batch_sizes:
                        for queue_notification in QUEUE_NOTIFICATION_POLICIES:
                            configurations.append(
                                ExperimentConfiguration(
                                    receiver_mode="pipeline",
                                    payload_size=payload_size,
                                    worker_count=worker_count,
                                    queue_capacity=args.queue_capacity,
                                    batch_size=batch_size,
                                    io_batch_size=io_batch_size,
                                    payload_buffer_reuse=False,
                                    consumer_buffer_reuse=False,
                                    queue_notification=queue_notification,
                                )
                            )
        return configurations

    if args.mode == "memory-reuse":
        for payload_size in args.payload_sizes:
            for payload_buffer_reuse in (False, True):
                configurations.append(
                    ExperimentConfiguration(
                        receiver_mode="single-threaded",
                        payload_size=payload_size,
                        payload_buffer_reuse=payload_buffer_reuse,
                        consumer_buffer_reuse=False,
                    )
                )

        for worker_count in args.workers:
            for batch_size in args.batch_sizes:
                for io_batch_size in args.io_batch_sizes:
                    for consumer_buffer_reuse in (False, True):
                        configurations.append(
                            ExperimentConfiguration(
                                receiver_mode="pipeline",
                                payload_size=args.consumer_payload_size,
                                worker_count=worker_count,
                                queue_capacity=args.queue_capacity,
                                batch_size=batch_size,
                                io_batch_size=io_batch_size,
                                payload_buffer_reuse=False,
                                consumer_buffer_reuse=(
                                    consumer_buffer_reuse
                                ),
                            )
                        )
        return configurations

    for payload_size in args.payload_sizes:
        configurations.append(
            ExperimentConfiguration(
                receiver_mode="single-threaded",
                payload_size=payload_size,
            )
        )
        if args.mode == "scalability":
            for worker_count in args.workers:
                configurations.append(
                    ExperimentConfiguration(
                        receiver_mode="pipeline",
                        payload_size=payload_size,
                        worker_count=worker_count,
                        queue_capacity=args.queue_capacity,
                    )
                )
        elif args.mode == "batching":
            for worker_count in args.workers:
                for batch_size in args.batch_sizes:
                    configurations.append(
                        ExperimentConfiguration(
                            receiver_mode="pipeline",
                            payload_size=payload_size,
                            worker_count=worker_count,
                            queue_capacity=args.queue_capacity,
                            batch_size=batch_size,
                        )
                    )
        elif args.mode == "io-batching":
            for worker_count in args.workers:
                for batch_size in args.batch_sizes:
                    for io_batch_size in args.io_batch_sizes:
                        configurations.append(
                            ExperimentConfiguration(
                                receiver_mode="pipeline",
                                payload_size=payload_size,
                                worker_count=worker_count,
                                queue_capacity=args.queue_capacity,
                                batch_size=batch_size,
                                io_batch_size=io_batch_size,
                            )
                        )

    return configurations


def create_trial_plan(
    args: argparse.Namespace,
    configurations: list[ExperimentConfiguration],
) -> list[PlannedTrial]:
    ordered_trials: list[tuple[int, ExperimentConfiguration]] = []

    if args.mode == "single-threaded":
        configurations_by_payload = {
            configuration.payload_size: configuration
            for configuration in configurations
        }
        for payload_size in args.payload_sizes:
            configuration = configurations_by_payload[payload_size]
            for repetition in range(1, args.repetitions + 1):
                ordered_trials.append((repetition, configuration))
    else:
        random_generator = random.Random(args.seed)
        for repetition in range(1, args.repetitions + 1):
            block = list(configurations)
            random_generator.shuffle(block)
            ordered_trials.extend(
                (repetition, configuration) for configuration in block
            )

    return [
        PlannedTrial(
            trial_id=f"trial_{execution_order:04d}",
            execution_order=execution_order,
            repetition=repetition,
            configuration=configuration,
        )
        for execution_order, (repetition, configuration) in enumerate(
            ordered_trials,
            start=1,
        )
    ]


def create_unique_run_directory(output_dir: Path) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    candidate = output_dir / timestamp
    suffix = 1

    while candidate.exists():
        candidate = output_dir / f"{timestamp}_{suffix:02d}"
        suffix += 1

    candidate.mkdir()
    (candidate / "raw").mkdir()
    return candidate


def wait_for_receiver_ready(
    process: subprocess.Popen[bytes],
    stdout_path: Path,
    timeout: float,
) -> None:
    ready_bytes = READY_MESSAGE.encode("utf-8")
    readiness_tail = b""
    deadline = time.monotonic() + timeout

    with stdout_path.open("rb") as stdout_file:
        while True:
            new_output = stdout_file.read()
            if new_output:
                search_bytes = readiness_tail + new_output
                if ready_bytes in search_bytes:
                    return
                tail_size = max(len(ready_bytes) - 1, 0)
                readiness_tail = (
                    search_bytes[-tail_size:] if tail_size > 0 else b""
                )

            return_code = process.poll()
            if return_code is not None:
                raise RuntimeError(
                    "receiver exited before reporting readiness "
                    f"(exit code {return_code})"
                )

            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise RuntimeError(
                    f"receiver readiness timed out after {timeout:.3f} seconds"
                )
            time.sleep(min(READINESS_POLL_SECONDS, remaining))


def stop_and_collect_process(
    process: subprocess.Popen[str],
    initial_signal: signal.Signals,
    timeout: float,
) -> tuple[ProcessCapture, bool]:
    escalated = False

    if process.poll() is None:
        try:
            process.send_signal(initial_signal)
        except ProcessLookupError:
            pass

    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        escalated = True
        process.terminate()
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate(timeout=timeout)

    return (
        ProcessCapture(process.returncode, stdout or "", stderr or ""),
        escalated,
    )


def stop_receiver_process(
    process: subprocess.Popen[bytes],
    initial_signal: signal.Signals,
    timeout: float,
) -> tuple[int | None, bool, str | None]:
    """Stop a receiver whose stdout and stderr are redirected to files."""

    escalated = False
    error_message: str | None = None

    if process.poll() is None:
        try:
            process.send_signal(initial_signal)
        except ProcessLookupError:
            pass

    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        escalated = True
        try:
            process.terminate()
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                error_message = (
                    "receiver did not exit after graceful shutdown, "
                    "termination, and kill"
                )

    return process.poll(), escalated, error_message


def run_sender(
    command: list[str],
    sender_timeout: float,
    shutdown_timeout: float,
) -> ProcessCapture:
    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )

    try:
        stdout, stderr = process.communicate(timeout=sender_timeout)
        return ProcessCapture(process.returncode, stdout or "", stderr or "")
    except subprocess.TimeoutExpired:
        capture, _ = stop_and_collect_process(
            process, signal.SIGTERM, shutdown_timeout
        )
        capture.timed_out = True
        return capture
    except KeyboardInterrupt as error:
        capture, _ = stop_and_collect_process(
            process, signal.SIGTERM, shutdown_timeout
        )
        raise SenderInterrupted(capture) from error
    except BaseException:
        stop_and_collect_process(process, signal.SIGTERM, shutdown_timeout)
        raise


def append_error(errors: list[str], message: str) -> None:
    if message and message not in errors:
        errors.append(message)


def extract_label(output: str, label: str) -> str:
    prefix = f"{label}:"
    matches = [
        line[len(prefix) :].strip()
        for line in output.splitlines()
        if line.startswith(prefix)
    ]
    if not matches:
        raise ValueError(f"missing output label: {label}")
    return matches[-1]


def parse_nonnegative_integer(output: str, label: str) -> int:
    text = extract_label(output, label)
    try:
        value = int(text)
    except ValueError as error:
        raise ValueError(f"invalid integer for {label}: {text!r}") from error
    if value < 0:
        raise ValueError(f"negative integer for {label}: {value}")
    return value


def parse_nonnegative_float(output: str, label: str) -> float:
    text = extract_label(output, label)
    try:
        value = float(text)
    except ValueError as error:
        raise ValueError(f"invalid number for {label}: {text!r}") from error
    if not math.isfinite(value) or value < 0.0:
        raise ValueError(f"invalid nonnegative number for {label}: {text!r}")
    return value


def parse_optional_rate(output: str, label: str) -> float | None:
    text = extract_label(output, label)
    if text.startswith("N/A"):
        return None
    try:
        value = float(text)
    except ValueError as error:
        raise ValueError(f"invalid rate for {label}: {text!r}") from error
    if not math.isfinite(value) or value < 0.0:
        raise ValueError(f"invalid nonnegative rate for {label}: {text!r}")
    return value


def parse_pipeline_worker_statistics(
    receiver_output: str,
    expected_worker_count: int,
    payload_size: int,
) -> list[dict[str, int]]:
    workers_by_id: dict[int, dict[str, int]] = {}

    for line in receiver_output.splitlines():
        match = WORKER_STATISTICS_PATTERN.fullmatch(line.strip())
        if match is None:
            continue

        worker_id = int(match.group(1))
        processed_packets = int(match.group(2))
        processed_payload_bytes = int(match.group(3))

        if worker_id in workers_by_id:
            raise ValueError(f"duplicate worker statistics for worker {worker_id}")
        if not 0 <= worker_id < expected_worker_count:
            raise ValueError(
                "worker statistics contain an out-of-range worker ID: "
                f"{worker_id}"
            )

        expected_payload_bytes = processed_packets * payload_size
        if processed_payload_bytes != expected_payload_bytes:
            raise ValueError(
                f"worker {worker_id} payload bytes are inconsistent: "
                f"{processed_payload_bytes} != {expected_payload_bytes}"
            )

        workers_by_id[worker_id] = {
            "worker_id": worker_id,
            "processed_packets": processed_packets,
            "processed_payload_bytes": processed_payload_bytes,
        }

    expected_ids = set(range(expected_worker_count))
    actual_ids = set(workers_by_id)
    if actual_ids != expected_ids:
        missing_ids = sorted(expected_ids - actual_ids)
        extra_ids = sorted(actual_ids - expected_ids)
        details: list[str] = []
        if missing_ids:
            details.append(f"missing IDs {missing_ids}")
        if extra_ids:
            details.append(f"unexpected IDs {extra_ids}")
        raise ValueError(
            "worker statistics do not match the configured workers: "
            + ", ".join(details)
        )

    return [workers_by_id[worker_id] for worker_id in range(expected_worker_count)]


def parse_pipeline_configuration(
    receiver_output: str,
) -> tuple[int, int]:
    matches = [
        match
        for line in receiver_output.splitlines()
        if (match := PIPELINE_CONFIGURATION_PATTERN.fullmatch(line.strip()))
        is not None
    ]
    if len(matches) != 1:
        raise ValueError(
            "expected exactly one pipeline configuration line, "
            f"found {len(matches)}"
        )
    return int(matches[0].group(1)), int(matches[0].group(2))


def parse_pipeline_batch_size(receiver_output: str) -> int:
    matches = [
        match
        for line in receiver_output.splitlines()
        if (match := PIPELINE_BATCH_SIZE_PATTERN.fullmatch(line.strip()))
        is not None
    ]
    if len(matches) != 1:
        raise ValueError(
            "expected exactly one pipeline batch-size line, "
            f"found {len(matches)}"
        )
    return int(matches[0].group(1))


def parse_pipeline_io_batch_size(receiver_output: str) -> int:
    matches = [
        match
        for line in receiver_output.splitlines()
        if (
            match := PIPELINE_IO_BATCH_SIZE_PATTERN.fullmatch(line.strip())
        )
        is not None
    ]
    if len(matches) != 1:
        raise ValueError(
            "expected exactly one pipeline I/O batch-size line, "
            f"found {len(matches)}"
        )
    return int(matches[0].group(1))


def parse_reuse_configuration(
    receiver_output: str,
    pattern: re.Pattern[str],
    description: str,
) -> bool:
    matches = [
        match
        for line in receiver_output.splitlines()
        if (match := pattern.fullmatch(line.strip())) is not None
    ]
    if len(matches) != 1:
        raise ValueError(
            f"expected exactly one {description} line, found {len(matches)}"
        )
    return matches[0].group(1) == "enabled"


def parse_pipeline_queue_notification(receiver_output: str) -> str:
    lines = [
        line.strip()
        for line in receiver_output.splitlines()
        if line.strip().startswith("Pipeline queue notification:")
    ]
    if len(lines) != 1:
        raise ValueError(
            "expected exactly one pipeline queue-notification line, "
            f"found {len(lines)}"
        )
    match = PIPELINE_QUEUE_NOTIFICATION_PATTERN.fullmatch(lines[0])
    if match is None:
        raise ValueError(
            "invalid pipeline queue-notification line: "
            f"{lines[0]!r}"
        )
    return match.group(1)


def validate_queue_operation_metrics(
    *,
    packet_count: int,
    operation_count: int,
    reported_average: float | None,
    maximum_effective_batch_size: int,
    operation_name: str,
) -> None:
    if operation_count == 0:
        if packet_count != 0:
            raise ValueError(
                f"{operation_name} operations are zero despite a positive "
                f"packet count: {packet_count}"
            )
        if reported_average is not None:
            raise ValueError(
                f"{operation_name} average must be N/A when operations are zero"
            )
        return

    if packet_count == 0:
        raise ValueError(
            f"{operation_name} operations are positive despite zero packets"
        )
    if operation_count > packet_count:
        raise ValueError(
            f"{operation_name} operations exceed the corresponding packet "
            f"count: {operation_count} > {packet_count}"
        )
    if reported_average is None:
        raise ValueError(
            f"{operation_name} average is N/A despite positive operations"
        )

    expected_average = packet_count / operation_count
    if not math.isclose(
        reported_average,
        expected_average,
        rel_tol=0.0,
        abs_tol=SIX_DECIMAL_ROUNDING_TOLERANCE,
    ):
        raise ValueError(
            f"{operation_name} average is inconsistent: "
            f"{reported_average} != {packet_count}/{operation_count}"
        )
    if (
        reported_average
        > maximum_effective_batch_size + SIX_DECIMAL_ROUNDING_TOLERANCE
    ):
        raise ValueError(
            f"{operation_name} average exceeds the effective batch limit: "
            f"{reported_average} > {maximum_effective_batch_size}"
        )


def validate_receive_operation_metrics(
    *,
    received_datagrams: int,
    receive_calls: int,
    successful_receive_calls: int,
    reported_average: float | None,
    io_batch_size: int,
) -> None:
    if successful_receive_calls > receive_calls:
        raise ValueError(
            "successful receive calls exceed all receive calls: "
            f"{successful_receive_calls} > {receive_calls}"
        )
    if successful_receive_calls > received_datagrams:
        raise ValueError(
            "successful receive calls exceed received datagrams: "
            f"{successful_receive_calls} > {received_datagrams}"
        )
    if received_datagrams > successful_receive_calls * io_batch_size:
        raise ValueError(
            "received datagrams exceed the configured I/O batch bound: "
            f"{received_datagrams} > "
            f"{successful_receive_calls} * {io_batch_size}"
        )

    if successful_receive_calls == 0:
        if received_datagrams != 0:
            raise ValueError(
                "received datagrams are nonzero despite zero successful "
                f"receive calls: {received_datagrams}"
            )
        if reported_average is not None:
            raise ValueError(
                "average receive batch size must be N/A when successful "
                "receive calls are zero"
            )
        return

    if received_datagrams == 0:
        raise ValueError(
            "successful receive calls are nonzero despite zero received "
            "datagrams"
        )
    if io_batch_size == 1 and received_datagrams != successful_receive_calls:
        raise ValueError(
            "I/O-batch-size-1 received datagrams do not equal successful "
            f"receive calls: {received_datagrams} != "
            f"{successful_receive_calls}"
        )
    if reported_average is None:
        raise ValueError(
            "average receive batch size is N/A despite positive successful "
            "receive calls"
        )

    expected_average = received_datagrams / successful_receive_calls
    if not math.isclose(
        reported_average,
        expected_average,
        rel_tol=0.0,
        abs_tol=SIX_DECIMAL_ROUNDING_TOLERANCE,
    ):
        raise ValueError(
            "average receive batch size is inconsistent: "
            f"{reported_average} != "
            f"{received_datagrams}/{successful_receive_calls}"
        )
    if reported_average < 1.0 - SIX_DECIMAL_ROUNDING_TOLERANCE:
        raise ValueError(
            "average receive batch size is below one: "
            f"{reported_average}"
        )
    if reported_average > io_batch_size + SIX_DECIMAL_ROUNDING_TOLERANCE:
        raise ValueError(
            "average receive batch size exceeds the configured I/O batch "
            f"size: {reported_average} > {io_batch_size}"
        )


def parse_and_validate_metrics(
    requested_packet_count: int,
    benchmark_mode: str,
    configuration: ExperimentConfiguration,
    sender_output: str,
    receiver_output: str,
) -> tuple[dict[str, Any], list[dict[str, int]]]:
    payload_size = configuration.payload_size
    sender_submitted_packets = parse_nonnegative_integer(
        sender_output, "Successfully submitted packets"
    )
    sender_serialized_bytes = parse_nonnegative_integer(
        sender_output, "Total submitted serialized bytes"
    )
    sender_elapsed_seconds = parse_nonnegative_float(
        sender_output, "Elapsed seconds"
    )
    sender_packets_per_second = parse_nonnegative_float(
        sender_output, "Packets per second"
    )
    sender_serialized_throughput = parse_nonnegative_float(
        sender_output, "Serialized throughput (MB/s)"
    )

    receiver_processed_packets = parse_nonnegative_integer(
        receiver_output, "processed_packets"
    )
    receiver_processed_payload_bytes = parse_nonnegative_integer(
        receiver_output, "processed_payload_bytes"
    )
    receiver_active_elapsed_seconds = parse_nonnegative_float(
        receiver_output, "active elapsed seconds"
    )
    receiver_packets_per_second = parse_optional_rate(
        receiver_output, "packets per second"
    )
    receiver_payload_throughput = parse_optional_rate(
        receiver_output, "payload throughput (MB/s)"
    )

    if sender_submitted_packets != requested_packet_count:
        raise ValueError(
            "sender submitted packet count does not match the requested count: "
            f"{sender_submitted_packets} != {requested_packet_count}"
        )

    expected_serialized_bytes = sender_submitted_packets * (
        payload_size + WIRE_HEADER_SIZE
    )
    if sender_serialized_bytes != expected_serialized_bytes:
        raise ValueError(
            "sender serialized byte count is inconsistent: "
            f"{sender_serialized_bytes} != {expected_serialized_bytes}"
        )

    expected_payload_bytes = receiver_processed_packets * payload_size
    if receiver_processed_payload_bytes != expected_payload_bytes:
        raise ValueError(
            "receiver payload byte count is inconsistent: "
            f"{receiver_processed_payload_bytes} != {expected_payload_bytes}"
        )

    if receiver_processed_packets > sender_submitted_packets:
        raise ValueError(
            "receiver processed more packets than the sender submitted: "
            f"{receiver_processed_packets} > {sender_submitted_packets}"
        )

    if (receiver_packets_per_second is None) != (
        receiver_payload_throughput is None
    ):
        raise ValueError(
            "receiver PPS and payload throughput disagree about N/A status"
        )

    if (
        receiver_processed_packets < 2
        and receiver_packets_per_second is not None
    ):
        raise ValueError(
            "receiver reported rates despite processing fewer than two packets"
        )

    received_valid_packets: int | None = None
    enqueued_packets: int | None = None
    enqueue_operations: int | None = None
    dequeue_operations: int | None = None
    average_enqueue_batch_size: float | None = None
    average_dequeue_batch_size: float | None = None
    enqueue_operation_reduction_pct: float | None = None
    dequeue_operation_reduction_pct: float | None = None
    worker_load_imbalance_percent: float | None = None
    worker_statistics: list[dict[str, int]] = []
    received_datagrams: int | None = None
    receive_calls: int | None = None
    successful_receive_calls: int | None = None
    average_receive_batch_size: float | None = None
    receive_operation_reduction_percent: float | None = None
    payload_capacity_growth_events: int | None = None
    consumer_buffer_capacity_growth_events: int | None = None
    payload_growth_events_per_1000_packets: float | None = None
    consumer_growth_events_per_1000_packets: float | None = None
    queue_notification: str | None = None

    if benchmark_mode in (
        "io-batching",
        "memory-reuse",
        "queue-notification",
    ):
        effective_io_batch_size = configuration.io_batch_size or 1
        received_datagrams = parse_nonnegative_integer(
            receiver_output, "received_datagrams"
        )
        receive_calls = parse_nonnegative_integer(
            receiver_output, "receive_calls"
        )
        successful_receive_calls = parse_nonnegative_integer(
            receiver_output, "successful_receive_calls"
        )
        average_receive_batch_size = parse_optional_rate(
            receiver_output, "average_receive_batch_size"
        )

        validate_receive_operation_metrics(
            received_datagrams=received_datagrams,
            receive_calls=receive_calls,
            successful_receive_calls=successful_receive_calls,
            reported_average=average_receive_batch_size,
            io_batch_size=effective_io_batch_size,
        )

        if received_datagrams > sender_submitted_packets:
            raise ValueError(
                "receiver received more datagrams than the sender submitted: "
                f"{received_datagrams} > {sender_submitted_packets}"
            )
        if received_datagrams > 0:
            receive_operation_reduction_percent = 100.0 * (
                1.0 - successful_receive_calls / received_datagrams
            )

    if configuration.receiver_mode == "pipeline":
        if (
            configuration.worker_count is None
            or configuration.queue_capacity is None
        ):
            raise ValueError("pipeline configuration is incomplete")

        reported_worker_count, reported_queue_capacity = (
            parse_pipeline_configuration(receiver_output)
        )
        if reported_worker_count != configuration.worker_count:
            raise ValueError(
                "reported worker count does not match the requested count: "
                f"{reported_worker_count} != {configuration.worker_count}"
            )
        if reported_queue_capacity != configuration.queue_capacity:
            raise ValueError(
                "reported queue capacity does not match the requested capacity: "
                f"{reported_queue_capacity} != {configuration.queue_capacity}"
            )

        if benchmark_mode in (
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            if configuration.io_batch_size is None:
                raise ValueError(
                    "pipeline configuration has no I/O batch size"
                )
            reported_io_batch_size = parse_pipeline_io_batch_size(
                receiver_output
            )
            if reported_io_batch_size != configuration.io_batch_size:
                raise ValueError(
                    "reported I/O batch size does not match the requested "
                    f"size: {reported_io_batch_size} != "
                    f"{configuration.io_batch_size}"
                )

        received_valid_packets = parse_nonnegative_integer(
            receiver_output, "received_valid_packets"
        )
        enqueued_packets = parse_nonnegative_integer(
            receiver_output, "enqueued_packets"
        )
        if received_valid_packets != enqueued_packets:
            raise ValueError(
                "pipeline accounting is inconsistent: "
                f"received_valid_packets={received_valid_packets}, "
                f"enqueued_packets={enqueued_packets}"
            )
        if enqueued_packets != receiver_processed_packets:
            raise ValueError(
                "pipeline accounting is inconsistent: "
                f"enqueued_packets={enqueued_packets}, "
                f"processed_packets={receiver_processed_packets}"
            )
        if (
            benchmark_mode
            in ("io-batching", "memory-reuse", "queue-notification")
            and received_datagrams != received_valid_packets
        ):
            raise ValueError(
                "valid benchmark traffic receive accounting is inconsistent: "
                f"received_datagrams={received_datagrams}, "
                f"received_valid_packets={received_valid_packets}"
            )

        if configuration.batch_size is not None:
            reported_batch_size = parse_pipeline_batch_size(receiver_output)
            if reported_batch_size != configuration.batch_size:
                raise ValueError(
                    "reported batch size does not match the requested size: "
                    f"{reported_batch_size} != {configuration.batch_size}"
                )

            enqueue_operations = parse_nonnegative_integer(
                receiver_output, "enqueue_operations"
            )
            dequeue_operations = parse_nonnegative_integer(
                receiver_output, "dequeue_operations"
            )
            average_enqueue_batch_size = parse_optional_rate(
                receiver_output, "average_enqueue_batch_size"
            )
            average_dequeue_batch_size = parse_optional_rate(
                receiver_output, "average_dequeue_batch_size"
            )

            maximum_effective_batch_size = min(
                configuration.batch_size,
                configuration.queue_capacity,
            )
            validate_queue_operation_metrics(
                packet_count=enqueued_packets,
                operation_count=enqueue_operations,
                reported_average=average_enqueue_batch_size,
                maximum_effective_batch_size=maximum_effective_batch_size,
                operation_name="enqueue",
            )
            validate_queue_operation_metrics(
                packet_count=receiver_processed_packets,
                operation_count=dequeue_operations,
                reported_average=average_dequeue_batch_size,
                maximum_effective_batch_size=maximum_effective_batch_size,
                operation_name="dequeue",
            )

            if configuration.batch_size == 1:
                if enqueue_operations != enqueued_packets:
                    raise ValueError(
                        "batch-size-1 enqueue operations do not equal packets: "
                        f"{enqueue_operations} != {enqueued_packets}"
                    )
                if dequeue_operations != receiver_processed_packets:
                    raise ValueError(
                        "batch-size-1 dequeue operations do not equal packets: "
                        f"{dequeue_operations} != {receiver_processed_packets}"
                    )

            if enqueued_packets > 0:
                enqueue_operation_reduction_pct = 100.0 * (
                    1.0 - enqueue_operations / enqueued_packets
                )
            if receiver_processed_packets > 0:
                dequeue_operation_reduction_pct = 100.0 * (
                    1.0 - dequeue_operations / receiver_processed_packets
                )

        worker_statistics = parse_pipeline_worker_statistics(
            receiver_output,
            configuration.worker_count,
            payload_size,
        )
        worker_packet_sum = sum(
            worker["processed_packets"] for worker in worker_statistics
        )
        worker_payload_sum = sum(
            worker["processed_payload_bytes"] for worker in worker_statistics
        )
        if worker_packet_sum != receiver_processed_packets:
            raise ValueError(
                "worker packet sum does not match global processed packets: "
                f"{worker_packet_sum} != {receiver_processed_packets}"
            )
        if worker_payload_sum != receiver_processed_payload_bytes:
            raise ValueError(
                "worker payload-byte sum does not match global payload bytes: "
                f"{worker_payload_sum} != {receiver_processed_payload_bytes}"
            )

        if receiver_processed_packets > 0:
            average_worker_packets = (
                receiver_processed_packets / configuration.worker_count
            )
            maximum_worker_packets = max(
                worker["processed_packets"] for worker in worker_statistics
            )
            worker_load_imbalance_percent = (
                (maximum_worker_packets - average_worker_packets)
                / average_worker_packets
                * 100.0
            )

    if (
        benchmark_mode
        in ("io-batching", "memory-reuse", "queue-notification")
        and configuration.receiver_mode == "single-threaded"
        and received_datagrams != receiver_processed_packets
    ):
        raise ValueError(
            "valid benchmark traffic single-threaded accounting is "
            f"inconsistent: received_datagrams={received_datagrams}, "
            f"processed_packets={receiver_processed_packets}"
        )

    if benchmark_mode in ("memory-reuse", "queue-notification"):
        if (
            configuration.payload_buffer_reuse is None
            or configuration.consumer_buffer_reuse is None
        ):
            if benchmark_mode == "memory-reuse":
                raise ValueError(
                    "memory-reuse configuration flags are missing"
                )
            raise ValueError(
                "queue-notification buffer-reuse flags are missing"
            )
        if (
            configuration.payload_buffer_reuse
            and configuration.consumer_buffer_reuse
        ):
            raise ValueError("both memory reuse flags are enabled")

        reported_payload_reuse = parse_reuse_configuration(
            receiver_output,
            PAYLOAD_BUFFER_REUSE_PATTERN,
            "payload-buffer-reuse configuration",
        )
        reported_consumer_reuse = parse_reuse_configuration(
            receiver_output,
            CONSUMER_BUFFER_REUSE_PATTERN,
            "consumer-buffer-reuse configuration",
        )
        if reported_payload_reuse != configuration.payload_buffer_reuse:
            raise ValueError(
                "reported payload buffer reuse does not match the planned "
                f"configuration: {reported_payload_reuse} != "
                f"{configuration.payload_buffer_reuse}"
            )
        if reported_consumer_reuse != configuration.consumer_buffer_reuse:
            raise ValueError(
                "reported consumer buffer reuse does not match the planned "
                f"configuration: {reported_consumer_reuse} != "
                f"{configuration.consumer_buffer_reuse}"
            )

        payload_capacity_growth_events = parse_nonnegative_integer(
            receiver_output,
            "payload_capacity_growth_events",
        )
        consumer_buffer_capacity_growth_events = parse_nonnegative_integer(
            receiver_output,
            "consumer_buffer_capacity_growth_events",
        )

        if payload_size == 0:
            expected_payload_growth_events = 0
        elif configuration.payload_buffer_reuse:
            expected_payload_growth_events = (
                1 if receiver_processed_packets > 0 else 0
            )
        else:
            expected_payload_growth_events = receiver_processed_packets
        if payload_capacity_growth_events != expected_payload_growth_events:
            raise ValueError(
                "payload capacity growth events are inconsistent: "
                f"{payload_capacity_growth_events} != "
                f"{expected_payload_growth_events}"
            )

        if configuration.receiver_mode == "single-threaded":
            expected_consumer_growth_events = 0
        elif configuration.batch_size == 1:
            expected_consumer_growth_events = 0
        elif configuration.consumer_buffer_reuse:
            expected_consumer_growth_events = configuration.worker_count
        else:
            expected_consumer_growth_events = dequeue_operations
        if (
            consumer_buffer_capacity_growth_events
            != expected_consumer_growth_events
        ):
            raise ValueError(
                "consumer buffer capacity growth events are inconsistent: "
                f"{consumer_buffer_capacity_growth_events} != "
                f"{expected_consumer_growth_events}"
            )

        if receiver_processed_packets > 0:
            payload_growth_events_per_1000_packets = (
                1000.0
                * payload_capacity_growth_events
                / receiver_processed_packets
            )
            consumer_growth_events_per_1000_packets = (
                1000.0
                * consumer_buffer_capacity_growth_events
                / receiver_processed_packets
            )

    if benchmark_mode == "queue-notification":
        if configuration.receiver_mode != "pipeline":
            raise ValueError(
                "queue-notification mode requires a pipeline configuration"
            )
        if configuration.queue_notification not in QUEUE_NOTIFICATION_POLICIES:
            raise ValueError(
                "queue-notification configuration policy is missing or "
                f"invalid: {configuration.queue_notification!r}"
            )
        if (
            configuration.payload_buffer_reuse is not False
            or configuration.consumer_buffer_reuse is not False
        ):
            raise ValueError(
                "queue-notification mode requires both buffer reuse "
                "features to be disabled"
            )

        queue_notification = parse_pipeline_queue_notification(
            receiver_output
        )
        if queue_notification != configuration.queue_notification:
            raise ValueError(
                "reported queue notification policy does not match the "
                f"planned configuration: {queue_notification!r} != "
                f"{configuration.queue_notification!r}"
            )

    unprocessed_packet_count = (
        sender_submitted_packets - receiver_processed_packets
    )
    estimated_packet_loss_percent = (
        unprocessed_packet_count / sender_submitted_packets
    ) * 100.0

    metrics: dict[str, Any] = {
        "sender_submitted_packets": sender_submitted_packets,
        "sender_serialized_bytes": sender_serialized_bytes,
        "sender_elapsed_seconds": sender_elapsed_seconds,
        "sender_packets_per_second": sender_packets_per_second,
        "sender_serialized_throughput_mb_s": sender_serialized_throughput,
        "received_valid_packets": received_valid_packets,
        "enqueued_packets": enqueued_packets,
        "receiver_processed_packets": receiver_processed_packets,
        "receiver_processed_payload_bytes": receiver_processed_payload_bytes,
        "receiver_active_elapsed_seconds": receiver_active_elapsed_seconds,
        "receiver_packets_per_second": receiver_packets_per_second,
        "receiver_payload_throughput_mb_s": receiver_payload_throughput,
        "unprocessed_packet_count": unprocessed_packet_count,
        "estimated_packet_loss_percent": estimated_packet_loss_percent,
        "worker_load_imbalance_percent": worker_load_imbalance_percent,
    }
    if configuration.batch_size is not None:
        metrics.update(
            {
                "batch_size": configuration.batch_size,
                "enqueue_operations": enqueue_operations,
                "dequeue_operations": dequeue_operations,
                "average_enqueue_batch_size": average_enqueue_batch_size,
                "average_dequeue_batch_size": average_dequeue_batch_size,
                "enqueue_operation_reduction_pct": (
                    enqueue_operation_reduction_pct
                ),
                "dequeue_operation_reduction_pct": (
                    dequeue_operation_reduction_pct
                ),
            }
        )
    if benchmark_mode in (
        "io-batching",
        "memory-reuse",
        "queue-notification",
    ):
        metrics.update(
            {
                "io_batch_size": configuration.io_batch_size,
                "received_datagrams": received_datagrams,
                "receive_calls": receive_calls,
                "successful_receive_calls": successful_receive_calls,
                "average_receive_batch_size": average_receive_batch_size,
                "receive_operation_reduction_percent": (
                    receive_operation_reduction_percent
                ),
            }
        )
    if benchmark_mode in ("memory-reuse", "queue-notification"):
        metrics.update(
            {
                "payload_buffer_reuse": (
                    configuration.payload_buffer_reuse
                ),
                "consumer_buffer_reuse": (
                    configuration.consumer_buffer_reuse
                ),
                "payload_capacity_growth_events": (
                    payload_capacity_growth_events
                ),
                "consumer_buffer_capacity_growth_events": (
                    consumer_buffer_capacity_growth_events
                ),
                "payload_growth_events_per_1000_packets": (
                    payload_growth_events_per_1000_packets
                ),
                "consumer_growth_events_per_1000_packets": (
                    consumer_growth_events_per_1000_packets
                ),
            }
        )
    if benchmark_mode == "queue-notification":
        metrics["queue_notification"] = queue_notification
    return metrics, worker_statistics


def empty_trial_record(
    packet_count: int,
    planned_trial: PlannedTrial,
    benchmark_mode: str,
) -> dict[str, Any]:
    configuration = planned_trial.configuration
    if benchmark_mode == "queue-notification":
        fieldnames = QUEUE_NOTIFICATION_RAW_RESULT_FIELDS
    elif benchmark_mode == "memory-reuse":
        fieldnames = MEMORY_REUSE_RAW_RESULT_FIELDS
    elif benchmark_mode == "io-batching":
        fieldnames = IO_BATCH_RAW_RESULT_FIELDS
    elif benchmark_mode == "batching":
        fieldnames = BATCH_RAW_RESULT_FIELDS
    else:
        fieldnames = RAW_RESULT_FIELDS
    record = {field: None for field in fieldnames}
    record.update(
        {
            "trial_id": planned_trial.trial_id,
            "execution_order": planned_trial.execution_order,
            "repetition": planned_trial.repetition,
            "requested_packet_count": packet_count,
            "payload_size": configuration.payload_size,
            "trial_number": planned_trial.repetition,
            "receiver_mode": configuration.receiver_mode,
            "worker_count": configuration.worker_count,
            "queue_capacity": configuration.queue_capacity,
            "status": "failed",
            "error_description": "",
        }
    )
    if benchmark_mode in (
        "batching",
        "io-batching",
        "memory-reuse",
        "queue-notification",
    ):
        record["batch_size"] = configuration.batch_size
    if benchmark_mode in (
        "io-batching",
        "memory-reuse",
        "queue-notification",
    ):
        record["io_batch_size"] = configuration.io_batch_size
    if benchmark_mode in ("memory-reuse", "queue-notification"):
        record["payload_buffer_reuse"] = (
            configuration.payload_buffer_reuse
        )
        record["consumer_buffer_reuse"] = (
            configuration.consumer_buffer_reuse
        )
    if benchmark_mode == "queue-notification":
        record["queue_notification"] = configuration.queue_notification
    return record


def save_raw_output(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8", errors="surrogateescape")


def run_trial(
    *,
    args: argparse.Namespace,
    planned_trial: PlannedTrial,
    sender_path: Path,
    receiver_path: Path,
    stdbuf_path: str,
    run_directory: Path,
) -> tuple[dict[str, Any], list[dict[str, Any]], bool]:
    configuration = planned_trial.configuration
    record = empty_trial_record(
        args.packet_count,
        planned_trial,
        args.mode,
    )
    worker_rows: list[dict[str, Any]] = []
    errors: list[str] = []
    interrupted = False

    if args.mode == "single-threaded":
        slug = (
            f"payload_{configuration.payload_size:04d}_"
            f"trial_{planned_trial.repetition:02d}"
        )
    else:
        slug = (
            f"{planned_trial.trial_id}_{configuration.identifier()}_"
            f"rep_{planned_trial.repetition:02d}"
        )

    raw_directory = run_directory / "raw"
    raw_paths = {
        "sender_stdout_file": raw_directory / f"{slug}_sender.stdout.txt",
        "sender_stderr_file": raw_directory / f"{slug}_sender.stderr.txt",
        "receiver_stdout_file": raw_directory / f"{slug}_receiver.stdout.txt",
        "receiver_stderr_file": raw_directory / f"{slug}_receiver.stderr.txt",
    }
    for field, path in raw_paths.items():
        record[field] = path.relative_to(run_directory).as_posix()

    receiver_process: subprocess.Popen[bytes] | None = None
    receiver_stdout_file: Any | None = None
    receiver_stderr_file: Any | None = None
    receiver_return_code: int | None = None
    sender_capture = ProcessCapture(None, "", "")

    try:
        receiver_stdout_file = raw_paths["receiver_stdout_file"].open(
            "wb", buffering=0
        )
        receiver_stderr_file = raw_paths["receiver_stderr_file"].open(
            "wb", buffering=0
        )

        receiver_command = [
            stdbuf_path,
            "-oL",
            "-eL",
            str(receiver_path),
            *configuration.receiver_arguments(),
        ]
        receiver_process = subprocess.Popen(
            receiver_command,
            stdout=receiver_stdout_file,
            stderr=receiver_stderr_file,
            text=False,
            start_new_session=True,
        )

        wait_for_receiver_ready(
            receiver_process,
            raw_paths["receiver_stdout_file"],
            args.readiness_timeout,
        )

        sender_command = [
            str(sender_path),
            str(args.packet_count),
            str(configuration.payload_size),
        ]
        try:
            sender_capture = run_sender(
                sender_command,
                args.sender_timeout,
                args.shutdown_timeout,
            )
        except SenderInterrupted as error:
            sender_capture = error.capture
            raise KeyboardInterrupt from error

        if sender_capture.timed_out:
            append_error(
                errors,
                f"sender timed out after {args.sender_timeout:.3f} seconds",
            )

        time.sleep(args.drain_delay)
    except KeyboardInterrupt:
        interrupted = True
        append_error(errors, "benchmark interrupted by user")
    except Exception as error:  # Trial failures are recorded and the suite continues.
        append_error(errors, str(error))
    finally:
        if receiver_process is not None:
            receiver_return_code = receiver_process.poll()
            try:
                (
                    receiver_return_code,
                    escalated,
                    shutdown_error,
                ) = stop_receiver_process(
                    receiver_process,
                    signal.SIGINT,
                    args.shutdown_timeout,
                )
                if escalated:
                    append_error(
                        errors,
                        "receiver exceeded the graceful shutdown timeout "
                        "and required termination",
                    )
                if shutdown_error is not None:
                    append_error(errors, shutdown_error)
            except KeyboardInterrupt:
                interrupted = True
                append_error(errors, "benchmark interrupted during cleanup")
                if receiver_process.poll() is None:
                    try:
                        receiver_process.kill()
                    except ProcessLookupError:
                        pass
                try:
                    receiver_return_code = receiver_process.wait(
                        timeout=args.shutdown_timeout
                    )
                except subprocess.TimeoutExpired:
                    append_error(
                        errors,
                        "receiver did not exit after kill during cleanup",
                    )
                    receiver_return_code = receiver_process.poll()
                except KeyboardInterrupt:
                    interrupted = True
                    append_error(
                        errors,
                        "benchmark interrupted again during receiver cleanup",
                    )
                    receiver_return_code = receiver_process.poll()

        for stream_name, log_file in (
            ("stdout", receiver_stdout_file),
            ("stderr", receiver_stderr_file),
        ):
            if log_file is not None:
                try:
                    log_file.close()
                except OSError as error:
                    append_error(
                        errors,
                        f"could not close receiver {stream_name} log: {error}",
                    )

    def read_receiver_log(path: Path, stream_name: str) -> str:
        try:
            return path.read_text(
                encoding="utf-8",
                errors="surrogateescape",
            )
        except OSError as error:
            append_error(
                errors,
                f"could not read receiver {stream_name} log: {error}",
            )
            return ""

    receiver_stdout = read_receiver_log(
        raw_paths["receiver_stdout_file"],
        "stdout",
    )
    receiver_stderr = read_receiver_log(
        raw_paths["receiver_stderr_file"],
        "stderr",
    )

    save_raw_output(raw_paths["sender_stdout_file"], sender_capture.stdout)
    save_raw_output(raw_paths["sender_stderr_file"], sender_capture.stderr)

    record["sender_return_code"] = sender_capture.return_code
    record["receiver_return_code"] = receiver_return_code

    if sender_capture.return_code is not None and sender_capture.return_code != 0:
        append_error(
            errors,
            f"sender exited with code {sender_capture.return_code}",
        )
    if receiver_process is not None and receiver_return_code != 0:
        append_error(
            errors,
            f"receiver exited with code {receiver_return_code}",
        )

    if not errors:
        try:
            metrics, worker_statistics = parse_and_validate_metrics(
                args.packet_count,
                args.mode,
                configuration,
                sender_capture.stdout,
                receiver_stdout,
            )
            record.update(metrics)
            record["status"] = "success"
            worker_rows = []
            for worker in worker_statistics:
                worker_row = {
                    "trial_id": planned_trial.trial_id,
                    "repetition": planned_trial.repetition,
                    "payload_size": configuration.payload_size,
                    "worker_count": configuration.worker_count,
                    "queue_capacity": configuration.queue_capacity,
                    **worker,
                }
                if args.mode in (
                    "batching",
                    "io-batching",
                    "memory-reuse",
                    "queue-notification",
                ):
                    worker_row["batch_size"] = configuration.batch_size
                if args.mode in (
                    "io-batching",
                    "memory-reuse",
                    "queue-notification",
                ):
                    worker_row["io_batch_size"] = configuration.io_batch_size
                if args.mode in ("memory-reuse", "queue-notification"):
                    worker_row["payload_buffer_reuse"] = (
                        configuration.payload_buffer_reuse
                    )
                    worker_row["consumer_buffer_reuse"] = (
                        configuration.consumer_buffer_reuse
                    )
                if args.mode == "queue-notification":
                    worker_row["queue_notification"] = (
                        configuration.queue_notification
                    )
                worker_rows.append(worker_row)
        except ValueError as error:
            append_error(errors, str(error))

    record["error_description"] = "; ".join(errors)
    return record, worker_rows, interrupted


def write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def numeric_values(records: list[dict[str, Any]], field: str) -> list[float]:
    return [
        float(record[field])
        for record in records
        if record.get(field) is not None
    ]


def mean_or_none(values: list[float]) -> float | None:
    return statistics.fmean(values) if values else None


def median_or_none(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def sample_stdev_or_none(values: list[float]) -> float | None:
    return statistics.stdev(values) if len(values) >= 2 else None


def finite_ratio_or_none(
    numerator: float | None,
    denominator: float | None,
) -> float | None:
    if numerator is None or denominator is None or denominator == 0.0:
        return None
    ratio = numerator / denominator
    return ratio if math.isfinite(ratio) and ratio >= 0.0 else None


def percentage_reduction_or_none(
    optimized: float | None,
    baseline: float | None,
) -> float | None:
    if optimized is None or baseline is None or baseline == 0.0:
        return None
    reduction = 100.0 * (1.0 - optimized / baseline)
    return reduction if math.isfinite(reduction) else None


def create_summary(
    raw_records: list[dict[str, Any]],
    configurations: list[ExperimentConfiguration],
    benchmark_mode: str,
) -> list[dict[str, Any]]:
    summary_rows: list[dict[str, Any]] = []

    for configuration in configurations:
        attempted = [
            record
            for record in raw_records
            if (
                record["payload_size"] == configuration.payload_size
                and record["receiver_mode"] == configuration.receiver_mode
                and record["worker_count"] == configuration.worker_count
                and record["queue_capacity"] == configuration.queue_capacity
                and record.get("batch_size") == configuration.batch_size
                and record.get("io_batch_size") == configuration.io_batch_size
                and record.get("payload_buffer_reuse")
                == configuration.payload_buffer_reuse
                and record.get("consumer_buffer_reuse")
                == configuration.consumer_buffer_reuse
                and record.get("queue_notification")
                == configuration.queue_notification
            )
        ]
        successful = [
            record for record in attempted if record["status"] == "success"
        ]

        sender_pps = numeric_values(successful, "sender_packets_per_second")
        receiver_pps = numeric_values(successful, "receiver_packets_per_second")
        sender_throughput = numeric_values(
            successful, "sender_serialized_throughput_mb_s"
        )
        receiver_throughput = numeric_values(
            successful, "receiver_payload_throughput_mb_s"
        )
        loss_percentages = numeric_values(
            successful, "estimated_packet_loss_percent"
        )
        load_imbalance_percentages = numeric_values(
            successful, "worker_load_imbalance_percent"
        )
        enqueue_operations = numeric_values(
            successful, "enqueue_operations"
        )
        dequeue_operations = numeric_values(
            successful, "dequeue_operations"
        )
        average_enqueue_batch_sizes = numeric_values(
            successful, "average_enqueue_batch_size"
        )
        average_dequeue_batch_sizes = numeric_values(
            successful, "average_dequeue_batch_size"
        )
        enqueue_operation_reductions = numeric_values(
            successful, "enqueue_operation_reduction_pct"
        )
        dequeue_operation_reductions = numeric_values(
            successful, "dequeue_operation_reduction_pct"
        )
        received_datagrams = numeric_values(
            successful, "received_datagrams"
        )
        receive_calls = numeric_values(successful, "receive_calls")
        successful_receive_calls = numeric_values(
            successful, "successful_receive_calls"
        )
        average_receive_batch_sizes = numeric_values(
            successful, "average_receive_batch_size"
        )
        receive_operation_reductions = numeric_values(
            successful, "receive_operation_reduction_percent"
        )
        payload_capacity_growth_events = numeric_values(
            successful, "payload_capacity_growth_events"
        )
        consumer_buffer_capacity_growth_events = numeric_values(
            successful, "consumer_buffer_capacity_growth_events"
        )
        payload_growth_events_per_1000_packets = numeric_values(
            successful, "payload_growth_events_per_1000_packets"
        )
        consumer_growth_events_per_1000_packets = numeric_values(
            successful, "consumer_growth_events_per_1000_packets"
        )

        receiver_stdev = sample_stdev_or_none(receiver_pps)
        receiver_mean = mean_or_none(receiver_pps)
        receiver_cv = finite_ratio_or_none(receiver_stdev, receiver_mean)

        summary_row = {
            "payload_size": configuration.payload_size,
            "receiver_mode": configuration.receiver_mode,
            "worker_count": configuration.worker_count,
            "queue_capacity": configuration.queue_capacity,
            "attempted_trials": len(attempted),
            "successful_trials": len(successful),
            "failed_trials": len(attempted) - len(successful),
            "sender_rate_observations": len(sender_pps),
            "receiver_rate_observations": len(receiver_pps),
            "sender_throughput_observations": len(sender_throughput),
            "receiver_throughput_observations": len(receiver_throughput),
            "packet_loss_observations": len(loss_percentages),
            "mean_sender_pps": mean_or_none(sender_pps),
            "median_sender_pps": median_or_none(sender_pps),
            "sample_stdev_sender_pps": sample_stdev_or_none(sender_pps),
            "mean_receiver_pps": receiver_mean,
            "median_receiver_pps": median_or_none(receiver_pps),
            "sample_stdev_receiver_pps": receiver_stdev,
            "receiver_pps_coefficient_of_variation": receiver_cv,
            "mean_sender_serialized_throughput_mb_s": mean_or_none(
                sender_throughput
            ),
            "mean_receiver_payload_throughput_mb_s": mean_or_none(
                receiver_throughput
            ),
            "mean_estimated_packet_loss_percent": mean_or_none(
                loss_percentages
            ),
            "minimum_receiver_pps": min(receiver_pps)
            if receiver_pps
            else None,
            "maximum_receiver_pps": max(receiver_pps)
            if receiver_pps
            else None,
            "worker_load_imbalance_observations": len(
                load_imbalance_percentages
            ),
            "mean_worker_load_imbalance_percent": mean_or_none(
                load_imbalance_percentages
            ),
            "median_worker_load_imbalance_percent": median_or_none(
                load_imbalance_percentages
            ),
            "sample_stdev_worker_load_imbalance_percent": (
                sample_stdev_or_none(load_imbalance_percentages)
            ),
            "architecture_speedup": None,
            "worker_speedup": None,
            "worker_efficiency_percent": None,
        }
        if benchmark_mode in (
            "batching",
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            summary_row.update(
                {
                    "batch_size": configuration.batch_size,
                    "enqueue_operation_observations": len(
                        enqueue_operations
                    ),
                    "dequeue_operation_observations": len(
                        dequeue_operations
                    ),
                    "average_enqueue_batch_size_observations": len(
                        average_enqueue_batch_sizes
                    ),
                    "average_dequeue_batch_size_observations": len(
                        average_dequeue_batch_sizes
                    ),
                    "enqueue_operation_reduction_observations": len(
                        enqueue_operation_reductions
                    ),
                    "dequeue_operation_reduction_observations": len(
                        dequeue_operation_reductions
                    ),
                    "mean_enqueue_operations": mean_or_none(
                        enqueue_operations
                    ),
                    "mean_dequeue_operations": mean_or_none(
                        dequeue_operations
                    ),
                    "mean_average_enqueue_batch_size": mean_or_none(
                        average_enqueue_batch_sizes
                    ),
                    "mean_average_dequeue_batch_size": mean_or_none(
                        average_dequeue_batch_sizes
                    ),
                    "mean_enqueue_operation_reduction_percent": mean_or_none(
                        enqueue_operation_reductions
                    ),
                    "mean_dequeue_operation_reduction_percent": mean_or_none(
                        dequeue_operation_reductions
                    ),
                    "batching_speedup": None,
                    "worker_scaling_ratio": None,
                    "parallel_efficiency_percent": None,
                    "architecture_ratio": None,
                }
            )
        if benchmark_mode in (
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            receive_batch_stdev = sample_stdev_or_none(
                average_receive_batch_sizes
            )
            receive_batch_mean = mean_or_none(
                average_receive_batch_sizes
            )
            receive_batch_cv = finite_ratio_or_none(
                receive_batch_stdev,
                receive_batch_mean,
            )
            summary_row.update(
                {
                    "io_batch_size": configuration.io_batch_size,
                    "received_datagrams_observations": len(
                        received_datagrams
                    ),
                    "receive_calls_observations": len(receive_calls),
                    "successful_receive_calls_observations": len(
                        successful_receive_calls
                    ),
                    "average_receive_batch_size_observations": len(
                        average_receive_batch_sizes
                    ),
                    "receive_operation_reduction_percent_observations": len(
                        receive_operation_reductions
                    ),
                    "mean_received_datagrams": mean_or_none(
                        received_datagrams
                    ),
                    "mean_receive_calls": mean_or_none(receive_calls),
                    "mean_successful_receive_calls": mean_or_none(
                        successful_receive_calls
                    ),
                    "mean_average_receive_batch_size": receive_batch_mean,
                    "mean_receive_operation_reduction_percent": mean_or_none(
                        receive_operation_reductions
                    ),
                    "io_batching_speedup": None,
                    "queue_batching_speedup": None,
                    "combined_batching_speedup": None,
                    "batching_interaction_factor": None,
                    "stdev_average_receive_batch_size": receive_batch_stdev,
                    "median_average_receive_batch_size": median_or_none(
                        average_receive_batch_sizes
                    ),
                    "cv_average_receive_batch_size_percent": (
                        receive_batch_cv * 100.0
                        if receive_batch_cv is not None
                        else None
                    ),
                }
            )
        if benchmark_mode in ("memory-reuse", "queue-notification"):
            summary_row.update(
                {
                    "payload_buffer_reuse": (
                        configuration.payload_buffer_reuse
                    ),
                    "consumer_buffer_reuse": (
                        configuration.consumer_buffer_reuse
                    ),
                    "payload_capacity_growth_events_observations": len(
                        payload_capacity_growth_events
                    ),
                    "consumer_buffer_capacity_growth_events_observations": (
                        len(consumer_buffer_capacity_growth_events)
                    ),
                    "payload_growth_events_per_1000_packets_observations": (
                        len(payload_growth_events_per_1000_packets)
                    ),
                    "consumer_growth_events_per_1000_packets_observations": (
                        len(consumer_growth_events_per_1000_packets)
                    ),
                    "mean_payload_capacity_growth_events": mean_or_none(
                        payload_capacity_growth_events
                    ),
                    "mean_consumer_buffer_capacity_growth_events": (
                        mean_or_none(consumer_buffer_capacity_growth_events)
                    ),
                    "mean_payload_growth_events_per_1000_packets": (
                        mean_or_none(payload_growth_events_per_1000_packets)
                    ),
                    "mean_consumer_growth_events_per_1000_packets": (
                        mean_or_none(consumer_growth_events_per_1000_packets)
                    ),
                    "memory_reuse_speedup": None,
                    "payload_growth_reduction_percent": None,
                    "consumer_growth_reduction_percent": None,
                }
            )
        if benchmark_mode == "queue-notification":
            summary_row.update(
                {
                    "queue_notification": (
                        configuration.queue_notification
                    ),
                    "notification_speedup": None,
                }
            )
        summary_rows.append(summary_row)

    rows_by_group = {
        (
            row["payload_size"],
            row["receiver_mode"],
            row["worker_count"],
            row["queue_capacity"],
            row.get("batch_size"),
            row.get("io_batch_size"),
            row.get("payload_buffer_reuse"),
            row.get("consumer_buffer_reuse"),
            row.get("queue_notification"),
        ): row
        for row in summary_rows
    }

    for row in summary_rows:
        if benchmark_mode == "memory-reuse" and (
            row.get("payload_buffer_reuse")
            or row.get("consumer_buffer_reuse")
        ):
            baseline_row = rows_by_group.get(
                (
                    row["payload_size"],
                    row["receiver_mode"],
                    row["worker_count"],
                    row["queue_capacity"],
                    row.get("batch_size"),
                    row.get("io_batch_size"),
                    False,
                    False,
                    row.get("queue_notification"),
                )
            )
            if baseline_row is not None:
                row["memory_reuse_speedup"] = finite_ratio_or_none(
                    row["mean_receiver_pps"],
                    baseline_row["mean_receiver_pps"],
                )
                if row.get("payload_buffer_reuse"):
                    row["payload_growth_reduction_percent"] = (
                        percentage_reduction_or_none(
                            row[
                                "mean_payload_growth_events_per_1000_packets"
                            ],
                            baseline_row[
                                "mean_payload_growth_events_per_1000_packets"
                            ],
                        )
                    )
                if row.get("consumer_buffer_reuse"):
                    row["consumer_growth_reduction_percent"] = (
                        percentage_reduction_or_none(
                            row[
                                "mean_consumer_growth_events_per_1000_packets"
                            ],
                            baseline_row[
                                "mean_consumer_growth_events_per_1000_packets"
                            ],
                        )
                    )

        if row["receiver_mode"] != "pipeline":
            continue

        pipeline_mean = row["mean_receiver_pps"]
        single_row = rows_by_group.get(
            (
                row["payload_size"],
                "single-threaded",
                None,
                None,
                None,
                None,
                row.get("payload_buffer_reuse"),
                row.get("consumer_buffer_reuse"),
                row.get("queue_notification"),
            )
        )
        worker_one_row = rows_by_group.get(
            (
                row["payload_size"],
                "pipeline",
                1,
                row["queue_capacity"],
                row.get("batch_size"),
                row.get("io_batch_size"),
                row.get("payload_buffer_reuse"),
                row.get("consumer_buffer_reuse"),
                row.get("queue_notification"),
            )
        )
        single_mean = (
            single_row["mean_receiver_pps"] if single_row is not None else None
        )
        worker_one_mean = (
            worker_one_row["mean_receiver_pps"]
            if worker_one_row is not None
            else None
        )

        row["architecture_speedup"] = finite_ratio_or_none(
            pipeline_mean,
            single_mean,
        )

        worker_speedup = finite_ratio_or_none(
            pipeline_mean,
            worker_one_mean,
        )
        if worker_speedup is not None:
            row["worker_speedup"] = worker_speedup
            worker_efficiency_percent = (
                worker_speedup / row["worker_count"] * 100.0
            )
            if math.isfinite(worker_efficiency_percent):
                row["worker_efficiency_percent"] = worker_efficiency_percent

        if benchmark_mode in (
            "batching",
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            batch_one_row = rows_by_group.get(
                (
                    row["payload_size"],
                    "pipeline",
                    row["worker_count"],
                    row["queue_capacity"],
                    1,
                    row.get("io_batch_size"),
                    row.get("payload_buffer_reuse"),
                    row.get("consumer_buffer_reuse"),
                    row.get("queue_notification"),
                )
            )
            batch_one_mean = (
                batch_one_row["mean_receiver_pps"]
                if batch_one_row is not None
                else None
            )
            row["batching_speedup"] = finite_ratio_or_none(
                pipeline_mean,
                batch_one_mean,
            )
            row["worker_scaling_ratio"] = worker_speedup
            row["parallel_efficiency_percent"] = row[
                "worker_efficiency_percent"
            ]
            row["architecture_ratio"] = row["architecture_speedup"]

        if benchmark_mode in (
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            io_one_row = rows_by_group.get(
                (
                    row["payload_size"],
                    "pipeline",
                    row["worker_count"],
                    row["queue_capacity"],
                    row.get("batch_size"),
                    1,
                    row.get("payload_buffer_reuse"),
                    row.get("consumer_buffer_reuse"),
                    row.get("queue_notification"),
                )
            )
            queue_one_same_io_row = rows_by_group.get(
                (
                    row["payload_size"],
                    "pipeline",
                    row["worker_count"],
                    row["queue_capacity"],
                    1,
                    row.get("io_batch_size"),
                    row.get("payload_buffer_reuse"),
                    row.get("consumer_buffer_reuse"),
                    row.get("queue_notification"),
                )
            )
            combined_reference_row = rows_by_group.get(
                (
                    row["payload_size"],
                    "pipeline",
                    row["worker_count"],
                    row["queue_capacity"],
                    1,
                    1,
                    row.get("payload_buffer_reuse"),
                    row.get("consumer_buffer_reuse"),
                    row.get("queue_notification"),
                )
            )

            io_one_mean = (
                io_one_row["mean_receiver_pps"]
                if io_one_row is not None
                else None
            )
            queue_one_same_io_mean = (
                queue_one_same_io_row["mean_receiver_pps"]
                if queue_one_same_io_row is not None
                else None
            )
            combined_reference_mean = (
                combined_reference_row["mean_receiver_pps"]
                if combined_reference_row is not None
                else None
            )

            row["io_batching_speedup"] = finite_ratio_or_none(
                pipeline_mean,
                io_one_mean,
            )
            row["queue_batching_speedup"] = finite_ratio_or_none(
                pipeline_mean,
                queue_one_same_io_mean,
            )
            row["combined_batching_speedup"] = finite_ratio_or_none(
                pipeline_mean,
                combined_reference_mean,
            )

            if all(
                value is not None
                for value in (
                    pipeline_mean,
                    combined_reference_mean,
                    io_one_mean,
                    queue_one_same_io_mean,
                )
            ):
                interaction_denominator = (
                    io_one_mean * queue_one_same_io_mean
                )
                if interaction_denominator != 0.0:
                    interaction_factor = (
                        pipeline_mean * combined_reference_mean
                        / interaction_denominator
                    )
                    if (
                        math.isfinite(interaction_factor)
                        and interaction_factor >= 0.0
                    ):
                        row["batching_interaction_factor"] = (
                            interaction_factor
                        )

        if (
            benchmark_mode == "queue-notification"
            and row.get("queue_notification") == "handoff"
        ):
            broadcast_row = rows_by_group.get(
                (
                    row["payload_size"],
                    row["receiver_mode"],
                    row["worker_count"],
                    row["queue_capacity"],
                    row.get("batch_size"),
                    row.get("io_batch_size"),
                    row.get("payload_buffer_reuse"),
                    row.get("consumer_buffer_reuse"),
                    "broadcast",
                )
            )
            broadcast_mean = (
                broadcast_row["mean_receiver_pps"]
                if broadcast_row is not None
                else None
            )
            row["notification_speedup"] = finite_ratio_or_none(
                pipeline_mean,
                broadcast_mean,
            )

    return summary_rows


def command_output(command: list[str], timeout: float = 5.0) -> tuple[bool, str]:
    try:
        result = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False, "unavailable"

    output = result.stdout.strip()
    if result.returncode != 0:
        return False, output or "unavailable"
    return True, output


def read_cmake_cache(binary_dir: Path) -> dict[str, str]:
    cache_path = binary_dir / "CMakeCache.txt"
    if not cache_path.is_file():
        return {}

    values: dict[str, str] = {}
    try:
        for line in cache_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not line or line.startswith(("#", "//")) or "=" not in line:
                continue
            left, value = line.split("=", 1)
            key = left.split(":", 1)[0]
            values[key] = value
    except OSError:
        return {}
    return values


def cpu_model() -> str:
    cpuinfo = Path("/proc/cpuinfo")
    try:
        for line in cpuinfo.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith("model name") and ":" in line:
                return line.split(":", 1)[1].strip()
    except OSError:
        pass

    fallback = platform.processor().strip()
    return fallback or "unavailable"


def collect_environment(
    *,
    project_root: Path,
    binary_dir: Path,
    run_directory: Path,
    args: argparse.Namespace,
    sender_path: Path,
    receiver_path: Path,
    configurations: list[ExperimentConfiguration],
    trial_plan: list[PlannedTrial],
) -> dict[str, Any]:
    timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    cache = read_cmake_cache(binary_dir)

    _, cmake_output = command_output(["cmake", "--version"])
    cmake_version = cmake_output.splitlines()[0] if cmake_output else "unavailable"

    compiler_path = cache.get("CMAKE_CXX_COMPILER", "unavailable")
    compiler_version = "unavailable"
    if compiler_path != "unavailable":
        _, compiler_output = command_output([compiler_path, "--version"])
        if compiler_output:
            compiler_version = compiler_output.splitlines()[0]

    git_hash_ok, git_hash = command_output(
        ["git", "-C", str(project_root), "rev-parse", "HEAD"]
    )
    git_status_ok, git_status = command_output(
        ["git", "-C", str(project_root), "status", "--porcelain"]
    )

    logical_cpu_count: int | str = os.cpu_count() or "unavailable"

    environment = {
        "utc_experiment_timestamp": timestamp,
        "run_directory": str(run_directory),
        "operating_system": {
            "system": platform.system() or "unavailable",
            "release": platform.release() or "unavailable",
            "version": platform.version() or "unavailable",
            "platform": platform.platform() or "unavailable",
        },
        "cpu": {
            "model": cpu_model(),
            "logical_cpu_count": logical_cpu_count,
        },
        "python": {
            "version": platform.python_version() or "unavailable",
            "implementation": platform.python_implementation() or "unavailable",
        },
        "cmake": {
            "version": cmake_version,
            "cache_file": str(binary_dir / "CMakeCache.txt"),
        },
        "compiler": {
            "path": compiler_path,
            "version": compiler_version,
            "cmake_compiler_id": cache.get(
                "CMAKE_CXX_COMPILER_ID", "unavailable"
            ),
        },
        "build": {
            "binary_directory": str(binary_dir),
            "type": cache.get("CMAKE_BUILD_TYPE", "unavailable"),
            "requested_binary_directory": str(binary_dir),
            "cmake_cache_build_type": cache.get(
                "CMAKE_BUILD_TYPE", "unavailable"
            ),
            "verification_note": (
                "CMake cache metadata does not prove that the current "
                "binaries were built from the recorded Git commit."
            ),
        },
        "git": {
            "commit_hash": git_hash if git_hash_ok else "unavailable",
            "dirty_working_tree": bool(git_status) if git_status_ok else "unavailable",
            "status_porcelain": git_status if git_status_ok else "unavailable",
            "provenance_note": (
                "A clean working tree does not prove that benchmark "
                "binaries were built from this commit."
            ),
        },
        "configuration": {
            "benchmark_mode": args.mode,
            "packet_count": args.packet_count,
            "payload_sizes": args.payload_sizes,
            "repetitions": args.repetitions,
            "worker_counts": args.workers,
            "queue_capacity": args.queue_capacity,
            "random_seed": args.seed,
            "binary_directory": str(binary_dir),
            "output_parent_directory": str(run_directory.parent),
            "drain_delay_seconds": args.drain_delay,
            "readiness_timeout_seconds": args.readiness_timeout,
            "sender_timeout_seconds": args.sender_timeout,
            "shutdown_timeout_seconds": args.shutdown_timeout,
            "sender_executable": str(sender_path),
            "receiver_executable": str(receiver_path),
            "receiver_arguments": ["--quiet"],
            "single_threaded_receiver_arguments": ["--quiet"],
            "pipeline_receiver_arguments_template": [
                "--pipeline",
                "--quiet",
                "--workers",
                "WORKER_COUNT",
                "--queue-capacity",
                "QUEUE_CAPACITY",
            ],
            "receiver_stdout_line_buffering": "stdbuf -oL -eL",
            "experiments_run_sequentially": True,
            "experiment_matrix": [
                configuration.metadata() for configuration in configurations
            ],
            "planned_trial_count": len(trial_plan),
            "randomization": (
                "randomized complete repetition blocks"
                if args.mode
                in (
                    "scalability",
                    "batching",
                    "io-batching",
                    "memory-reuse",
                    "queue-notification",
                )
                else "payload-major order preserved for backward compatibility"
            ),
        },
        "execution": {
            "planned_order": [trial.metadata() for trial in trial_plan],
            "actual_order": [],
        },
    }
    if args.mode in (
        "batching",
        "io-batching",
        "memory-reuse",
        "queue-notification",
    ):
        environment["configuration"]["batch_sizes"] = args.batch_sizes
        environment["configuration"][
            "pipeline_receiver_arguments_template"
        ].extend(["--batch-size", "BATCH_SIZE"])
    if args.mode in (
        "io-batching",
        "memory-reuse",
        "queue-notification",
    ):
        environment["configuration"]["io_batch_sizes"] = (
            args.io_batch_sizes
        )
        environment["configuration"][
            "pipeline_receiver_arguments_template"
        ].extend(["--io-batch-size", "IO_BATCH_SIZE"])
    if args.mode == "memory-reuse":
        environment["configuration"]["consumer_payload_size"] = (
            args.consumer_payload_size
        )
        environment["configuration"]["reuse_variants"] = {
            "payload_reuse_experiment": [
                ["--quiet"],
                ["--quiet", "--reuse-payload-buffer"],
            ],
            "consumer_reuse_experiment": [
                "pipeline template without a reuse flag",
                "pipeline template plus --reuse-consumer-buffer",
            ],
            "both_flags_enabled_together": False,
        }
    if args.mode == "queue-notification":
        environment["configuration"]["queue_notification_policies"] = list(
            QUEUE_NOTIFICATION_POLICIES
        )
        environment["configuration"][
            "pipeline_receiver_arguments_template"
        ].extend(
            ["--queue-notification", "QUEUE_NOTIFICATION_POLICY"]
        )
        environment["configuration"]["buffer_reuse"] = {
            "payload_buffer_reuse": False,
            "consumer_buffer_reuse": False,
        }
    return environment


def write_environment(path: Path, environment: dict[str, Any]) -> None:
    path.write_text(
        json.dumps(environment, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def format_optional(value: Any) -> str:
    if value is None:
        return "N/A"
    return f"{float(value):.3f}"


def print_final_summary(
    run_directory: Path,
    planned_trials: int,
    raw_records: list[dict[str, Any]],
    summary_rows: list[dict[str, Any]],
) -> None:
    successful = sum(record["status"] == "success" for record in raw_records)
    failed = len(raw_records) - successful

    print("\nBenchmark complete")
    print(f"Results: {run_directory}")
    print(f"Planned trials: {planned_trials}")
    print(f"Completed trials: {len(raw_records)}")
    print(f"Successful trials: {successful}")
    print(f"Failed trials: {failed}")
    for row in summary_rows:
        group = f"mode={row['receiver_mode']}"
        if row["receiver_mode"] == "pipeline":
            group += (
                f", workers={row['worker_count']}, "
                f"queue={row['queue_capacity']}"
            )
            if row.get("batch_size") is not None:
                group += f", batch={row['batch_size']}"
            if row.get("io_batch_size") is not None:
                group += f", io_batch={row['io_batch_size']}"
        if row.get("payload_buffer_reuse") is not None:
            group += f", payload_reuse={row['payload_buffer_reuse']}"
        if row.get("consumer_buffer_reuse") is not None:
            group += f", consumer_reuse={row['consumer_buffer_reuse']}"
        if row.get("queue_notification") is not None:
            group += f", notification={row['queue_notification']}"
        print(
            f"payload={row['payload_size']} bytes, {group}: "
            f"success={row['successful_trials']}/{row['attempted_trials']}, "
            f"mean sender PPS={format_optional(row['mean_sender_pps'])}, "
            f"mean receiver PPS={format_optional(row['mean_receiver_pps'])}, "
            "mean estimated loss="
            f"{format_optional(row['mean_estimated_packet_loss_percent'])}%"
        )


def main() -> int:
    parser = create_argument_parser()
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parents[1]
    (
        binary_dir,
        output_dir,
        sender_path,
        receiver_path,
        stdbuf_path,
    ) = validate_configuration(parser, args, project_root)

    configurations = build_experiment_matrix(args)
    trial_plan = create_trial_plan(args, configurations)
    run_directory = create_unique_run_directory(output_dir)
    environment = collect_environment(
        project_root=project_root,
        binary_dir=binary_dir,
        run_directory=run_directory,
        args=args,
        sender_path=sender_path,
        receiver_path=receiver_path,
        configurations=configurations,
        trial_plan=trial_plan,
    )
    environment_path = run_directory / "environment.json"
    write_environment(environment_path, environment)

    raw_records: list[dict[str, Any]] = []
    worker_records: list[dict[str, Any]] = []
    interrupted = False
    total_trials = len(trial_plan)

    if args.mode == "queue-notification":
        raw_result_fields = QUEUE_NOTIFICATION_RAW_RESULT_FIELDS
        summary_fields = QUEUE_NOTIFICATION_SUMMARY_FIELDS
        worker_result_fields = QUEUE_NOTIFICATION_WORKER_RESULT_FIELDS
    elif args.mode == "memory-reuse":
        raw_result_fields = MEMORY_REUSE_RAW_RESULT_FIELDS
        summary_fields = MEMORY_REUSE_SUMMARY_FIELDS
        worker_result_fields = MEMORY_REUSE_WORKER_RESULT_FIELDS
    elif args.mode == "io-batching":
        raw_result_fields = IO_BATCH_RAW_RESULT_FIELDS
        summary_fields = IO_BATCH_SUMMARY_FIELDS
        worker_result_fields = IO_BATCH_WORKER_RESULT_FIELDS
    elif args.mode == "batching":
        raw_result_fields = BATCH_RAW_RESULT_FIELDS
        summary_fields = BATCH_SUMMARY_FIELDS
        worker_result_fields = BATCH_WORKER_RESULT_FIELDS
    else:
        raw_result_fields = RAW_RESULT_FIELDS
        summary_fields = SUMMARY_FIELDS
        worker_result_fields = WORKER_RESULT_FIELDS

    write_csv(run_directory / "raw_results.csv", raw_result_fields, raw_records)
    if args.mode in (
        "scalability",
        "batching",
        "io-batching",
        "memory-reuse",
        "queue-notification",
    ):
        write_csv(
            run_directory / "worker_results.csv",
            worker_result_fields,
            worker_records,
        )

    print(f"Results directory: {run_directory}")
    print(f"Planned trials: {total_trials}")

    for planned_trial in trial_plan:
        configuration = planned_trial.configuration
        group_description = f"mode={configuration.receiver_mode}"
        if configuration.receiver_mode == "pipeline":
            group_description += (
                f", workers={configuration.worker_count}, "
                f"queue={configuration.queue_capacity}"
            )
            if configuration.batch_size is not None:
                group_description += f", batch={configuration.batch_size}"
            if configuration.io_batch_size is not None:
                group_description += (
                    f", io_batch={configuration.io_batch_size}"
                )
        if configuration.payload_buffer_reuse is not None:
            group_description += (
                f", payload_reuse={configuration.payload_buffer_reuse}"
            )
        if configuration.consumer_buffer_reuse is not None:
            group_description += (
                f", consumer_reuse={configuration.consumer_buffer_reuse}"
            )
        if configuration.queue_notification is not None:
            group_description += (
                f", notification={configuration.queue_notification}"
            )

        print(
            f"[{planned_trial.execution_order}/{total_trials}] "
            f"payload={configuration.payload_size} bytes, "
            f"{group_description}, "
            f"repetition={planned_trial.repetition}/{args.repetitions} ...",
            end=" ",
            flush=True,
        )

        record, trial_worker_records, trial_interrupted = run_trial(
            args=args,
            planned_trial=planned_trial,
            sender_path=sender_path,
            receiver_path=receiver_path,
            stdbuf_path=stdbuf_path,
            run_directory=run_directory,
        )
        raw_records.append(record)
        worker_records.extend(trial_worker_records)
        write_csv(
            run_directory / "raw_results.csv",
            raw_result_fields,
            raw_records,
        )
        if args.mode in (
            "scalability",
            "batching",
            "io-batching",
            "memory-reuse",
            "queue-notification",
        ):
            write_csv(
                run_directory / "worker_results.csv",
                worker_result_fields,
                worker_records,
            )

        environment["execution"]["actual_order"].append(
            {
                **planned_trial.metadata(),
                "status": record["status"],
                "error_description": record["error_description"],
            }
        )
        write_environment(environment_path, environment)

        if record["status"] == "success":
            print(
                "success "
                f"(receiver={record['receiver_processed_packets']}, "
                "estimated loss="
                f"{record['estimated_packet_loss_percent']:.3f}%)"
            )
        else:
            print(f"failed ({record['error_description']})")

        if trial_interrupted:
            interrupted = True
            break

    summary_rows = create_summary(raw_records, configurations, args.mode)
    write_csv(run_directory / "summary.csv", summary_fields, summary_rows)
    successful_trials = sum(
        record["status"] == "success" for record in raw_records
    )
    environment["execution"].update(
        {
            "completed_trial_count": len(raw_records),
            "successful_trial_count": successful_trials,
            "failed_trial_count": len(raw_records) - successful_trials,
            "interrupted": interrupted,
        }
    )
    write_environment(environment_path, environment)
    print_final_summary(
        run_directory,
        total_trials,
        raw_records,
        summary_rows,
    )

    if interrupted:
        return 130
    if successful_trials == 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
