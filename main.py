
import argparse
import json
import sys
import time

from pathlib import Path

import zstandard as zstd

from resource_monitor import MemoryMonitor
from baseline import compress_full_file
from worker_pool import compress_parallel

from memory_manager import (
    DEFAULT_MEMORY_BUDGET,
    chunk_reservation_size
)

from compression_engine import CompressionEngine
from adaptive_controller import AdaptiveController

from compression_core import (
    compress_file,
    decompress_file,
    verify_files,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_LEVEL
)


MIB = 1024 * 1024


MODE_NAMES = {
    "baseline": "Full-File Reference Baseline",
    "sequential": "Sequential Chunk-Based",
    "parallel": "Fixed Multithreaded Compression",
    "budgeted": "Memory-Budgeted Parallel Compression",
    "adaptive": "Resource-Aware Adaptive Compression"
}


def add_compression_options(parser, batch=False):

    parser.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE
    )

    parser.add_argument(
        "--level",
        type=int,
        default=DEFAULT_LEVEL
    )

    parser.add_argument(
        "--mode",
        choices=(
            ["budgeted", "adaptive"]
            if batch else list(MODE_NAMES)
        ),
        default="adaptive" if batch else "sequential"
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=4
    )

    parser.add_argument(
        "--memory-budget",
        type=int,
        default=DEFAULT_MEMORY_BUDGET // MIB,
        help="Managed buffer budget in MiB"
    )

    parser.add_argument(
        "--policy",
        choices=["fcfs", "sjf", "resource-aware"],
        default="resource-aware"
    )

    parser.add_argument(
        "--aging-threshold",
        type=float,
        default=5.0
    )

    parser.add_argument(
        "--max-inflight-per-job",
        type=int,
        default=None,
        help="Maximum outstanding chunks per job (default: workers x 2)"
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        help="Adaptive sampling interval in seconds (default: 1.0, or 0.25 with --auto-tune)"
    )

    parser.add_argument(
        "--cooldown",
        type=float,
        default=None,
        help="Seconds between adjustments (default: 3.0, or 0.75 with --auto-tune)"
    )

    parser.add_argument(
        "--auto-tune",
        action="store_true",
        help="Adaptive mode: search for the best worker count up to --workers"
    )

    parser.add_argument(
        "--high-cpu",
        type=float,
        default=None,
        help="Back off when other programs use this CPU %% (default: 75, or 25 with --auto-tune)"
    )

    parser.add_argument(
        "--initial-workers",
        type=int,
        default=None
    )

    parser.add_argument(
        "--initial-admission",
        type=int,
        default=None,
        help="Initial admission limit in MiB"
    )

    parser.add_argument(
        "--json-report",
        type=Path,
        default=None
    )


def save_report(path, report):

    if path is None:
        return

    with path.open("x", encoding="utf-8") as destination:

        json.dump(
            report,
            destination,
            indent=2,
            default=str
        )

    print(f"JSON report: {path}")


def validate_report_path(path, protected_paths):

    if path is None:
        return

    resolved = path.resolve()

    if any(
        resolved == Path(item).resolve()
        for item in protected_paths
    ):
        raise ValueError(
            "Report path conflicts with an input or output."
        )

    if path.exists():
        raise FileExistsError(
            f"Report already exists: {path}"
        )

    if not path.parent.is_dir():
        raise FileNotFoundError(
            f"Report directory does not exist: {path.parent}"
        )


def run_engine(args, file_pairs):

    engine = CompressionEngine(
        workers=args.workers,
        memory_budget=args.memory_budget * MIB,
        policy=args.policy,
        aging_threshold=args.aging_threshold,
        max_inflight_per_job=args.max_inflight_per_job
    )

    for source, destination in file_pairs:

        engine.submit_job(
            source,
            destination,
            chunk_size=args.chunk_size,
            level=args.level
        )

    if args.initial_workers is not None:

        engine.set_worker_limit(
            args.initial_workers
        )

    if args.initial_admission is not None:

        engine.set_admission_limit(
            args.initial_admission * MIB
        )

    start = time.perf_counter()

    if args.mode == "adaptive":

        tune = args.auto_tune

        high_cpu = args.high_cpu

        if high_cpu is None:
            high_cpu = 25.0 if tune else 75.0

        controller = AdaptiveController(
            engine,
            interval=args.interval or (0.25 if tune else 1.0),
            cooldown=args.cooldown or (0.75 if tune else 3.0),
            high_cpu=high_cpu,
            low_cpu=min(40.0, high_cpu * 0.6),
            auto_tune=tune,
            start_workers=args.initial_workers if tune else None
        )

        result = controller.run()

    else:

        result = engine.run()

    elapsed = time.perf_counter() - start

    jobs = result["jobs"]

    original_size = sum(
        job["file_size"] for job in jobs
    )

    compressed_size = sum(
        job["compressed_size"] for job in jobs
    )

    result.update({
        "original_size": original_size,

        "compressed_size": compressed_size,

        "compression_ratio": (
            original_size / compressed_size
            if compressed_size else 0
        ),

        "storage_reduction": (
            (original_size - compressed_size)
            / original_size * 100
            if original_size else 0
        ),

        "elapsed_time": elapsed,

        "throughput": (
            original_size / MIB / elapsed
            if elapsed > 0 else 0
        ),

        "chunk_count": sum(
            job["chunks_completed"]
            for job in jobs
        ),

        "memory_manager": result["memory"],

        "reservation_size": chunk_reservation_size(
            args.chunk_size
        )
    })

    return result


def print_memory_report(result):

    memory = result["memory_manager"]

    budget = memory["budget_bytes"]
    peak = memory["peak_bytes"]
    used = memory["used_bytes"]

    reservation = result["reservation_size"]

    capacity = min(
        result["max_inflight"],
        budget // reservation
    )

    print("\n" + "-" * 60)
    print("MEMORY MANAGEMENT REPORT")
    print("-" * 60)

    print(
        f"Managed memory budget: "
        f"{budget / MIB:.2f} MiB"
    )

    print(
        f"Reservation per chunk: "
        f"{reservation / MIB:.4f} MiB"
    )

    print(f"Hard-budget chunk capacity: {capacity}")

    print(
        f"Peak reserved memory: "
        f"{peak / MIB:.4f} MiB"
    )

    print(f"Final reserved memory: {used} bytes")

    print(
        f"Peak budget utilization: "
        f"{peak / budget * 100:.2f}%"
    )

    print(
        f"Memory waiting events: "
        f"{memory['wait_count']}"
    )

    print(
        f"Memory waiting time: "
        f"{memory['wait_time']:.6f} seconds"
    )

    print(
        "Memory budget respected: "
        + ("YES" if peak <= budget else "NO")
    )

    print(
        "All reservations released: "
        + ("YES" if used == 0 else "NO")
    )


def print_adaptive_report(result):

    adaptive = result["adaptive"]

    print("\n" + "-" * 60)
    print("ADAPTIVE OPTIMIZATION REPORT")
    print("-" * 60)

    print(f"Maximum workers: {result['workers']}")

    print(
        f"Final active worker limit: "
        f"{result['active_worker_limit']}"
    )

    print(
        f"Final admission limit: "
        f"{result['memory']['admission_limit_bytes'] / MIB:.4f} MiB"
    )

    print(
        f"Resource samples: "
        f"{adaptive['sample_count']}"
    )

    print(
        f"Optimization decisions: "
        f"{adaptive['decision_count']}"
    )

    if not adaptive["decisions"]:

        print("No resource-limit adjustments recorded.")

    for index, decision in enumerate(
        adaptive["decisions"],
        start=1
    ):

        print(f"\nDecision {index}: {decision['reason']}")

        print(
            f"  Workers: "
            f"{decision['old_workers']} -> "
            f"{decision['new_workers']}"
        )

        print(
            f"  Admission: "
            f"{decision['old_admission_bytes'] / MIB:.4f} -> "
            f"{decision['new_admission_bytes'] / MIB:.4f} MiB"
        )

        print(
            f"  Throughput: "
            f"{decision['throughput_mib_per_second'] or 0:.1f} MiB/s"
        )

        print(
            f"  Competing CPU: "
            f"{decision['competing_cpu_percent']:.2f}%"
        )

        print(
            f"  Available RAM: "
            f"{decision['available_ram_bytes'] / MIB:.2f} MiB"
        )


def print_job_report(result):

    jobs = result["jobs"]

    print("\n" + "-" * 60)
    print("JOB SCHEDULING REPORT")
    print("-" * 60)

    print(f"Scheduling policy: {result['policy']}")
    print(f"Total jobs: {len(jobs)}")

    completed = [
        job for job in jobs
        if job["state"] == "COMPLETED"
    ]

    print(f"Completed jobs: {len(completed)}")

    for job in jobs:

        print(f"\nFile: {Path(job['input_path']).name}")

        print(f"  State: {job['state']}")

        print(f"  Progress: {job['progress']:.2f}%")

        print(
            f"  Response time: "
            f"{job['response_time']:.6f} seconds"
        )

        print(
            f"  Waiting time: "
            f"{job['waiting_time']:.6f} seconds"
        )

        print(
            f"  Turnaround time: "
            f"{job['turnaround_time']:.6f} seconds"
        )

        print(f"  Output: {job['output_path']}")

    if completed:

        for field, label in (
            ("response_time", "Response"),
            ("waiting_time", "Waiting"),
            ("turnaround_time", "Turnaround")
        ):

            average = sum(
                job[field] for job in completed
            ) / len(completed)

            print(
                f"\nAverage {label.lower()} time: "
                f"{average:.6f} seconds"
            )


def print_compression_report(args, result, memory_result):

    print("\n" + "=" * 60)
    print("       OPTICOMPRESS - COMPRESSION REPORT")
    print("=" * 60)

    print(f"Mode: {MODE_NAMES[args.mode]}")
    print("Status: Compression successful")

    if "workers" in result:

        print(f"Compression workers: {result['workers']}")

        print(
            f"Maximum outstanding chunks: "
            f"{result['max_inflight']}"
        )

    print(
        f"Original size: "
        f"{result['original_size']:,} bytes"
    )

    print(
        f"Compressed size: "
        f"{result['compressed_size']:,} bytes"
    )

    print(
        f"Compression ratio: "
        f"{result['compression_ratio']:.2f}:1"
    )

    print(
        f"Storage reduction: "
        f"{result['storage_reduction']:.2f}%"
    )

    print(
        f"Execution time: "
        f"{result['elapsed_time']:.6f} seconds"
    )

    print(
        f"Throughput: "
        f"{result['throughput']:.2f} MiB/s"
    )

    print(
        f"Chunks processed: "
        f"{result['chunk_count']}"
    )

    print(
        f"Initial RAM: "
        f"{memory_result['initial_memory_mib']:.2f} MiB"
    )

    print(
        f"Sampled peak RAM: "
        f"{memory_result['peak_memory_mib']:.2f} MiB"
    )

    print(
        f"Additional RAM: "
        f"{memory_result['additional_memory_mib']:.2f} MiB"
    )

    if "memory_manager" in result:

        print_memory_report(result)

    if "jobs" in result:

        print_job_report(result)

    if "adaptive" in result:

        print_adaptive_report(result)

    print("=" * 60)


def execute_compression(args):

    if args.auto_tune and args.mode != "adaptive":

        raise ValueError("--auto-tune requires adaptive mode.")

    if args.command == "batch":

        output_dir = Path(args.output_dir)

        if not output_dir.is_dir():

            raise FileNotFoundError(
                f"Output directory does not exist: {output_dir}"
            )

        file_pairs = [
            (
                Path(source),
                output_dir / (Path(source).name + ".zst")
            )
            for source in args.inputs
        ]

    else:

        file_pairs = [
            (Path(args.input), Path(args.output))
        ]

    validate_report_path(
        args.json_report,
        [
            path
            for pair in file_pairs
            for path in pair
        ]
    )

    use_engine = (
        args.command == "batch"
        or args.mode == "adaptive"
    )

    if not use_engine and (
        args.initial_workers is not None
        or args.initial_admission is not None
    ):

        raise ValueError(
            "Initial resource limits require adaptive or batch mode."
        )

    monitor = MemoryMonitor()
    monitor.start()

    try:

        if use_engine:

            result = run_engine(args, file_pairs)

        elif args.mode == "baseline":

            result = compress_full_file(
                args.input,
                args.output,
                args.chunk_size,
                args.level
            )

        elif args.mode == "sequential":

            result = compress_file(
                args.input,
                args.output,
                args.chunk_size,
                args.level
            )

        elif args.mode == "parallel":

            result = compress_parallel(
                args.input,
                args.output,
                args.chunk_size,
                args.level,
                args.workers
            )

        elif args.mode == "budgeted":

            result = compress_parallel(
                args.input,
                args.output,
                args.chunk_size,
                args.level,
                args.workers,
                memory_budget=args.memory_budget * MIB
            )

    finally:

        memory_result = monitor.stop()

    print_compression_report(
        args,
        result,
        memory_result
    )

    save_report(
        args.json_report,
        {
            "mode": args.mode,
            "command": args.command,
            "configuration": vars(args),
            "result": result,
            "process_memory": memory_result
        }
    )


def main():

    parser = argparse.ArgumentParser(
        description=(
            "OptiCompress - "
            "Resource-Aware Adaptive Compression System"
        )
    )

    subparsers = parser.add_subparsers(
        dest="command",
        required=True
    )

    compress_parser = subparsers.add_parser(
        "compress",
        help="Compress a single file"
    )

    compress_parser.add_argument("input")
    compress_parser.add_argument("output")

    add_compression_options(compress_parser)

    batch_parser = subparsers.add_parser(
        "batch",
        help="Compress multiple scheduled files"
    )

    batch_parser.add_argument(
        "inputs",
        nargs="+"
    )

    batch_parser.add_argument(
        "--output-dir",
        required=True
    )

    add_compression_options(
        batch_parser,
        batch=True
    )

    decompress_parser = subparsers.add_parser(
        "decompress",
        help="Decompress a file"
    )

    decompress_parser.add_argument("input")
    decompress_parser.add_argument("output")

    verify_parser = subparsers.add_parser(
        "verify",
        help="Verify integrity using SHA-256"
    )

    verify_parser.add_argument("original")
    verify_parser.add_argument("restored")

    args = parser.parse_args()

    try:

        if args.command in ("compress", "batch"):

            execute_compression(args)

        elif args.command == "decompress":

            elapsed = decompress_file(
                args.input,
                args.output
            )

            print("\nDecompression successful.")

            print(
                f"Execution time: {elapsed:.6f} seconds"
            )

            print(f"Restored file: {args.output}")

        elif args.command == "verify":

            if verify_files(
                args.original,
                args.restored
            ):

                print("\nIntegrity verification: PASSED")
                print("SHA-256 hashes match.")
                print("The restored file matches the original.")

            else:

                print("\nIntegrity verification: FAILED")
                print("The files do not match.")

                return 1

    except (
        OSError,
        ValueError,
        RuntimeError,
        zstd.ZstdError
    ) as error:

        print(
            f"\nError: {error}",
            file=sys.stderr
        )

        return 1

    except KeyboardInterrupt:

        print(
            "\nOperation cancelled by user.",
            file=sys.stderr
        )

        return 130

    return 0


if __name__ == "__main__":

    sys.exit(main())
