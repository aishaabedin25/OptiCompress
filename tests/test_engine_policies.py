import hashlib
import statistics
import time

import zstandard as zstd

from compression_engine import CompressionEngine


CHUNK_SIZE = 1024 * 1024
MEMORY_BUDGET = 8 * 1024 * 1024
WORKERS = 4
REPEATS = 3

POLICIES = (
    "fcfs",
    "sjf",
    "resource-aware"
)


def calculate_hash(path):

    digest = hashlib.sha256()

    with path.open("rb") as source:

        while True:

            data = source.read(CHUNK_SIZE)

            if not data:
                break

            digest.update(data)

    return digest.hexdigest()


def calculate_restored_hash(path):

    digest = hashlib.sha256()

    with path.open("rb") as source:

        decompressor = zstd.ZstdDecompressor()

        with decompressor.stream_reader(
            source
        ) as reader:

            while True:

                data = reader.read(CHUNK_SIZE)

                if not data:
                    break

                digest.update(data)

    return digest.hexdigest()


def create_input_file(path, size_mib, marker):

    block = marker * CHUNK_SIZE

    with path.open("wb") as destination:

        for _ in range(size_mib):
            destination.write(block)


def test_engine_scheduling_policies(tmp_path):

    workloads = [
        ("Large", 32, b"L"),
        ("Medium", 12, b"M"),
        ("Small", 4, b"S")
    ]

    input_files = {}
    original_hashes = {}

    for name, size_mib, marker in workloads:

        path = tmp_path / f"{name}.txt"

        create_input_file(
            path,
            size_mib,
            marker
        )

        input_files[name] = path

        original_hashes[name] = calculate_hash(
            path
        )

    all_results = {
        policy: []
        for policy in POLICIES
    }

    for repeat in range(REPEATS):

        # Rotate policy order between repetitions.
        ordered_policies = (
            POLICIES[repeat:]
            + POLICIES[:repeat]
        )

        for policy in ordered_policies:

            engine = CompressionEngine(
                workers=WORKERS,
                memory_budget=MEMORY_BUDGET,
                policy=policy,
                aging_threshold=5.0,
                max_inflight_per_job=2
            )

            job_names = {}
            output_files = {}

            for name, size_mib, marker in workloads:

                output_path = tmp_path / (
                    f"{policy}_{repeat}_{name}.zst"
                )

                job_id = engine.submit_job(
                    input_files[name],
                    output_path,
                    chunk_size=CHUNK_SIZE,
                    level=3
                )

                job_names[job_id] = name
                output_files[name] = output_path

            start = time.perf_counter()

            result = engine.run()

            elapsed = time.perf_counter() - start

            jobs = result["jobs"]

            assert len(jobs) == 3

            for job in jobs:

                name = job_names[job["job_id"]]

                assert job["state"] == "COMPLETED"
                assert job["progress"] == 100.0

                assert job["chunks_completed"] == (
                    job["total_chunks"]
                )

                assert job["error_message"] is None

                restored_hash = (
                    calculate_restored_hash(
                        output_files[name]
                    )
                )

                assert restored_hash == (
                    original_hashes[name]
                )

            assert result["memory"]["used_bytes"] == 0

            assert result["memory"]["peak_bytes"] <= (
                MEMORY_BUDGET
            )

            assert result["task_queue_size"] == 0
            assert result["result_queue_size"] == 0

            start_order = [
                job_names[job["job_id"]]
                for job in sorted(
                    jobs,
                    key=lambda job: job["start_time"]
                )
            ]

            completion_order = [
                job_names[job["job_id"]]
                for job in sorted(
                    jobs,
                    key=lambda job: job["completion_time"]
                )
            ]

            # Validate the initial scheduling decision.
            if policy == "fcfs":

                assert start_order[0] == "Large"

            elif policy in (
                "sjf",
                "resource-aware"
            ):

                assert start_order[0] == "Small"

            average_response = statistics.mean(
                job["response_time"]
                for job in jobs
            )

            average_waiting = statistics.mean(
                job["waiting_time"]
                for job in jobs
            )

            average_turnaround = statistics.mean(
                job["turnaround_time"]
                for job in jobs
            )

            batch_turnaround = (
                max(
                    job["completion_time"]
                    for job in jobs
                )
                - min(
                    job["arrival_time"]
                    for job in jobs
                )
            )

            total_input = sum(
                job["file_size"]
                for job in jobs
            )

            total_compressed = sum(
                job["compressed_size"]
                for job in jobs
            )

            throughput = (
                total_input / (1024 * 1024)
            ) / elapsed

            metrics = {
                "response": average_response,
                "waiting": average_waiting,
                "turnaround": average_turnaround,
                "batch": batch_turnaround,
                "elapsed": elapsed,
                "throughput": throughput,
                "peak_memory": result["memory"][
                    "peak_bytes"
                ],
                "compressed_size": total_compressed
            }

            all_results[policy].append(metrics)

            print(
                f"\n--- {policy.upper()} "
                f"| RUN {repeat + 1} ---"
            )

            print("Start order:", start_order)

            print(
                "Completion order:",
                completion_order
            )

            print(
                f"Average response: "
                f"{average_response * 1000:.3f} ms"
            )

            print(
                f"Average waiting: "
                f"{average_waiting * 1000:.3f} ms"
            )

            print(
                f"Average turnaround: "
                f"{average_turnaround * 1000:.3f} ms"
            )

            print(
                f"Batch turnaround: "
                f"{batch_turnaround * 1000:.3f} ms"
            )

            print(
                f"Engine execution: "
                f"{elapsed * 1000:.3f} ms"
            )

            print(
                f"Throughput: "
                f"{throughput:.2f} MiB/s"
            )

            print(
                "Peak reserved memory:",
                metrics["peak_memory"]
            )

            print(
                "Total compressed size:",
                total_compressed
            )

            print("All integrity checks: PASSED")

    print("\n" + "=" * 75)
    print("MEDIAN SCHEDULING COMPARISON")
    print("=" * 75)

    print(
        f"{'Metric':<30}"
        f"{'FCFS':>13}"
        f"{'SJF':>13}"
        f"{'Resource-aware':>19}"
    )

    metrics_to_display = [
        ("Average response (ms)", "response", 1000),
        ("Average waiting (ms)", "waiting", 1000),
        ("Average turnaround (ms)", "turnaround", 1000),
        ("Batch turnaround (ms)", "batch", 1000),
        ("Engine execution (ms)", "elapsed", 1000),
        ("Throughput (MiB/s)", "throughput", 1),
        (
            "Peak reserved memory (MiB)",
            "peak_memory",
            1 / (1024 * 1024)
        ),
        ("Compressed size (bytes)", "compressed_size", 1)
    ]

    for label, key, multiplier in metrics_to_display:

        values = []

        for policy in POLICIES:

            median_value = statistics.median(
                run[key]
                for run in all_results[policy]
            )

            values.append(
                median_value * multiplier
            )

        print(
            f"{label:<30}"
            f"{values[0]:>13.3f}"
            f"{values[1]:>13.3f}"
            f"{values[2]:>19.3f}"
        )

    print("=" * 75)

    print("Policies tested: 3")
    print("Repetitions per policy: 3")
    print("Total engine runs: 9")
    print("Total completed jobs: 27")
    print("All SHA-256 checks: PASSED")
    print("Scheduling policy comparison: PASSED")