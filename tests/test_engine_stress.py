import hashlib
import json
import random
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest
import zstandard as zstd


MIB = 1024 * 1024
KIB = 1024

PROJECT_ROOT = Path(__file__).resolve().parents[1]

WORKLOAD_TIMEOUT = 60
REPETITIONS = 3


# ==================================================
# STRESS TEST CONFIGURATIONS
# ==================================================

SCENARIOS = [
    {
        "name": "single-worker",
        "workers": 1,
        "jobs": 3,
        "budget_mib": 8,
        "chunk_sizes": [MIB],
        "policy": "resource-aware"
    },
    {
        "name": "two-workers",
        "workers": 2,
        "jobs": 5,
        "budget_mib": 8,
        "chunk_sizes": [MIB],
        "policy": "resource-aware"
    },
    {
        "name": "standard-parallel",
        "workers": 4,
        "jobs": 6,
        "budget_mib": 16,
        "chunk_sizes": [MIB],
        "policy": "resource-aware"
    },
    {
        "name": "high-concurrency",
        "workers": 8,
        "jobs": 10,
        "budget_mib": 32,
        "chunk_sizes": [MIB],
        "policy": "resource-aware"
    },
    {
        "name": "severe-memory-constraint",
        "workers": 8,
        "jobs": 6,
        "budget_mib": 3,
        "chunk_sizes": [MIB],
        "policy": "resource-aware"
    },
    {
        "name": "mixed-chunk-sizes",
        "workers": 4,
        "jobs": 6,
        "budget_mib": 8,
        "chunk_sizes": [
            256 * KIB,
            512 * KIB,
            MIB
        ],
        "policy": "resource-aware"
    },
    {
        "name": "fcfs-workload",
        "workers": 4,
        "jobs": 6,
        "budget_mib": 8,
        "chunk_sizes": [MIB],
        "policy": "fcfs"
    },
    {
        "name": "sjf-workload",
        "workers": 4,
        "jobs": 6,
        "budget_mib": 8,
        "chunk_sizes": [MIB],
        "policy": "sjf"
    },
    {
        "name": "repeated-resource-aware",
        "workers": 8,
        "jobs": 10,
        "budget_mib": 16,
        "chunk_sizes": [
            256 * KIB,
            512 * KIB,
            MIB
        ],
        "policy": "resource-aware"
    }
]


# ==================================================
# SHA-256 INTEGRITY UTILITIES
# ==================================================

def hash_file(path):

    digest = hashlib.sha256()

    with path.open("rb") as source:

        while True:

            block = source.read(MIB)

            if not block:
                break

            digest.update(block)

    return digest.hexdigest()


def hash_decompressed_file(path):

    digest = hashlib.sha256()
    restored_size = 0

    with path.open("rb") as source:

        decompressor = zstd.ZstdDecompressor()

        with decompressor.stream_reader(
            source,
            read_across_frames=True
        ) as reader:

            while True:

                block = reader.read(MIB)

                if not block:
                    break

                digest.update(block)
                restored_size += len(block)

    return digest.hexdigest(), restored_size


# ==================================================
# CONTROLLED TEST FILE GENERATION
# ==================================================

def generate_file(path, size, content_type, seed):

    rng = random.Random(seed)

    remaining = size
    block_index = 0

    pattern = (
        b"OptiCompress resource-aware "
        b"parallel compression stress test.\n"
    )

    with path.open("wb") as destination:

        while remaining > 0:

            amount = min(remaining, 256 * KIB)

            if content_type == "repetitive":

                data = (
                    pattern
                    * (amount // len(pattern) + 1)
                )[:amount]

            elif content_type == "random":

                data = rng.randbytes(amount)

            elif content_type == "mixed":

                if block_index % 2 == 0:

                    data = (
                        pattern
                        * (amount // len(pattern) + 1)
                    )[:amount]

                else:

                    data = rng.randbytes(amount)

            else:

                raise ValueError(
                    "Unknown content type."
                )

            destination.write(data)

            remaining -= amount
            block_index += 1


# ==================================================
# CHILD PROCESS WORKLOAD
# ==================================================

def execute_workload(config, repetition, directory):

    # Import the actual production engine.
    sys.path.insert(0, str(PROJECT_ROOT))

    from compression_engine import CompressionEngine

    directory = Path(directory)

    budget = config["budget_mib"] * MIB

    engine = CompressionEngine(
        workers=config["workers"],
        memory_budget=budget,
        policy=config["policy"],
        aging_threshold=5.0,
        max_inflight_per_job=2,
        shutdown_timeout=5.0
    )

    records = []

    content_types = [
        "repetitive",
        "random",
        "mixed"
    ]

    total_input_bytes = 0

    # ----------------------------------------------
    # Generate and submit multiple compression jobs.
    # ----------------------------------------------

    for index in range(config["jobs"]):

        content_type = content_types[
            index % len(content_types)
        ]

        chunk_size = config["chunk_sizes"][
            index % len(config["chunk_sizes"])
        ]

        # Approximately 2-11 MiB per file.
        # Extra bytes exercise partial final chunks.
        size = (
            (2 + index) * MIB
            + 137 * (index + 1)
        )

        source = directory / (
            f"input_{index}_{content_type}.bin"
        )

        output = directory / (
            f"output_{index}.zst"
        )

        generate_file(
            source,
            size,
            content_type,
            seed=1000 * repetition + index
        )

        original_hash = hash_file(source)

        job_id = engine.submit_job(
            source,
            output,
            chunk_size=chunk_size,
            level=3
        )

        records.append({
            "job_id": job_id,
            "source": source,
            "output": output,
            "size": size,
            "original_hash": original_hash
        })

        total_input_bytes += size

    # ----------------------------------------------
    # Execute the complete compression engine.
    # ----------------------------------------------

    started = time.perf_counter()

    result = engine.run()

    elapsed = time.perf_counter() - started

    # ----------------------------------------------
    # Verify engine-level results.
    # ----------------------------------------------

    assert len(result["jobs"]) == config["jobs"]

    assert result["workers"] == config["workers"]
    assert result["policy"] == config["policy"]

    memory = result["memory"]

    assert memory["budget_bytes"] == budget

    assert 0 < memory["peak_bytes"] <= budget

    assert memory["used_bytes"] == 0

    assert memory["available_bytes"] == budget

    assert result["task_queue_size"] == 0
    assert result["result_queue_size"] == 0

    assert not result["shutdown_incomplete"]
    assert not result["cleanup_errors"]

    # ----------------------------------------------
    # Verify all engine threads terminated.
    # ----------------------------------------------

    remaining_threads = [
        thread.name
        for thread in engine._pipeline_threads()
        if thread.is_alive()
    ]

    assert not remaining_threads, (
        f"Live engine threads: {remaining_threads}"
    )

    jobs = {
        job["job_id"]: job
        for job in result["jobs"]
    }

    total_compressed_bytes = 0
    total_chunks = 0
    verified_files = 0

    # ----------------------------------------------
    # Verify every individual job and output file.
    # ----------------------------------------------

    for record in records:

        job = jobs[record["job_id"]]

        assert job["state"] == "COMPLETED"

        assert job["error_message"] is None

        assert job["progress"] == 100.0

        assert job["remaining_chunks"] == 0
        assert job["remaining_bytes"] == 0
        assert job["inflight_chunks"] == 0

        assert (
            job["chunks_completed"]
            == job["total_chunks"]
        )

        assert (
            job["chunks_dispatched"]
            == job["total_chunks"]
        )

        assert (
            job["bytes_processed"]
            == record["size"]
        )

        assert record["source"].exists()
        assert record["output"].exists()

        # Original file must remain unchanged.
        assert (
            hash_file(record["source"])
            == record["original_hash"]
        )

        # Decompress and verify without creating
        # another permanent restored file.
        restored_hash, restored_size = (
            hash_decompressed_file(
                record["output"]
            )
        )

        assert (
            restored_hash
            == record["original_hash"]
        )

        assert restored_size == record["size"]

        compressed_size = (
            record["output"].stat().st_size
        )

        assert (
            compressed_size
            == job["compressed_size"]
        )

        total_compressed_bytes += compressed_size

        total_chunks += job["total_chunks"]

        verified_files += 1

    # ----------------------------------------------
    # Return measured results.
    # ----------------------------------------------

    summary = {
        "scenario": config["name"],
        "repetition": repetition,
        "policy": config["policy"],
        "workers": config["workers"],
        "jobs": config["jobs"],
        "chunks": total_chunks,
        "input_bytes": total_input_bytes,
        "compressed_bytes": total_compressed_bytes,
        "elapsed_seconds": elapsed,
        "throughput_mib_s": (
            total_input_bytes / MIB / elapsed
        ),
        "budget_bytes": budget,
        "peak_reserved_bytes": memory["peak_bytes"],
        "final_reserved_bytes": memory["used_bytes"],
        "remaining_tasks": result["task_queue_size"],
        "remaining_results": result["result_queue_size"],
        "remaining_threads": remaining_threads,
        "verified_files": verified_files,
        "integrity": "PASSED",
        "status": "PASSED"
    }

    print(json.dumps(summary), flush=True)


# ==================================================
# PARENT PROCESS: EXTERNAL TIMEOUT PROTECTION
# ==================================================

def run_isolated_workload(config, repetition):

    with tempfile.TemporaryDirectory(
        prefix="opticompress_stress_"
    ) as directory:

        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--stress-child",
            json.dumps(config),
            str(repetition),
            directory
        ]

        try:

            process = subprocess.run(
                command,
                cwd=str(PROJECT_ROOT),
                capture_output=True,
                text=True,
                timeout=WORKLOAD_TIMEOUT
            )

        except subprocess.TimeoutExpired:

            pytest.fail(
                f"Workload '{config['name']}' "
                f"exceeded {WORKLOAD_TIMEOUT} seconds. "
                "Possible deadlock, hang or "
                "unexpectedly slow execution."
            )

        assert process.returncode == 0, (
            f"Stress workload failed.\n"
            f"Scenario: {config['name']}\n"
            f"Repetition: {repetition}\n"
            f"STDOUT:\n{process.stdout}\n"
            f"STDERR:\n{process.stderr}"
        )

        lines = process.stdout.strip().splitlines()

        assert lines, "Child returned no results."

        summary = json.loads(lines[-1])

        assert summary["status"] == "PASSED"

        return summary


# ==================================================
# PARAMETERIZED PYTEST STRESS TESTS
# ==================================================

@pytest.mark.parametrize(
    "config",
    SCENARIOS,
    ids=[item["name"] for item in SCENARIOS]
)
@pytest.mark.parametrize(
    "repetition",
    range(1, REPETITIONS + 1)
)
def test_engine_stress(config, repetition):

    summary = run_isolated_workload(
        config,
        repetition
    )

    print("\n--- ENGINE STRESS TEST ---")

    print("Scenario:", summary["scenario"])
    print("Repetition:", summary["repetition"])
    print("Scheduling policy:", summary["policy"])
    print("Workers:", summary["workers"])
    print("Completed jobs:", summary["jobs"])
    print("Completed chunks:", summary["chunks"])

    print(
        "Input size (MiB):",
        round(summary["input_bytes"] / MIB, 3)
    )

    print(
        "Compressed size (MiB):",
        round(summary["compressed_bytes"] / MIB, 3)
    )

    print(
        "Execution time (seconds):",
        round(summary["elapsed_seconds"], 6)
    )

    print(
        "Throughput (MiB/s):",
        round(summary["throughput_mib_s"], 3)
    )

    print(
        "Memory budget (MiB):",
        round(summary["budget_bytes"] / MIB, 3)
    )

    print(
        "Peak reserved memory (MiB):",
        round(
            summary["peak_reserved_bytes"] / MIB,
            3
        )
    )

    print(
        "Final reserved memory:",
        summary["final_reserved_bytes"]
    )

    print(
        "Remaining tasks:",
        summary["remaining_tasks"]
    )

    print(
        "Remaining results:",
        summary["remaining_results"]
    )

    print(
        "Remaining engine threads:",
        summary["remaining_threads"]
    )

    print(
        "Verified files:",
        summary["verified_files"]
    )

    print("Memory budget compliance: PASSED")
    print("Original input preservation: PASSED")
    print("SHA-256 integrity: PASSED")
    print("External timeout check: PASSED")
    print("Resource cleanup: PASSED")
    print("Engine stress test: PASSED")


# ==================================================
# CHILD PROCESS ENTRY POINT
# ==================================================

if __name__ == "__main__":

    if (
        len(sys.argv) == 5
        and sys.argv[1] == "--stress-child"
    ):

        execute_workload(
            json.loads(sys.argv[2]),
            int(sys.argv[3]),
            sys.argv[4]
        )

    else:

        raise SystemExit(
            "Run this file using pytest."
        )