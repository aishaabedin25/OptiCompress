import hashlib
import threading
from unittest.mock import patch

import zstandard as zstd

from compression_engine import CompressionEngine
from memory_manager import chunk_reservation_size


def test_dynamic_job_arrival(tmp_path):

    chunk_size = 1024 * 1024
    reservation = chunk_reservation_size(chunk_size)

    large_input = tmp_path / "dynamic_large.txt"
    small_input = tmp_path / "dynamic_small.txt"

    large_output = tmp_path / "dynamic_large.zst"
    small_output = tmp_path / "dynamic_small.zst"

    large_data = b"L" * (16 * chunk_size)
    small_data = b"S" * (2 * chunk_size)

    large_input.write_bytes(large_data)
    small_input.write_bytes(small_data)

    engine = CompressionEngine(
        workers=2,
        memory_budget=4 * reservation,
        policy="resource-aware",
        max_inflight_per_job=2
    )

    large_job_started = threading.Event()
    allow_compression = threading.Event()

    real_compressor = zstd.ZstdCompressor

    class ControlledCompressor:

        def __init__(self, *args, **kwargs):

            self.compressor = real_compressor(
                *args,
                **kwargs
            )

        def compress(self, data):

            if data[:1] == b"L":

                large_job_started.set()

                if not allow_compression.wait(
                    timeout=5
                ):
                    raise RuntimeError(
                        "Dynamic arrival test timed out."
                    )

            return self.compressor.compress(data)

    large_job_id = engine.submit_job(
        large_input,
        large_output,
        chunk_size=chunk_size
    )

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        ControlledCompressor
    ):

        engine.start()

        try:

            assert large_job_started.wait(
                timeout=5
            ), "Large job did not start."

            before_arrival = {
                job["job_id"]: job
                for job in engine.snapshot()["jobs"]
            }

            assert before_arrival[
                large_job_id
            ]["start_time"] is not None

            assert before_arrival[
                large_job_id
            ]["completion_time"] is None

            # Submit a new job while the engine is active.
            small_job_id = engine.submit_job(
                small_input,
                small_output,
                chunk_size=chunk_size
            )

            allow_compression.set()

            result = engine.wait()

        except BaseException:

            allow_compression.set()
            engine.cancel()

            try:
                engine.wait()
            except Exception:
                pass

            raise

    jobs = {
        job["job_id"]: job
        for job in result["jobs"]
    }

    large_job = jobs[large_job_id]
    small_job = jobs[small_job_id]

    # Verify that the small job arrived during
    # the large job's execution.
    assert (
        large_job["start_time"]
        < small_job["arrival_time"]
        < large_job["completion_time"]
    )

    # Verify both jobs completed.
    assert large_job["state"] == "COMPLETED"
    assert small_job["state"] == "COMPLETED"

    assert large_job["chunks_completed"] == 16
    assert small_job["chunks_completed"] == 2

    assert large_job["progress"] == 100.0
    assert small_job["progress"] == 100.0

    # Verify memory management.
    assert result["memory"]["used_bytes"] == 0

    assert result["memory"]["peak_bytes"] <= (
        4 * reservation
    )

    assert result["task_queue_size"] == 0
    assert result["result_queue_size"] == 0

    # Verify lossless decompression.
    for output_path, original_data in [
        (large_output, large_data),
        (small_output, small_data)
    ]:

        with output_path.open("rb") as source:

            decompressor = zstd.ZstdDecompressor()

            with decompressor.stream_reader(
                source
            ) as reader:

                restored_data = reader.read()

        assert restored_data == original_data

        assert hashlib.sha256(
            restored_data
        ).hexdigest() == hashlib.sha256(
            original_data
        ).hexdigest()

    print("\n--- DYNAMIC ARRIVAL TEST RESULTS ---")

    print("Large job start:", large_job["start_time"])
    print("Small job arrival:", small_job["arrival_time"])
    print("Small job start:", small_job["start_time"])
    print("Small job completion:", small_job["completion_time"])
    print("Large job completion:", large_job["completion_time"])

    print("Large job state:", large_job["state"])
    print("Small job state:", small_job["state"])

    print(
        "Small job response time:",
        small_job["response_time"]
    )

    print(
        "Small job completed first:",
        small_job["completion_time"]
        < large_job["completion_time"]
    )

    print(
        "Memory budget:",
        result["memory"]["budget_bytes"]
    )

    print(
        "Peak reserved memory:",
        result["memory"]["peak_bytes"]
    )

    print(
        "Final reserved memory:",
        result["memory"]["used_bytes"]
    )

    print("Both SHA-256 integrity checks: PASSED")
    print("Dynamic job arrival test: PASSED")