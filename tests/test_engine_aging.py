import threading
import time
from unittest.mock import patch

import pytest
import zstandard as zstd

from compression_engine import CompressionEngine
from memory_manager import chunk_reservation_size


CHUNK_SIZE = 1024 * 1024
AGING_THRESHOLD = 0.1


@pytest.mark.parametrize(
    "policy, expected_selection",
    [
        ("sjf", "Small"),
        ("resource-aware", "Large")
    ]
)
def test_aging_priority(
    tmp_path,
    policy,
    expected_selection
):

    reservation = chunk_reservation_size(
        CHUNK_SIZE
    )

    blocker_input = tmp_path / "blocker.txt"
    large_input = tmp_path / "large.txt"
    small_input = tmp_path / "small.txt"

    blocker_output = tmp_path / "blocker.zst"
    large_output = tmp_path / "large.zst"
    small_output = tmp_path / "small.zst"

    blocker_data = b"B" * CHUNK_SIZE
    large_data = b"L" * (16 * CHUNK_SIZE)
    small_data = b"S" * CHUNK_SIZE

    blocker_input.write_bytes(blocker_data)
    large_input.write_bytes(large_data)
    small_input.write_bytes(small_data)

    # Only one outstanding chunk is permitted.
    # This creates controlled resource contention.
    engine = CompressionEngine(
        workers=2,
        memory_budget=reservation,
        policy=policy,
        aging_threshold=AGING_THRESHOLD,
        max_inflight_per_job=2
    )

    blocker_started = threading.Event()
    release_blocker = threading.Event()

    real_compressor = zstd.ZstdCompressor

    class ControlledCompressor:

        def __init__(self, *args, **kwargs):

            self.compressor = real_compressor(
                *args,
                **kwargs
            )

        def compress(self, data):

            if data[:1] == b"B":

                blocker_started.set()

                if not release_blocker.wait(
                    timeout=5
                ):
                    raise RuntimeError(
                        "Aging test timed out."
                    )

            return self.compressor.compress(data)

    blocker_id = engine.submit_job(
        blocker_input,
        blocker_output,
        chunk_size=CHUNK_SIZE
    )

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        ControlledCompressor
    ):

        engine.start()

        try:

            assert blocker_started.wait(
                timeout=5
            ), "Blocking job did not start."

            # Submit the large job while the only
            # available reservation is occupied.
            large_id = engine.submit_job(
                large_input,
                large_output,
                chunk_size=CHUNK_SIZE
            )

            # Allow the large job to age.
            time.sleep(
                AGING_THRESHOLD + 0.15
            )

            # Introduce a new smaller job.
            small_id = engine.submit_job(
                small_input,
                small_output,
                chunk_size=CHUNK_SIZE
            )

            before_release = {
                job["job_id"]: job
                for job in engine.snapshot()["jobs"]
            }

            assert before_release[
                large_id
            ]["state"] == "READY"

            assert before_release[
                small_id
            ]["state"] == "READY"

            assert before_release[
                large_id
            ]["start_time"] is None

            assert before_release[
                small_id
            ]["start_time"] is None

            # Release the occupied reservation.
            release_blocker.set()

            result = engine.wait()

        except BaseException:

            release_blocker.set()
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

    blocker_job = jobs[blocker_id]
    large_job = jobs[large_id]
    small_job = jobs[small_id]

    # Determine which waiting job was selected first.
    if (
        large_job["start_time"]
        < small_job["start_time"]
    ):
        actual_selection = "Large"

    else:
        actual_selection = "Small"

    assert actual_selection == expected_selection

    assert (
        small_job["arrival_time"]
        - large_job["arrival_time"]
        >= AGING_THRESHOLD
    )

    # Confirm all jobs completed.
    for job in jobs.values():

        assert job["state"] == "COMPLETED"
        assert job["progress"] == 100.0
        assert job["error_message"] is None

    assert blocker_job["chunks_completed"] == 1
    assert large_job["chunks_completed"] == 16
    assert small_job["chunks_completed"] == 1

    # Verify memory management.
    assert result["memory"]["used_bytes"] == 0

    assert result["memory"]["peak_bytes"] <= (
        reservation
    )

    assert result["task_queue_size"] == 0
    assert result["result_queue_size"] == 0

    # Verify exact decompressed content.
    for output_path, original_data in [
        (blocker_output, blocker_data),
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

    print("\n--- AGING TEST RESULTS ---")

    print("Policy:", policy)
    print("Aging threshold:", AGING_THRESHOLD)

    print(
        "Large job response time:",
        large_job["response_time"]
    )

    print(
        "Small job response time:",
        small_job["response_time"]
    )

    print(
        "Large job waiting time:",
        large_job["waiting_time"]
    )

    print(
        "Small job waiting time:",
        small_job["waiting_time"]
    )

    print(
        "Expected first selection:",
        expected_selection
    )

    print(
        "Actual first selection:",
        actual_selection
    )

    print(
        "Large job state:",
        large_job["state"]
    )

    print(
        "Small job state:",
        small_job["state"]
    )

    print(
        "Peak reserved memory:",
        result["memory"]["peak_bytes"]
    )

    print(
        "Final reserved memory:",
        result["memory"]["used_bytes"]
    )

    print("All data integrity checks: PASSED")
    print("Aging priority test: PASSED")