import threading
from unittest.mock import patch

import pytest
import zstandard as zstd

from compression_engine import CompressionEngine
from memory_manager import chunk_reservation_size
from output_writer import OrderedOutputWriter


CHUNK_SIZE = 1024 * 1024

RESERVATION = chunk_reservation_size(
    CHUNK_SIZE
)


def create_file(path, marker, chunks):

    with path.open("wb") as destination:

        for _ in range(chunks):

            destination.write(
                marker * CHUNK_SIZE
            )


def get_job(engine, job_id):

    jobs = engine.snapshot()["jobs"]

    return next(
        job for job in jobs
        if job["job_id"] == job_id
    )


def assert_clean_shutdown(engine):

    result = engine.snapshot()

    # All managed reservations must be released.
    assert result["memory"]["used_bytes"] == 0

    assert result["memory"]["available_bytes"] == (
        result["memory"]["budget_bytes"]
    )

    assert result["memory"]["peak_bytes"] <= (
        result["memory"]["budget_bytes"]
    )

    # No remaining queued work.
    assert result["task_queue_size"] == 0
    assert result["result_queue_size"] == 0

    # No remaining writer buffers.
    assert not engine._outputs
    assert not engine._pending_metadata

    # All engine threads must terminate.
    threads = [
        engine.producer_thread,
        *engine.worker_threads,
        engine.writer_thread
    ]

    alive_threads = [
        thread.name
        for thread in threads
        if thread is not None
        and thread.is_alive()
    ]

    assert not alive_threads

    # Every job must have reached a terminal state.
    for job in result["jobs"]:

        assert job["state"] in (
            "COMPLETED",
            "FAILED",
            "CANCELLED"
        )

    print(
        "Peak reserved memory:",
        result["memory"]["peak_bytes"]
    )

    print(
        "Final reserved memory:",
        result["memory"]["used_bytes"]
    )

    print(
        "Remaining task queue:",
        result["task_queue_size"]
    )

    print(
        "Remaining result queue:",
        result["result_queue_size"]
    )

    print("Remaining engine threads:", alive_threads)

    print("Resource cleanup: PASSED")


# ==================================================
# TEST 1: WORKER COMPRESSION FAILURE
# ==================================================

def test_worker_failure_cleanup(tmp_path):

    input_path = tmp_path / "worker_failure.txt"
    output_path = tmp_path / "worker_failure.zst"

    create_file(input_path, b"A", 8)

    engine = CompressionEngine(
        workers=4,
        memory_budget=4 * RESERVATION
    )

    job_id = engine.submit_job(
        input_path,
        output_path
    )

    class FailingCompressor:

        def __init__(self, *args, **kwargs):
            pass

        def compress(self, data):

            raise RuntimeError(
                "Injected worker failure"
            )

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        FailingCompressor
    ):

        with pytest.raises(
            RuntimeError,
            match="Injected worker failure"
        ):

            engine.run()

    job = get_job(engine, job_id)

    assert job["state"] == "FAILED"

    assert "Injected worker failure" in (
        job["error_message"]
    )

    assert not output_path.exists()

    assert input_path.exists()

    print("\n--- WORKER FAILURE TEST ---")

    print("Job state:", job["state"])
    print("Recorded error:", job["error_message"])
    print("Incomplete output removed: PASSED")
    print("Original input preserved: PASSED")

    assert_clean_shutdown(engine)


# ==================================================
# TESTS 2 AND 3: ACTIVE CANCELLATION
# ==================================================

@pytest.mark.parametrize(
    "reservation_count",
    [1, 4],
    ids=[
        "full-memory-budget",
        "active-compression"
    ]
)
def test_cancellation_cleanup(
    tmp_path,
    reservation_count
):

    input_path = tmp_path / "cancel_input.txt"
    output_path = tmp_path / "cancel_output.zst"

    # First chunk can complete normally.
    # Later chunks are deliberately blocked.
    with input_path.open("wb") as destination:

        destination.write(
            b"A" * CHUNK_SIZE
        )

        for _ in range(7):

            destination.write(
                b"B" * CHUNK_SIZE
            )

    engine = CompressionEngine(
        workers=4,
        memory_budget=(
            reservation_count * RESERVATION
        ),
        max_inflight_per_job=1
    )

    blocked_worker = threading.Event()
    release_worker = threading.Event()

    real_compressor = zstd.ZstdCompressor

    class ControlledCompressor:

        def __init__(self, *args, **kwargs):

            self.compressor = real_compressor(
                *args,
                **kwargs
            )

        def compress(self, data):

            if data[:1] == b"B":

                blocked_worker.set()

                if not release_worker.wait(
                    timeout=5
                ):

                    raise RuntimeError(
                        "Cancellation test timed out"
                    )

            return self.compressor.compress(data)

    job_id = engine.submit_job(
        input_path,
        output_path
    )

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        ControlledCompressor
    ):

        engine.start()

        try:

            assert blocked_worker.wait(
                timeout=5
            ), "Worker did not reach blocking point."

            before_cancel = engine.snapshot()

            job_before = get_job(
                engine,
                job_id
            )

            # The first chunk has already been written.
            assert job_before["chunks_completed"] >= 1

            assert output_path.exists()

            assert before_cancel["memory"][
                "used_bytes"
            ] > 0

            if reservation_count == 1:

                assert before_cancel["memory"][
                    "used_bytes"
                ] == before_cancel["memory"][
                    "budget_bytes"
                ]

            print("\n--- CANCELLATION TEST ---")

            print(
                "Memory budget:",
                before_cancel["memory"]["budget_bytes"]
            )

            print(
                "Reserved memory before cancellation:",
                before_cancel["memory"]["used_bytes"]
            )

            print(
                "Chunks completed before cancellation:",
                job_before["chunks_completed"]
            )

        finally:

            # Signal cancellation before allowing
            # the active worker to return.
            engine.cancel()

            release_worker.set()

            with pytest.raises(
                RuntimeError,
                match="Compression engine cancelled"
            ):

                engine.wait()

    job = get_job(engine, job_id)

    assert job["state"] == "CANCELLED"

    assert not output_path.exists()

    assert input_path.exists()

    print("Final job state:", job["state"])
    print("Incomplete output removed: PASSED")
    print("Original input preserved: PASSED")

    assert_clean_shutdown(engine)


# ==================================================
# TEST 4: OUTPUT WRITER FAILURE
# ==================================================

def test_writer_failure_cleanup(tmp_path):

    input_path = tmp_path / "writer_input.txt"
    output_path = tmp_path / "writer_output.zst"

    create_file(input_path, b"W", 8)

    engine = CompressionEngine(
        workers=2,
        memory_budget=2 * RESERVATION,
        max_inflight_per_job=1
    )

    job_id = engine.submit_job(
        input_path,
        output_path
    )

    original_submit = OrderedOutputWriter.submit

    def failing_submit(
        self,
        chunk_index,
        compressed_data
    ):

        # Allow the first chunk to be written.
        # Fail when the second chunk reaches the writer.
        if chunk_index == 1:

            raise OSError(
                "Injected output writer failure"
            )

        return original_submit(
            self,
            chunk_index,
            compressed_data
        )

    with patch.object(
        OrderedOutputWriter,
        "submit",
        failing_submit
    ):

        with pytest.raises(
            OSError,
            match="Injected output writer failure"
        ):

            engine.run()

    job = get_job(engine, job_id)

    assert job["state"] == "FAILED"

    assert job["chunks_completed"] >= 1

    assert not output_path.exists()

    assert input_path.exists()

    print("\n--- WRITER FAILURE TEST ---")

    print("Job state:", job["state"])
    print("Recorded error:", job["error_message"])

    print(
        "Chunks completed before failure:",
        job["chunks_completed"]
    )

    print("Partial output removed: PASSED")
    print("Original input preserved: PASSED")

    assert_clean_shutdown(engine)


# ==================================================
# TEST 5: PRESERVE COMPLETED OUTPUT
# ==================================================

def test_completed_output_preserved(tmp_path):

    good_input = tmp_path / "good_input.txt"
    bad_input = tmp_path / "bad_input.txt"

    good_output = tmp_path / "good_output.zst"
    bad_output = tmp_path / "bad_output.zst"

    create_file(good_input, b"G", 2)
    create_file(bad_input, b"F", 4)

    engine = CompressionEngine(
        workers=2,
        memory_budget=RESERVATION,
        policy="fcfs",
        max_inflight_per_job=1
    )

    good_id = engine.submit_job(
        good_input,
        good_output
    )

    real_compressor = zstd.ZstdCompressor

    class SelectiveFailureCompressor:

        def __init__(self, *args, **kwargs):

            self.compressor = real_compressor(
                *args,
                **kwargs
            )

        def compress(self, data):

            if data[:1] == b"F":

                raise RuntimeError(
                    "Injected second job failure"
                )

            return self.compressor.compress(data)

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        SelectiveFailureCompressor
    ):

        engine.start()

        try:

            # Wait for the first job to complete
            # before submitting the failing job.
            import time

            deadline = time.monotonic() + 5

            while True:

                good_job = get_job(
                    engine,
                    good_id
                )

                if good_job["state"] == "COMPLETED":
                    break

                if time.monotonic() >= deadline:

                    raise AssertionError(
                        "First job did not complete."
                    )

                time.sleep(0.01)

            bad_id = engine.submit_job(
                bad_input,
                bad_output
            )

        except BaseException:

            engine.cancel()

            try:
                engine.wait()
            except Exception:
                pass

            raise

        with pytest.raises(
            RuntimeError,
            match="Injected second job failure"
        ):

            engine.wait()

    good_job = get_job(engine, good_id)
    bad_job = get_job(engine, bad_id)

    assert good_job["state"] == "COMPLETED"
    assert bad_job["state"] == "FAILED"

    assert good_output.exists()
    assert not bad_output.exists()

    # Verify the completed output is still valid.
    with good_output.open("rb") as source:

        decompressor = zstd.ZstdDecompressor()

        with decompressor.stream_reader(
            source
        ) as reader:

            restored_data = reader.read()

    assert restored_data == good_input.read_bytes()

    assert good_input.exists()
    assert bad_input.exists()

    print("\n--- COMPLETED OUTPUT PRESERVATION ---")

    print("Successful job state:", good_job["state"])
    print("Failed job state:", bad_job["state"])
    print("Completed output preserved: PASSED")
    print("Completed output integrity: PASSED")
    print("Failed output absent: PASSED")
    print("Original inputs preserved: PASSED")

    assert_clean_shutdown(engine)