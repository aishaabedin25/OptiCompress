import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import zstandard as zstd

from compression_engine import CompressionEngine
from memory_manager import chunk_reservation_size


CHUNK_SIZE = 1024 * 1024
RESERVATION = chunk_reservation_size(CHUNK_SIZE)


def create_input(path):
    path.write_bytes(b"A" * CHUNK_SIZE)


def assert_released(engine):
    result = engine.snapshot()

    assert result["memory"]["used_bytes"] == 0
    assert result["task_queue_size"] == 0
    assert result["result_queue_size"] == 0

    assert not any(
        thread.is_alive()
        for thread in engine._pipeline_threads()
    )


# ==================================================
# TEST 1: SHUTDOWN TIMEOUT AND RESOURCE PROTECTION
# ==================================================

def test_shutdown_timeout(tmp_path):

    source = tmp_path / "timeout_input.txt"
    output = tmp_path / "timeout_output.zst"

    create_input(source)

    engine = CompressionEngine(
        workers=1,
        memory_budget=RESERVATION,
        shutdown_timeout=0.2
    )

    entered = threading.Event()
    release = threading.Event()

    real_compressor = zstd.ZstdCompressor

    class BlockedCompressor:

        def __init__(self, *args, **kwargs):
            self.compressor = real_compressor(
                *args, **kwargs
            )

        def compress(self, data):

            entered.set()

            if not release.wait(timeout=10):
                raise RuntimeError(
                    "Test worker release timed out."
                )

            return self.compressor.compress(data)

    engine.submit_job(source, output)

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        BlockedCompressor
    ):

        engine.start()

        try:

            assert entered.wait(timeout=5)

            before = engine.snapshot()["memory"][
                "used_bytes"
            ]

            assert before == RESERVATION

            engine.cancel()

            started = time.monotonic()

            with pytest.raises(
                TimeoutError,
                match="Shutdown incomplete"
            ) as captured:

                engine.wait()

            elapsed = time.monotonic() - started

            result = engine.snapshot()

            assert elapsed < 2.0
            assert result["shutdown_incomplete"]
            assert result["memory"]["used_bytes"] == before

            assert "Worker" in str(captured.value)

            assert isinstance(
                captured.value.__cause__,
                RuntimeError
            )

            print("\n--- SHUTDOWN TIMEOUT TEST ---")
            print("Configured timeout:", 0.2)
            print("Elapsed shutdown:", elapsed)
            print("Reported error:", captured.value)
            print("Reserved memory before:", before)
            print(
                "Reserved memory after timeout:",
                result["memory"]["used_bytes"]
            )
            print("Active resources protected: PASSED")

        finally:

            release.set()

            # Allow the controlled worker to terminate.
            for thread in engine._pipeline_threads():
                thread.join(timeout=5)

            # Retry shutdown after all workers exit.
            engine._shutdown()

    assert not engine.shutdown_incomplete
    assert_released(engine)

    assert source.exists()
    assert not output.exists()

    print("Deferred cleanup: PASSED")
    print("Shutdown timeout test: PASSED")


# ==================================================
# TEST 2: CLEANUP CLOSE FAILURE
# ==================================================

def test_cleanup_close_failure(tmp_path):

    source = tmp_path / "close_input.txt"
    output = tmp_path / "close_output.zst"

    create_input(source)

    engine = CompressionEngine(
        workers=1,
        memory_budget=RESERVATION
    )

    job_id = engine.submit_job(source, output)

    class FailingDestination:

        def close(self):
            raise OSError(
                "Injected cleanup close failure"
            )

    writer = SimpleNamespace(
        pending_chunks={1: b"pending"}
    )

    # Controlled cleanup state with no active threads.
    engine._outputs[job_id] = (
        FailingDestination(),
        writer
    )

    output.write_bytes(b"partial output")

    engine._created_outputs[job_id] = output

    engine.memory_manager.reserve(RESERVATION)

    engine.task_queue.put_nowait("pending task")
    engine.result_queue.put_nowait("pending result")

    engine._pending_metadata[(job_id, 1)] = RESERVATION

    with pytest.raises(
        RuntimeError,
        match="Cleanup errors"
    ):

        engine._shutdown()

    result = engine.snapshot()

    assert any(
        "Injected cleanup close failure" in error
        for error in result["cleanup_errors"]
    )

    assert not writer.pending_chunks
    assert not engine._pending_metadata

    assert job_id in engine._outputs

    assert_released(engine)

    assert not output.exists()
    assert source.exists()

    assert result["jobs"][0]["state"] == "CANCELLED"

    # Remove the deliberately injected fake destination.
    engine._outputs.clear()

    print("\n--- CLEANUP CLOSE FAILURE ---")
    print("Recorded errors:", result["cleanup_errors"])
    print("Remaining reserved memory: 0")
    print("Remaining task queue: 0")
    print("Remaining result queue: 0")
    print("Other cleanup operations continued: PASSED")


# ==================================================
# TEST 3: CLEANUP DELETION FAILURE
# ==================================================

def test_cleanup_deletion_failure(tmp_path):

    source = tmp_path / "delete_input.txt"
    output = tmp_path / "delete_output.zst"

    create_input(source)

    engine = CompressionEngine(
        workers=1,
        memory_budget=RESERVATION
    )

    job_id = engine.submit_job(source, output)

    output.write_bytes(b"partial output")

    engine._created_outputs[job_id] = output

    engine.memory_manager.reserve(RESERVATION)

    real_unlink = Path.unlink

    def failing_unlink(path, *args, **kwargs):

        if path == output:
            raise PermissionError(
                "Injected cleanup deletion failure"
            )

        return real_unlink(path, *args, **kwargs)

    with patch.object(
        Path,
        "unlink",
        failing_unlink
    ):

        with pytest.raises(
            RuntimeError,
            match="Cleanup errors"
        ):

            engine._shutdown()

    result = engine.snapshot()

    assert any(
        "Injected cleanup deletion failure" in error
        for error in result["cleanup_errors"]
    )

    assert output.exists()
    assert source.exists()

    assert job_id in engine._created_outputs

    assert_released(engine)

    print("\n--- CLEANUP DELETION FAILURE ---")
    print("Recorded errors:", result["cleanup_errors"])
    print("Failed deletion reported: PASSED")
    print("Managed reservations released: PASSED")

    # Retry cleanup after removing the injected failure.
    engine._shutdown()

    assert not output.exists()

    print("Cleanup retry: PASSED")


# ==================================================
# TEST 4: ORIGINAL ERROR PRESERVATION
# ==================================================

def test_original_error_preserved(tmp_path):

    source = tmp_path / "original_input.txt"
    output = tmp_path / "original_output.zst"

    create_input(source)

    engine = CompressionEngine(
        workers=1,
        memory_budget=RESERVATION
    )

    job_id = engine.submit_job(source, output)

    output.write_bytes(b"partial output")

    engine._created_outputs[job_id] = output

    primary_error = RuntimeError(
        "Injected original compression failure"
    )

    real_unlink = Path.unlink

    def failing_unlink(path, *args, **kwargs):

        if path == output:
            raise PermissionError(
                "Injected secondary cleanup failure"
            )

        return real_unlink(path, *args, **kwargs)

    with patch.object(
        Path,
        "unlink",
        failing_unlink
    ):

        with pytest.raises(RuntimeError) as captured:

            try:
                raise primary_error

            finally:
                engine._shutdown(primary_error)

    assert captured.value is primary_error

    notes = getattr(
        captured.value,
        "__notes__",
        []
    )

    assert any(
        "Injected secondary cleanup failure" in note
        for note in notes
    )

    assert_released(engine)

    print("\n--- ORIGINAL ERROR PRESERVATION ---")
    print("Primary exception:", captured.value)
    print("Additional cleanup notes:", notes)
    print("Original exception preserved: PASSED")

    engine._shutdown()

    assert not output.exists()


# ==================================================
# TEST 5: HEALTHY LONG-RUNNING COMPRESSION
# ==================================================

def test_normal_execution_not_timed_out(tmp_path):

    source = tmp_path / "slow_input.txt"
    output = tmp_path / "slow_output.zst"

    create_input(source)

    engine = CompressionEngine(
        workers=1,
        memory_budget=RESERVATION,
        shutdown_timeout=0.2
    )

    real_compressor = zstd.ZstdCompressor

    class SlowCompressor:

        def __init__(self, *args, **kwargs):
            self.compressor = real_compressor(
                *args, **kwargs
            )

        def compress(self, data):

            # Healthy work exceeds shutdown timeout.
            time.sleep(0.5)

            return self.compressor.compress(data)

    engine.submit_job(source, output)

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        SlowCompressor
    ):

        started = time.monotonic()

        result = engine.run()

        elapsed = time.monotonic() - started

    assert elapsed >= 0.5
    assert result["jobs"][0]["state"] == "COMPLETED"
    assert not result["shutdown_incomplete"]

    assert_released(engine)

    with output.open("rb") as compressed:

        decompressor = zstd.ZstdDecompressor()

        with decompressor.stream_reader(
            compressed
        ) as reader:

            restored = reader.read()

    assert restored == source.read_bytes()

    print("\n--- HEALTHY EXECUTION TEST ---")
    print("Shutdown timeout:", 0.2)
    print("Actual execution time:", elapsed)
    print("Job state: COMPLETED")
    print("Data integrity: PASSED")
    print("Normal execution unaffected: PASSED")


# ==================================================
# TESTS 6-10: INVALID SHUTDOWN TIMEOUTS
# ==================================================

@pytest.mark.parametrize(
    "invalid_timeout",
    [
        0,
        -1,
        float("inf"),
        float("-inf"),
        float("nan")
    ],
    ids=[
        "zero",
        "negative",
        "positive-infinity",
        "negative-infinity",
        "nan"
    ]
)
def test_invalid_shutdown_timeout(invalid_timeout):

    with pytest.raises(
        ValueError,
        match="Shutdown timeout must be finite and positive"
    ):

        CompressionEngine(
            shutdown_timeout=invalid_timeout
        )