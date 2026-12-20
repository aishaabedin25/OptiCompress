
import threading
import time

import pytest
import zstandard as zstd

import compression_engine

from compression_engine import CompressionEngine
from adaptive_controller import AdaptiveController


MIB = 1024 * 1024


def wait_until(predicate, timeout=5):

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        if predicate():
            return

        time.sleep(0.005)

    raise AssertionError("Condition was not reached.")


@pytest.fixture
def slow_compression(monkeypatch):

    original_compressor = zstd.ZstdCompressor

    class SlowCompressor:

        def __init__(self, *args, **kwargs):

            self.compressor = original_compressor(
                *args, **kwargs
            )

        def compress(self, data):

            time.sleep(0.04)

            return self.compressor.compress(data)

    monkeypatch.setattr(
        compression_engine.zstd,
        "ZstdCompressor",
        SlowCompressor
    )


@pytest.fixture
def live_engine(tmp_path, slow_compression):

    engine = CompressionEngine(
        workers=4,
        memory_budget=16 * MIB,
        max_inflight_per_job=8
    )

    files = []

    for index in range(2):

        source = tmp_path / f"input_{index}.txt"

        destination = tmp_path / f"output_{index}.zst"

        source.write_bytes(
            bytes([65 + index]) * (8 * MIB)
        )

        engine.submit_job(
            source,
            destination,
            chunk_size=256 * 1024
        )

        files.append((source, destination))

    return engine, files


def start_engine(engine):

    results = []
    errors = []

    def execute():

        try:
            results.append(engine.run())

        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(
        target=execute,
        daemon=True
    )

    thread.start()

    return thread, results, errors


def finish_engine(engine, thread):

    thread.join(timeout=15)

    if thread.is_alive():

        engine.cancel()

        thread.join(timeout=5)

        pytest.fail("Engine did not finish within timeout.")


def verify_outputs(files):

    for source, destination in files:

        with destination.open("rb") as compressed:

            with zstd.ZstdDecompressor().stream_reader(
                compressed
            ) as reader:

                restored = reader.read()

        assert restored == source.read_bytes()


def verify_cleanup(result):

    assert result["memory"]["used_bytes"] == 0
    assert result["active_workers"] == 0
    assert result["occupied_worker_slots"] == 0
    assert result["task_queue_size"] == 0
    assert result["result_queue_size"] == 0
    assert not result["shutdown_incomplete"]
    assert not result["cleanup_errors"]


def test_live_worker_reduction_and_recovery(live_engine):

    engine, files = live_engine

    thread, results, errors = start_engine(engine)

    try:

        wait_until(
            lambda: engine.snapshot()["active_workers"] >= 2
        )

        engine.set_worker_limit(1)

        wait_until(
            lambda: engine.snapshot()["active_workers"] <= 1
        )

        assert engine.snapshot()["active_worker_limit"] == 1

        engine.set_worker_limit(4)

        wait_until(
            lambda: engine.snapshot()["active_workers"] >= 2
        )

    finally:

        finish_engine(engine, thread)

    assert not errors
    assert results

    verify_cleanup(results[0])
    verify_outputs(files)


def test_live_memory_admission_reduction(live_engine):

    engine, files = live_engine

    thread, results, errors = start_engine(engine)

    try:

        wait_until(
            lambda: engine.snapshot()["memory"]["used_bytes"]
            > MIB
        )

        minimum = engine.snapshot()["minimum_admission_bytes"]

        engine.set_admission_limit(minimum)

        wait_until(
            lambda: engine.snapshot()["memory"]["used_bytes"]
            <= minimum
        )

        state = engine.snapshot()

        assert (
            state["memory"]["admission_limit_bytes"]
            == minimum
        )

        engine.set_admission_limit(16 * MIB)

    finally:

        finish_engine(engine, thread)

    assert not errors
    assert results

    assert (
        results[0]["memory"]["peak_bytes"]
        <= 16 * MIB
    )

    verify_cleanup(results[0])
    verify_outputs(files)


def test_repeated_runtime_adjustments(live_engine):

    engine, files = live_engine

    thread, results, errors = start_engine(engine)

    try:

        wait_until(
            lambda: engine.snapshot()["active_workers"] > 0
        )

        for workers in (1, 2, 4, 1, 3, 4):

            engine.set_worker_limit(workers)

            engine.set_admission_limit(
                max(
                    engine.snapshot()["minimum_admission_bytes"],
                    workers * MIB
                )
            )

            time.sleep(0.025)

    finally:

        finish_engine(engine, thread)

    assert not errors
    assert results

    verify_cleanup(results[0])
    verify_outputs(files)


def test_cancel_with_restricted_workers(live_engine):

    engine, files = live_engine

    engine.set_worker_limit(1)

    thread, results, errors = start_engine(engine)

    try:

        wait_until(
            lambda: engine.snapshot()["active_workers"] == 1
        )

    finally:

        engine.cancel()

        finish_engine(engine, thread)

    assert errors
    assert not results

    verify_cleanup(engine.snapshot())

    for source, destination in files:

        assert source.exists()

    for job in engine.snapshot()["jobs"]:

        assert job["state"] in (
            "COMPLETED",
            "CANCELLED",
            "FAILED"
        )

        if job["state"] != "COMPLETED":

            from pathlib import Path

            assert not Path(job["output_path"]).exists()


def test_automatic_live_cpu_response(
    live_engine,
    monkeypatch
):

    engine, files = live_engine

    controller = AdaptiveController(
        engine,
        interval=0.02,
        cooldown=0.05
    )

    # Inject a reproducible CPU-pressure measurement.
    # Actual compression and threads remain real.
    monkeypatch.setattr(
        controller.monitor,
        "snapshot",
        lambda: {
            "competing_cpu_percent": 95.0,
            "available_ram_bytes": 4 * 1024 * MIB
        }
    )

    result = controller.run()

    decisions = result["adaptive"]["decisions"]

    assert decisions

    assert any(
        decision["reason"] == "High competing CPU usage"
        for decision in decisions
    )

    assert result["active_worker_limit"] < 4

    verify_cleanup(result)
    verify_outputs(files)


def test_automatic_live_memory_response(
    live_engine,
    monkeypatch
):

    engine, files = live_engine

    controller = AdaptiveController(
        engine,
        interval=0.02,
        cooldown=0.05
    )

    monkeypatch.setattr(
        controller.monitor,
        "snapshot",
        lambda: {
            "competing_cpu_percent": 20.0,
            "available_ram_bytes": 128 * MIB
        }
    )

    result = controller.run()

    decisions = result["adaptive"]["decisions"]

    assert decisions

    assert any(
        decision["reason"] == "Low available RAM"
        for decision in decisions
    )

    assert (
        result["memory"]["admission_limit_bytes"]
        < 16 * MIB
    )

    assert (
        result["memory"]["admission_limit_bytes"]
        >= result["minimum_admission_bytes"]
    )

    verify_cleanup(result)
    verify_outputs(files)


@pytest.mark.parametrize("limit", [0, -1, 5])
def test_invalid_worker_limit(limit):

    engine = CompressionEngine(workers=4)

    with pytest.raises(ValueError):

        engine.set_worker_limit(limit)
