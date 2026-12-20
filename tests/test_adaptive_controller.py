import time
import hashlib

import pytest
import zstandard as zstd

from compression_engine import CompressionEngine
from adaptive_controller import AdaptiveController


MIB = 1024 * 1024
GIB = 1024 * MIB


def resource(cpu=20, ram=4 * GIB):
    return {
        "competing_cpu_percent": cpu,
        "available_ram_bytes": ram
    }


@pytest.fixture
def setup_controller(tmp_path):

    source = tmp_path / "input.txt"
    source.write_bytes(b"OptiCompress test\n" * 10000)

    destination = tmp_path / "output.zst"

    engine = CompressionEngine(
        workers=8,
        memory_budget=16 * MIB
    )

    engine.submit_job(source, destination)

    controller = AdaptiveController(engine)

    return engine, controller


def test_high_cpu(setup_controller):
    engine, controller = setup_controller
    assert controller.evaluate(resource(cpu=90), now=10) is None
    decision = controller.evaluate(resource(cpu=90), now=11)
    assert decision["new_workers"] == 4
    assert decision["reason"] == "High competing CPU usage"


def test_low_ram(setup_controller):
    engine, controller = setup_controller
    decision = controller.evaluate(resource(ram=256*MIB), now=10)
    assert decision["new_workers"] == 6
    assert decision["new_admission_bytes"] == 12*MIB


def test_memory_pressure_priority(setup_controller):
    _, controller = setup_controller
    assert controller.evaluate(resource(cpu=95, ram=128*MIB), now=10)["reason"] == "Low available RAM"


def test_cooldown(setup_controller):
    engine, controller = setup_controller
    controller.evaluate(resource(cpu=90), now=10)
    controller.evaluate(resource(cpu=90), now=11)
    assert controller.evaluate(resource(ram=64*MIB), now=12) is None
    assert engine.snapshot()["active_worker_limit"] == 4


def test_adjustment_after_cooldown(setup_controller):
    engine, controller = setup_controller
    controller.evaluate(resource(cpu=90), now=10)
    controller.evaluate(resource(cpu=90), now=11)
    assert controller.evaluate(resource(ram=64*MIB), now=15)["new_workers"] == 1


def test_minimum_worker_limit(setup_controller):
    engine, controller = setup_controller
    engine.set_worker_limit(1)
    assert controller.evaluate(resource(cpu=100), now=10) is None
    assert controller.evaluate(resource(cpu=100), now=11) is None


def test_minimum_memory_admission(setup_controller):
    engine, controller = setup_controller
    for index in range(12):
        controller.evaluate(resource(ram=64*MIB), now=10+index*4)
    state = engine.snapshot()
    assert state["active_worker_limit"] == 1
    assert state["memory"]["admission_limit_bytes"] == state["minimum_admission_bytes"]


def test_sustained_moderate_memory_pressure(setup_controller):
    engine, controller = setup_controller
    for index in range(12):
        controller.evaluate(resource(ram=256*MIB), now=10+index*4)
    assert engine.snapshot()["active_worker_limit"] == 6
    assert engine.snapshot()["memory"]["admission_limit_bytes"] == 12*MIB
    assert controller.snapshot()["decision_count"] == 1


def test_memory_recovery(setup_controller):

    engine, controller = setup_controller

    engine.set_admission_limit(8 * MIB)

    decision = controller.evaluate(
        resource(cpu=10),
        now=10
    )

    assert decision["new_admission_bytes"] > 8 * MIB
    assert decision["new_admission_bytes"] <= 16 * MIB


def test_worker_recovery(setup_controller):

    engine, controller = setup_controller

    engine.set_worker_limit(3)

    decision = controller.evaluate(
        resource(cpu=10),
        now=10
    )

    assert decision["new_workers"] == 4


def test_hysteresis(setup_controller):

    engine, controller = setup_controller

    engine.set_worker_limit(4)

    decision = controller.evaluate(
        resource(cpu=55),
        now=10
    )

    assert decision is None
    assert engine.snapshot()["active_worker_limit"] == 4


def test_maximum_capacity(setup_controller):

    engine, controller = setup_controller

    decision = controller.evaluate(
        resource(cpu=5),
        now=10
    )

    assert decision is None
    assert engine.snapshot()["active_worker_limit"] == 8


def test_no_pending_work():

    engine = CompressionEngine(workers=4)

    controller = AdaptiveController(engine)

    decision = controller.evaluate(
        resource(cpu=95),
        now=10
    )

    assert decision is None
    assert controller.snapshot()["decision_count"] == 0


def test_decision_logging(setup_controller):

    engine, controller = setup_controller

    controller.evaluate(resource(cpu=90), now=10)
    controller.evaluate(resource(cpu=90), now=11)
    controller.evaluate(resource(ram=128 * MIB), now=15)

    result = controller.snapshot()

    assert result["decision_count"] == 2
    assert result["sample_count"] == 3
    assert result["error"] is None

    for decision in result["decisions"]:

        assert "timestamp" in decision
        assert "reason" in decision
        assert "old_workers" in decision
        assert "new_workers" in decision
        assert "old_admission_bytes" in decision
        assert "new_admission_bytes" in decision


@pytest.mark.parametrize(
    "options",
    [
        {"interval": 0},
        {"interval": -1},
        {"interval": float("nan")},
        {"cooldown": 0},
        {"cooldown": float("inf")},
        {"high_cpu": 110},
        {"low_cpu": 90},
        {"low_ram": 0},
        {"recovery_ram": 128 * MIB},
        {"throughput_tolerance": -0.1},
        {"throughput_tolerance": 1.0}
    ]
)
def test_invalid_configuration(options):

    engine = CompressionEngine()

    with pytest.raises(ValueError):

        AdaptiveController(engine, **options)


class FakeEngine:
    """
    Deterministic engine for testing throughput feedback.
    Does not perform real compression.
    """

    def __init__(self):

        self.workers = 8
        self.limit = 2
        self.budget = 16 * MIB
        self.admission = self.budget
        self.processed = 0

    def snapshot(self):

        return {
            "workers": self.workers,
            "active_worker_limit": self.limit,
            "active_workers": 1,
            "minimum_admission_bytes": 2 * MIB,
            "memory": {
                "budget_bytes": self.budget,
                "admission_limit_bytes": self.admission,
                "used_bytes": MIB
            },
            "jobs": [
                {
                    "state": "RUNNING",
                    "bytes_processed": self.processed
                }
            ]
        }

    def set_worker_limit(self, limit):
        self.limit = limit

    def set_admission_limit(self, limit):
        self.admission = limit


def test_throughput_calculation():

    engine = FakeEngine()
    controller = AdaptiveController(engine)

    controller.evaluate(resource(cpu=55), now=10)

    engine.processed = 400 * MIB

    controller.evaluate(resource(cpu=55), now=14)

    samples = controller.snapshot()["samples"]

    assert samples[-1]["throughput_mib_per_second"] == 100


def test_throughput_rollback():

    engine = FakeEngine()
    controller = AdaptiveController(engine)

    controller.evaluate(resource(cpu=55), now=10)

    engine.processed = 400 * MIB

    decision = controller.evaluate(
        resource(cpu=10),
        now=14
    )

    assert decision["new_workers"] == 3

    # Throughput falls from 100 MiB/s to 50 MiB/s.
    engine.processed += 200 * MIB

    decision = controller.evaluate(
        resource(cpu=10),
        now=18
    )

    assert decision["new_workers"] == 2

    assert decision["reason"] == (
        "Throughput regression: revert increase"
    )


def test_throughput_improvement():

    engine = FakeEngine()
    controller = AdaptiveController(engine)

    controller.evaluate(resource(cpu=55), now=10)

    engine.processed = 400 * MIB

    controller.evaluate(resource(cpu=10), now=14)

    # Throughput increases from 100 to 150 MiB/s.
    engine.processed += 600 * MIB

    decision = controller.evaluate(
        resource(cpu=10),
        now=18
    )

    assert decision is None
    assert engine.limit == 3


def test_pressure_overrides_trial():

    engine = FakeEngine()
    controller = AdaptiveController(engine)

    controller.evaluate(resource(cpu=55), now=10)

    engine.processed = 400 * MIB

    controller.evaluate(resource(cpu=10), now=14)

    assert controller.evaluate(resource(cpu=95), now=18) is None
    decision = controller.evaluate(resource(cpu=95), now=19)

    assert decision is None
    assert engine.limit == 3
    assert controller._trial is None


def test_live_adaptive_compression(tmp_path):

    source = tmp_path / "source.txt"
    destination = tmp_path / "compressed.zst"

    original = b"Adaptive compression test\n" * 500000

    source.write_bytes(original)

    engine = CompressionEngine(workers=4)

    engine.submit_job(source, destination)

    controller = AdaptiveController(
        engine,
        interval=0.05,
        cooldown=0.1
    )

    result = controller.run()

    assert result["jobs"][0]["state"] == "COMPLETED"

    assert result["memory"]["used_bytes"] == 0

    assert result["active_workers"] == 0

    assert result["task_queue_size"] == 0

    assert result["result_queue_size"] == 0

    assert result["adaptive"]["error"] is None

    assert not controller.monitor.is_running

    with destination.open("rb") as compressed:

        with zstd.ZstdDecompressor().stream_reader(
            compressed
        ) as reader:

            restored = reader.read()

    assert (
        hashlib.sha256(original).hexdigest()
        == hashlib.sha256(restored).hexdigest()
    )


def test_controller_start_stop():

    engine = CompressionEngine()

    controller = AdaptiveController(
        engine,
        interval=0.05
    )

    controller.start()

    try:

        controller.monitor.wait_for_first_sample(
            timeout=5
        )

    finally:

        result = controller.stop()

    assert result["error"] is None
    assert controller.thread is None
    assert not controller.monitor.is_running


def test_duplicate_start():

    engine = CompressionEngine()

    controller = AdaptiveController(engine)

    controller.start()

    try:

        with pytest.raises(RuntimeError):

            controller.start()

    finally:

        controller.stop()


def test_stop_before_start():

    engine = CompressionEngine()

    controller = AdaptiveController(engine)

    with pytest.raises(RuntimeError):

        controller.stop()

