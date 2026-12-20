import pytest

from adaptive_controller import AdaptiveController

MIB = 1024 * 1024


class FakeEngine:
    """Simulated engine whose speed depends on the worker limit."""

    def __init__(self, speed, workers=12):
        self.workers = workers
        self.limit = workers
        self.speed = speed
        self.done = 0.0

    def snapshot(self):
        return {
            "workers": self.workers,
            "active_workers": self.limit,
            "active_worker_limit": self.limit,
            "minimum_admission_bytes": 2 * MIB,
            "memory": {
                "admission_limit_bytes": 32 * MIB,
                "budget_bytes": 32 * MIB,
                "used_bytes": 0
            },
            "jobs": [{
                "state": "RUNNING",
                "bytes_processed": int(self.done),
                "chunk_size": MIB
            }]
        }

    def set_worker_limit(self, limit):
        self.limit = limit

    def set_admission_limit(self, limit):
        pass


def simulate(speed, seconds=12, cpu=lambda t: 2.0, start=3, **options):

    engine = FakeEngine(speed)
    engine.limit = start

    controller = AdaptiveController(
        engine, interval=0.25, cooldown=0.75,
        high_cpu=25, low_cpu=15, auto_tune=True, **options
    )

    history = []

    for step in range(int(seconds * 4)):
        now = step * 0.25
        engine.done += speed(engine.limit) * MIB * 0.25
        controller.evaluate({
            "competing_cpu_percent": cpu(now),
            "available_ram_bytes": 8192 * MIB,
            "logical_cpu_cores": 12
        }, now=now)
        history.append(engine.limit)

    return history, controller


def test_climbs_to_maximum_when_workers_keep_helping():
    history, _ = simulate(lambda w: 10 * w)
    assert history[-1] == 12
    assert history.index(12) <= 4 * 4


@pytest.mark.parametrize("best", [1, 2, 4, 6, 8])
def test_settles_near_best_count(best):
    history, _ = simulate(lambda w: 20 * min(w, best), start=1)
    assert history[-1] >= best
    assert history[-1] <= best + max(1, best // 2)


def test_does_not_keep_changing_after_settling():
    history, controller = simulate(lambda w: 20 * min(w, 6))
    assert len(set(history[-12:])) == 1
    assert controller.snapshot()["decision_count"] <= 6


def test_backs_off_for_other_programs_and_recovers():
    history, controller = simulate(
        lambda w: 10 * w, seconds=20,
        cpu=lambda t: 60.0 if 6 <= t < 10 else 2.0
    )
    assert history[6 * 4 - 1] == 12
    assert history[10 * 4 - 1] == 4
    assert history[-1] == 12
    reasons = {d["reason"] for d in controller.snapshot()["decisions"]}
    assert "High competing CPU usage" in reasons


def test_invalid_start_workers_rejected():
    with pytest.raises(ValueError):
        AdaptiveController(FakeEngine(lambda w: 1), auto_tune=True, start_workers=13)
