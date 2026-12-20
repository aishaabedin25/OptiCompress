import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from memory_manager import (
    MemoryManager,
    compression_bound,
    chunk_reservation_size
)


MIB = 1024 * 1024


def wait_until(predicate, timeout=3):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        if predicate():
            return True

        time.sleep(0.005)

    return predicate()


# TEST 1: Initial memory state

def test_initial_memory_state():
    manager = MemoryManager(8 * MIB)
    state = manager.snapshot()

    assert state["budget_bytes"] == 8 * MIB
    assert state["used_bytes"] == 0
    assert state["peak_bytes"] == 0
    assert state["available_bytes"] == 8 * MIB
    assert state["wait_count"] == 0
    assert state["wait_time"] == 0


# TEST 2: Memory reservation

def test_memory_reservation():
    manager = MemoryManager(8 * MIB)

    manager.reserve(2 * MIB)

    state = manager.snapshot()

    assert state["used_bytes"] == 2 * MIB
    assert state["available_bytes"] == 6 * MIB
    assert state["peak_bytes"] == 2 * MIB

    manager.release(2 * MIB)


# TEST 3: Memory release

def test_memory_release():
    manager = MemoryManager(8 * MIB)

    manager.reserve(4 * MIB)
    manager.release(4 * MIB)

    state = manager.snapshot()

    assert state["used_bytes"] == 0
    assert state["available_bytes"] == 8 * MIB
    assert state["peak_bytes"] == 4 * MIB


# TEST 4: Invalid memory budget

@pytest.mark.parametrize("budget", [0, -1])
def test_invalid_memory_budget(budget):
    with pytest.raises(ValueError):
        MemoryManager(budget)


# TEST 5: Invalid reservation

@pytest.mark.parametrize("amount", [0, -1])
def test_invalid_reservation(amount):
    manager = MemoryManager(8 * MIB)

    with pytest.raises(ValueError):
        manager.reserve(amount)


# TEST 6: Reservation larger than budget

def test_reservation_exceeds_budget():
    manager = MemoryManager(8 * MIB)

    with pytest.raises(ValueError):
        manager.reserve(9 * MIB)

    assert manager.snapshot()["used_bytes"] == 0


# TEST 7: Invalid release

@pytest.mark.parametrize("amount", [0, -1])
def test_invalid_release(amount):
    manager = MemoryManager(8 * MIB)

    with pytest.raises(ValueError):
        manager.release(amount)


# TEST 8: Prevent releasing unreserved memory

def test_release_unreserved_memory():
    manager = MemoryManager(8 * MIB)

    with pytest.raises(RuntimeError):
        manager.release(MIB)

    assert manager.snapshot()["used_bytes"] == 0


# TEST 9: Compression bound

def test_compression_bound():
    size = MIB
    bound = compression_bound(size)

    assert bound == 1052672
    assert bound >= size


# TEST 10: Chunk reservation calculation

def test_chunk_reservation_size():
    reservation = chunk_reservation_size(MIB)

    assert reservation == 2101248
    assert reservation > 2 * MIB


# TEST 11: Invalid chunk size

@pytest.mark.parametrize("size", [0, -1])
def test_invalid_chunk_reservation(size):
    with pytest.raises(ValueError):
        chunk_reservation_size(size)


# TEST 12: Exact budget utilization

def test_exact_budget_utilization():
    manager = MemoryManager(8 * MIB)

    manager.reserve(8 * MIB)

    state = manager.snapshot()

    assert state["used_bytes"] == 8 * MIB
    assert state["available_bytes"] == 0
    assert state["peak_bytes"] == 8 * MIB

    manager.release(8 * MIB)

    assert manager.snapshot()["used_bytes"] == 0


# TEST 13: Blocking and wakeup

def test_blocking_and_wakeup():
    manager = MemoryManager(4 * MIB)

    manager.reserve(4 * MIB)

    acquired = threading.Event()
    errors = []

    def waiting_worker():
        try:
            manager.reserve(MIB)

            try:
                acquired.set()
            finally:
                manager.release(MIB)

        except Exception as error:
            errors.append(error)

    worker = threading.Thread(
        target=waiting_worker,
        daemon=True
    )

    worker.start()

    released = False

    try:
        assert wait_until(
            lambda: manager.snapshot()["wait_count"] == 1
        )

        # Worker must remain blocked.
        assert not acquired.is_set()

        # Release memory and wake the worker.
        manager.release(4 * MIB)
        released = True

        assert acquired.wait(timeout=3)

        worker.join(timeout=3)

        assert not worker.is_alive()
        assert not errors

        state = manager.snapshot()

        assert state["used_bytes"] == 0
        assert state["wait_count"] >= 1
        assert state["wait_time"] > 0
        assert state["peak_bytes"] <= 4 * MIB

    finally:
        manager.cancel()

        if not released:
            manager.release(4 * MIB)

        worker.join(timeout=3)


# TEST 14: Cancellation of blocked worker

def test_cancel_blocked_worker():
    manager = MemoryManager(4 * MIB)

    manager.reserve(4 * MIB)

    cancelled = threading.Event()
    acquired = threading.Event()
    errors = []

    def waiting_worker():
        try:
            manager.reserve(MIB)

            try:
                acquired.set()
            finally:
                manager.release(MIB)

        except RuntimeError as error:
            errors.append(str(error))
            cancelled.set()

    worker = threading.Thread(
        target=waiting_worker,
        daemon=True
    )

    worker.start()

    try:
        assert wait_until(
            lambda: manager.snapshot()["wait_count"] == 1
        )

        manager.cancel()

        assert cancelled.wait(timeout=3)

        worker.join(timeout=3)

        assert not worker.is_alive()
        assert not acquired.is_set()
        assert "cancelled" in errors[0].lower()

    finally:
        manager.cancel()
        manager.release(4 * MIB)
        worker.join(timeout=3)

    assert manager.snapshot()["used_bytes"] == 0


# TEST 15: Reject reservations after cancellation

def test_reservation_after_cancellation():
    manager = MemoryManager(8 * MIB)

    manager.cancel()

    with pytest.raises(RuntimeError):
        manager.reserve(MIB)

    assert manager.snapshot()["used_bytes"] == 0


# TEST 16: Concurrent resource allocation

def test_concurrent_memory_allocation():
    budget = 4 * MIB
    manager = MemoryManager(budget)

    def worker():
        for _ in range(10):
            manager.reserve(MIB)

            try:
                state = manager.snapshot()

                assert state["used_bytes"] <= budget

                time.sleep(0.002)

            finally:
                manager.release(MIB)

    executor = ThreadPoolExecutor(max_workers=8)

    try:
        futures = [
            executor.submit(worker)
            for _ in range(8)
        ]

        for future in futures:
            future.result(timeout=5)

    finally:
        manager.cancel()
        executor.shutdown(wait=True)

    state = manager.snapshot()

    assert state["used_bytes"] == 0
    assert state["peak_bytes"] <= budget


# TEST 17: Resource cleanup after failure

def test_memory_cleanup_after_failure():
    manager = MemoryManager(8 * MIB)

    def failing_operation():
        manager.reserve(2 * MIB)

        try:
            raise RuntimeError(
                "Simulated compression failure"
            )
        finally:
            manager.release(2 * MIB)

    with pytest.raises(RuntimeError):
        failing_operation()

    assert manager.snapshot()["used_bytes"] == 0


# TEST 18: Repeated reservation stress test

def test_repeated_reservation_stress():
    manager = MemoryManager(8 * MIB)

    reservation = chunk_reservation_size(MIB)

    for _ in range(1000):
        manager.reserve(reservation)
        manager.release(reservation)

    state = manager.snapshot()

    assert state["used_bytes"] == 0
    assert state["peak_bytes"] == reservation
    assert state["available_bytes"] == 8 * MIB