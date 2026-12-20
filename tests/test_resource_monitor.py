
import threading
import time

from types import SimpleNamespace

import pytest

import resource_monitor as rm

from resource_monitor import (
    MemoryMonitor,
    ResourceMonitor,
    ResourceSnapshot
)


MIB = 1024 * 1024


# ============================================================
# REAL SYSTEM MONITORING
# ============================================================

def test_real_resource_collection():

    monitor = ResourceMonitor(interval=0.1)

    monitor.start()

    try:

        sample = monitor.wait_for_first_sample(timeout=5)

        assert isinstance(sample, ResourceSnapshot)

        assert sample.physical_cpu_cores >= 1
        assert sample.logical_cpu_cores >= 1

        assert 0 <= sample.system_cpu_percent <= 100

        assert sample.process_cpu_percent >= 0

        assert (
            0 <= sample.normalized_process_cpu_percent <= 100
        )

        assert 0 <= sample.competing_cpu_percent <= 100

        assert sample.total_ram_bytes > 0

        assert (
            0 <= sample.available_ram_bytes
            <= sample.total_ram_bytes
        )

        assert 0 <= sample.system_memory_percent <= 100

        assert sample.process_rss_bytes > 0

        assert (
            sample.peak_process_rss_bytes
            >= sample.process_rss_bytes
        )

        assert sample.elapsed_seconds > 0

        for rate in (
            sample.disk_read_mib_per_second,
            sample.disk_write_mib_per_second
        ):
            assert rate is None or rate >= 0

        data = monitor.snapshot()

        assert data["process_rss_mib"] == (
            sample.process_rss_bytes / MIB
        ) or data["process_rss_mib"] > 0

        print("\n--- REAL RESOURCE MONITOR TEST ---")

        print("Physical cores:", sample.physical_cpu_cores)
        print("Logical cores:", sample.logical_cpu_cores)
        print("System CPU:", sample.system_cpu_percent)
        print("Process CPU:", sample.process_cpu_percent)
        print("Competing CPU:", sample.competing_cpu_percent)

        print(
            "Available RAM (MiB):",
            sample.available_ram_bytes / MIB
        )

        print(
            "Process RSS (MiB):",
            sample.process_rss_bytes / MIB
        )

        print("Real resource collection: PASSED")

    finally:

        monitor.stop()

    assert not monitor.is_running


# ============================================================
# CONTINUOUS SAMPLING
# ============================================================

def test_multiple_samples():

    monitor = ResourceMonitor(interval=0.05)

    monitor.start()

    try:

        first = monitor.wait_for_first_sample(timeout=5)

        deadline = time.monotonic() + 5

        while (
            monitor.sample_count < 4
            and time.monotonic() < deadline
        ):
            time.sleep(0.02)

        latest = monitor.get_snapshot()

        assert monitor.sample_count >= 4

        assert latest.elapsed_seconds > first.elapsed_seconds

        assert (
            latest.peak_process_rss_bytes
            >= first.peak_process_rss_bytes
        )

        print("\nSamples collected:", monitor.sample_count)
        print("Continuous sampling: PASSED")

    finally:

        monitor.stop()

    assert not monitor.is_running


# ============================================================
# CONTROLLED CPU CALCULATIONS
# ============================================================

@pytest.mark.parametrize(
    "system_cpu,process_cpu,expected_normalized,expected_competing",
    [
        (75, 240, 20, 55),
        (50, 600, 50, 0),
        (90, 1200, 100, 0),
        (10, 0, 0, 10),
        (0, 0, 0, 0),
        (100, 1500, 100, 0),
        (20, 360, 30, 0)
    ]
)
def test_cpu_calculations(
    monkeypatch,
    system_cpu,
    process_cpu,
    expected_normalized,
    expected_competing
):

    monitor = ResourceMonitor()

    monitor.logical_cpu_cores = 12
    monitor.physical_cpu_cores = 6

    monitor._start_time = time.monotonic() - 1

    monkeypatch.setattr(
        rm.psutil,
        "cpu_percent",
        lambda interval=None: system_cpu
    )

    monkeypatch.setattr(
        monitor.process,
        "cpu_percent",
        lambda interval=None: process_cpu
    )

    monitor._collect_sample(
        None,
        time.monotonic() - 1
    )

    sample = monitor.get_snapshot()

    assert sample.normalized_process_cpu_percent == (
        pytest.approx(expected_normalized)
    )

    assert sample.competing_cpu_percent == (
        pytest.approx(expected_competing)
    )

    print(
        f"\nSystem CPU={system_cpu}%, "
        f"Process CPU={process_cpu}%, "
        f"Normalized={expected_normalized}%, "
        f"Competing={expected_competing}%"
    )


# ============================================================
# MEMORY MEASUREMENT AND PEAK TRACKING
# ============================================================

def test_memory_measurements(monkeypatch):

    monitor = ResourceMonitor()

    monitor._start_time = time.monotonic() - 1

    fake_memory = SimpleNamespace(
        total=16 * 1024 * MIB,
        available=4 * 1024 * MIB,
        percent=75.0
    )

    monkeypatch.setattr(
        rm.psutil,
        "virtual_memory",
        lambda: fake_memory
    )

    monkeypatch.setattr(
        monitor.process,
        "memory_info",
        lambda: SimpleNamespace(rss=100 * MIB)
    )

    monitor._collect_sample(
        None,
        time.monotonic() - 1
    )

    sample = monitor.get_snapshot()
    data = sample.to_dict()

    assert sample.total_ram_bytes == 16 * 1024 * MIB

    assert sample.available_ram_bytes == 4 * 1024 * MIB

    assert sample.system_memory_percent == 75.0

    assert sample.process_rss_bytes == 100 * MIB

    assert data["process_rss_mib"] == 100

    assert data["available_ram_mib"] == 4096

    print("\nMemory measurement consistency: PASSED")


def test_peak_rss_tracking(monkeypatch):

    monitor = ResourceMonitor()

    monitor._start_time = time.monotonic() - 1

    readings = iter([
        20 * MIB,
        80 * MIB,
        40 * MIB
    ])

    monkeypatch.setattr(
        monitor.process,
        "memory_info",
        lambda: SimpleNamespace(rss=next(readings))
    )

    for _ in range(3):

        monitor._collect_sample(
            None,
            time.monotonic() - 1
        )

    sample = monitor.get_snapshot()

    assert sample.process_rss_bytes == 40 * MIB

    assert sample.peak_process_rss_bytes == 80 * MIB

    print("\nCurrent RSS: 40 MiB")
    print("Peak RSS: 80 MiB")
    print("Peak tracking: PASSED")


# ============================================================
# DISK THROUGHPUT
# ============================================================

def test_disk_throughput(monkeypatch):

    monitor = ResourceMonitor()

    monitor._start_time = 98.0

    previous = SimpleNamespace(
        read_bytes=10 * MIB,
        write_bytes=20 * MIB
    )

    current = SimpleNamespace(
        read_bytes=18 * MIB,
        write_bytes=24 * MIB
    )

    monkeypatch.setattr(
        rm.time,
        "monotonic",
        lambda: 100.0
    )

    monkeypatch.setattr(
        monitor,
        "_get_disk_counters",
        lambda: current
    )

    monitor._collect_sample(previous, 98.0)

    sample = monitor.get_snapshot()

    assert sample.disk_read_mib_per_second == (
        pytest.approx(4.0)
    )

    assert sample.disk_write_mib_per_second == (
        pytest.approx(2.0)
    )

    print("\nDisk read rate: 4 MiB/s")
    print("Disk write rate: 2 MiB/s")
    print("Disk throughput calculation: PASSED")


def test_disk_counters_unavailable(monkeypatch):

    monitor = ResourceMonitor()

    monitor._start_time = time.monotonic() - 1

    monkeypatch.setattr(
        monitor,
        "_get_disk_counters",
        lambda: None
    )

    monitor._collect_sample(
        None,
        time.monotonic() - 1
    )

    sample = monitor.get_snapshot()

    assert sample.disk_read_mib_per_second is None

    assert sample.disk_write_mib_per_second is None


def test_disk_counter_reset(monkeypatch):

    monitor = ResourceMonitor()

    monitor._start_time = time.monotonic() - 1

    previous = SimpleNamespace(
        read_bytes=100 * MIB,
        write_bytes=100 * MIB
    )

    current = SimpleNamespace(
        read_bytes=10 * MIB,
        write_bytes=20 * MIB
    )

    monkeypatch.setattr(
        monitor,
        "_get_disk_counters",
        lambda: current
    )

    monitor._collect_sample(
        previous,
        time.monotonic() - 1
    )

    sample = monitor.get_snapshot()

    assert sample.disk_read_mib_per_second is None

    assert sample.disk_write_mib_per_second is None


# ============================================================
# MONITOR LIFECYCLE
# ============================================================

def test_duplicate_start():

    monitor = ResourceMonitor(interval=0.05)

    monitor.start()

    try:

        with pytest.raises(
            RuntimeError,
            match="already started"
        ):
            monitor.start()

    finally:

        monitor.stop()


def test_stop_before_start():

    monitor = ResourceMonitor()

    with pytest.raises(
        RuntimeError,
        match="not been started"
    ):
        monitor.stop()


def test_restart_monitor():

    monitor = ResourceMonitor(interval=0.05)

    for _ in range(2):

        monitor.start()

        try:

            monitor.wait_for_first_sample(timeout=5)

            assert monitor.sample_count >= 1

            assert monitor.is_running

        finally:

            monitor.stop()

        assert not monitor.is_running

    print("\nMonitor restart: PASSED")


@pytest.mark.parametrize(
    "interval",
    [
        0,
        -1,
        float("inf"),
        float("-inf"),
        float("nan")
    ]
)
def test_invalid_sampling_interval(interval):

    with pytest.raises(
        ValueError,
        match="finite and positive"
    ):
        ResourceMonitor(interval=interval)


@pytest.mark.parametrize(
    "timeout",
    [
        0,
        -1,
        float("inf"),
        float("-inf"),
        float("nan")
    ]
)
def test_invalid_stop_timeout(timeout):

    monitor = ResourceMonitor()

    with pytest.raises(
        ValueError,
        match="finite and positive"
    ):
        monitor.stop(timeout=timeout)


# ============================================================
# FIRST SAMPLE TIMEOUT
# ============================================================

def test_first_sample_timeout():

    monitor = ResourceMonitor(interval=10)

    monitor.start()

    try:

        with pytest.raises(
            TimeoutError,
            match="did not produce a sample"
        ):
            monitor.wait_for_first_sample(timeout=0.05)

    finally:

        monitor.stop()

    assert not monitor.is_running


# ============================================================
# MONITOR FAILURE HANDLING
# ============================================================

def test_sampling_failure(monkeypatch):

    monitor = ResourceMonitor(interval=0.05)

    def injected_failure(*args, **kwargs):

        raise OSError("Injected sampling failure")

    monkeypatch.setattr(
        monitor,
        "_collect_sample",
        injected_failure
    )

    monitor.start()

    try:

        with pytest.raises(
            RuntimeError,
            match="Resource monitoring failed"
        ) as error:

            monitor.wait_for_first_sample(timeout=5)

        assert isinstance(
            error.value.__cause__,
            OSError
        )

    finally:

        with pytest.raises(
            RuntimeError,
            match="Resource monitoring failed"
        ):
            monitor.stop()

    assert not monitor.is_running

    print("\nSampling failure detected: PASSED")
    print("Monitoring thread terminated: PASSED")


# ============================================================
# BOUNDED SHUTDOWN
# ============================================================

def test_shutdown_timeout(monkeypatch):

    monitor = ResourceMonitor(interval=0.01)

    entered = threading.Event()
    release = threading.Event()

    original_collect = monitor._collect_sample

    def delayed_sample(*args, **kwargs):

        entered.set()

        if not release.wait(timeout=5):
            raise RuntimeError("Test release timed out")

        return original_collect(*args, **kwargs)

    monkeypatch.setattr(
        monitor,
        "_collect_sample",
        delayed_sample
    )

    monitor.start()

    try:

        assert entered.wait(timeout=5)

        with pytest.raises(
            TimeoutError,
            match="shutdown timed out"
        ):
            monitor.stop(timeout=0.05)

        assert monitor.is_running

    finally:

        release.set()

        if monitor.thread is not None:
            monitor.stop(timeout=5)

    assert not monitor.is_running

    print("\nShutdown timeout detected: PASSED")
    print("Final thread termination: PASSED")


# ============================================================
# BACKWARD COMPATIBILITY
# ============================================================

def test_existing_memory_monitor():

    monitor = MemoryMonitor(interval=0.01)

    monitor.start()

    try:

        time.sleep(0.05)

    finally:

        result = monitor.stop()

    assert result["initial_memory_mib"] > 0

    assert (
        result["peak_memory_mib"]
        >= result["initial_memory_mib"]
    )

    assert result["additional_memory_mib"] >= 0

    assert monitor.thread is None

    assert result["additional_memory_mib"] == (
        pytest.approx(
            result["peak_memory_mib"]
            - result["initial_memory_mib"]
        )
    )

    print("\nExisting MemoryMonitor: PASSED")
    print("Backward compatibility: PASSED")
