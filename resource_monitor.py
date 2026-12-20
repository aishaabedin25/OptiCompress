import math
import threading
import time

from dataclasses import dataclass, asdict

import psutil


MIB = 1024 * 1024


# ============================================================
# EXISTING MEMORY MONITOR
# Preserved for backward compatibility
# ============================================================

class MemoryMonitor:

    def __init__(self, interval=0.01):
        self.interval = interval
        self.process = psutil.Process()
        self.stop_event = threading.Event()
        self.thread = None

        self.initial_memory = 0
        self.peak_memory = 0

    def _sample_memory(self):
        current_memory = self.process.memory_info().rss

        self.peak_memory = max(
            self.peak_memory,
            current_memory
        )

    def _monitor(self):
        while not self.stop_event.is_set():
            self._sample_memory()
            self.stop_event.wait(self.interval)

    def start(self):
        if self.thread is not None:
            raise RuntimeError("Monitor is already running.")

        self.stop_event.clear()

        self.initial_memory = self.process.memory_info().rss
        self.peak_memory = self.initial_memory

        self.thread = threading.Thread(
            target=self._monitor,
            name="MemoryMonitor",
            daemon=True
        )

        self.thread.start()

    def stop(self):
        if self.thread is None:
            raise RuntimeError("Monitor has not been started.")

        self.stop_event.set()
        self.thread.join()

        self._sample_memory()
        self.thread = None

        return {
            "initial_memory_mib":
                self.initial_memory / MIB,

            "peak_memory_mib":
                self.peak_memory / MIB,

            "additional_memory_mib":
                (self.peak_memory - self.initial_memory)
                / MIB
        }


# ============================================================
# RESOURCE SNAPSHOT
# ============================================================

@dataclass(frozen=True)
class ResourceSnapshot:

    timestamp: float
    elapsed_seconds: float

    physical_cpu_cores: int
    logical_cpu_cores: int

    system_cpu_percent: float
    process_cpu_percent: float
    normalized_process_cpu_percent: float
    competing_cpu_percent: float

    total_ram_bytes: int
    available_ram_bytes: int
    system_memory_percent: float

    process_rss_bytes: int
    peak_process_rss_bytes: int

    disk_read_mib_per_second: float | None
    disk_write_mib_per_second: float | None

    def to_dict(self):

        data = asdict(self)

        data["total_ram_mib"] = (
            self.total_ram_bytes / MIB
        )

        data["available_ram_mib"] = (
            self.available_ram_bytes / MIB
        )

        data["process_rss_mib"] = (
            self.process_rss_bytes / MIB
        )

        data["peak_process_rss_mib"] = (
            self.peak_process_rss_bytes / MIB
        )

        return data


# ============================================================
# ADVANCED RESOURCE MONITOR
# ============================================================

class ResourceMonitor:

    def __init__(self, interval=1.0):

        interval = float(interval)

        if not math.isfinite(interval) or interval <= 0:
            raise ValueError(
                "Sampling interval must be finite and positive."
            )

        self.interval = interval

        self.process = psutil.Process()

        self.logical_cpu_cores = (
            psutil.cpu_count(logical=True) or 1
        )

        self.physical_cpu_cores = (
            psutil.cpu_count(logical=False)
            or self.logical_cpu_cores
        )

        self.stop_event = threading.Event()
        self.sample_event = threading.Event()

        self.lock = threading.Lock()
        self.lifecycle_lock = threading.Lock()

        self.thread = None

        self._latest_snapshot = None
        self._error = None

        self._sample_count = 0
        self._peak_rss = 0

        self._start_time = None

    # --------------------------------------------------------
    # Utility functions
    # --------------------------------------------------------

    @staticmethod
    def _clamp_percent(value):

        return max(
            0.0,
            min(100.0, float(value))
        )

    @staticmethod
    def _get_disk_counters():

        try:
            return psutil.disk_io_counters()

        except (OSError, psutil.Error):
            return None

    # --------------------------------------------------------
    # Resource sampling
    # --------------------------------------------------------

    def _collect_sample(
        self,
        previous_disk,
        previous_time
    ):

        current_time = time.monotonic()

        elapsed = max(
            current_time - previous_time,
            0.000001
        )

        system_cpu = self._clamp_percent(
            psutil.cpu_percent(interval=None)
        )

        process_cpu = max(
            0.0,
            self.process.cpu_percent(interval=None)
        )

        normalized_process_cpu = self._clamp_percent(
            process_cpu / self.logical_cpu_cores
        )

        competing_cpu = self._clamp_percent(
            system_cpu - normalized_process_cpu
        )

        memory = psutil.virtual_memory()

        process_rss = self.process.memory_info().rss

        current_disk = self._get_disk_counters()

        disk_read_rate = None
        disk_write_rate = None

        if (
            previous_disk is not None
            and current_disk is not None
        ):

            read_difference = (
                current_disk.read_bytes
                - previous_disk.read_bytes
            )

            write_difference = (
                current_disk.write_bytes
                - previous_disk.write_bytes
            )

            if read_difference >= 0:

                disk_read_rate = (
                    read_difference / elapsed / MIB
                )

            if write_difference >= 0:

                disk_write_rate = (
                    write_difference / elapsed / MIB
                )

        with self.lock:

            self._peak_rss = max(
                self._peak_rss,
                process_rss
            )

            snapshot = ResourceSnapshot(

                timestamp=time.time(),

                elapsed_seconds=(
                    current_time - self._start_time
                ),

                physical_cpu_cores=(
                    self.physical_cpu_cores
                ),

                logical_cpu_cores=(
                    self.logical_cpu_cores
                ),

                system_cpu_percent=system_cpu,

                process_cpu_percent=process_cpu,

                normalized_process_cpu_percent=(
                    normalized_process_cpu
                ),

                competing_cpu_percent=competing_cpu,

                total_ram_bytes=memory.total,

                available_ram_bytes=memory.available,

                system_memory_percent=(
                    memory.percent
                ),

                process_rss_bytes=process_rss,

                peak_process_rss_bytes=(
                    self._peak_rss
                ),

                disk_read_mib_per_second=(
                    disk_read_rate
                ),

                disk_write_mib_per_second=(
                    disk_write_rate
                )
            )

            self._latest_snapshot = snapshot

            self._sample_count += 1

        self.sample_event.set()

        return current_disk, current_time

    # --------------------------------------------------------
    # Background monitoring thread
    # --------------------------------------------------------

    def _monitor(self):

        try:

            # Prime CPU counters.
            # The initial non-blocking CPU readings
            # are not reliable measurements.

            psutil.cpu_percent(interval=None)

            self.process.cpu_percent(interval=None)

            previous_disk = self._get_disk_counters()

            previous_time = time.monotonic()

            while not self.stop_event.wait(
                self.interval
            ):

                previous_disk, previous_time = (
                    self._collect_sample(
                        previous_disk,
                        previous_time
                    )
                )

        except Exception as error:

            with self.lock:
                self._error = error

            self.stop_event.set()

        finally:

            self.sample_event.set()

    # --------------------------------------------------------
    # Start monitoring
    # --------------------------------------------------------

    def start(self):

        with self.lifecycle_lock:

            if self.thread is not None:

                raise RuntimeError(
                    "Resource monitor is already started."
                )

            self.stop_event.clear()
            self.sample_event.clear()

            with self.lock:

                self._latest_snapshot = None
                self._error = None

                self._sample_count = 0

                self._peak_rss = (
                    self.process.memory_info().rss
                )

                self._start_time = time.monotonic()

            self.thread = threading.Thread(

                target=self._monitor,

                name="OptiCompress-ResourceMonitor",

                daemon=True
            )

            try:

                self.thread.start()

            except Exception:

                self.thread = None

                raise

    # --------------------------------------------------------
    # Wait for first valid sample
    # --------------------------------------------------------

    def wait_for_first_sample(self, timeout=None):

        if timeout is None:

            timeout = max(
                5.0,
                self.interval * 3
            )

        if not self.sample_event.wait(timeout):

            raise TimeoutError(
                "Resource monitor did not produce a sample."
            )

        snapshot = self.get_snapshot()

        if snapshot is None:

            raise RuntimeError(
                "Resource monitor stopped before sampling."
            )

        return snapshot

    # --------------------------------------------------------
    # Retrieve latest resource measurements
    # --------------------------------------------------------

    def get_snapshot(self):

        with self.lock:

            if self._error is not None:

                raise RuntimeError(
                    "Resource monitoring failed."
                ) from self._error

            return self._latest_snapshot

    def snapshot(self):

        current = self.get_snapshot()

        if current is None:
            return None

        return current.to_dict()

    @property
    def sample_count(self):

        with self.lock:
            return self._sample_count

    @property
    def is_running(self):

        with self.lifecycle_lock:

            return (
                self.thread is not None
                and self.thread.is_alive()
            )

    # --------------------------------------------------------
    # Stop monitoring
    # --------------------------------------------------------

    def stop(self, timeout=5.0):

        timeout = float(timeout)

        if not math.isfinite(timeout) or timeout <= 0:

            raise ValueError(
                "Stop timeout must be finite and positive."
            )

        with self.lifecycle_lock:

            if self.thread is None:

                raise RuntimeError(
                    "Resource monitor has not been started."
                )

            self.stop_event.set()

            self.thread.join(timeout=timeout)

            if self.thread.is_alive():

                raise TimeoutError(
                    "Resource monitor shutdown timed out."
                )

            self.thread = None

        return self.get_snapshot()