import math
import threading
import time

from resource_monitor import ResourceMonitor


MIB = 1024 * 1024


class AdaptiveController:
    """
    Resource-aware adaptive optimization controller.

    Dynamically adjusts worker concurrency and
    memory admission using real system measurements.

    With auto_tune=True the controller also searches for
    the best worker count while compression is running:

    1. Start with a few workers and double them while
       measured throughput keeps improving.
    2. When more workers stop helping, step back and
       binary-search between the last good and bad counts.
    3. When other programs need the CPU, shrink to the
       cores that are still free, then search again later.
    """

    def __init__(
        self,
        engine,
        interval=1.0,
        cooldown=3.0,
        high_cpu=75.0,
        low_cpu=40.0,
        low_ram=512 * MIB,
        recovery_ram=1024 * MIB,
        throughput_tolerance=0.05,
        auto_tune=False,
        start_workers=None,
        minimum_gain=0.05,
        retune_after=15.0
    ):

        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("Invalid sampling interval.")

        if not math.isfinite(cooldown) or cooldown <= 0:
            raise ValueError("Invalid cooldown.")

        if not 0 <= low_cpu < high_cpu <= 100:
            raise ValueError("Invalid CPU thresholds.")

        if not 0 < low_ram < recovery_ram:
            raise ValueError("Invalid RAM thresholds.")

        if not 0 <= throughput_tolerance < 1:
            raise ValueError("Invalid throughput tolerance.")

        if not 0 <= minimum_gain < 1:
            raise ValueError("Invalid minimum gain.")

        if not math.isfinite(retune_after) or retune_after <= 0:
            raise ValueError("Invalid retune delay.")

        if start_workers is not None and not (
            1 <= start_workers <= engine.workers
        ):
            raise ValueError("Invalid starting worker count.")

        self.engine = engine

        self.auto_tune = auto_tune
        self.start_workers = start_workers
        self.minimum_gain = minimum_gain
        self.retune_after = retune_after

        self.interval = interval
        self.cooldown = cooldown

        self.high_cpu = high_cpu
        self.low_cpu = low_cpu

        self.low_ram = low_ram
        self.recovery_ram = recovery_ram

        self.throughput_tolerance = throughput_tolerance

        self.monitor = ResourceMonitor(
            interval=interval
        )

        self.stop_event = threading.Event()

        self.lock = threading.Lock()

        self.thread = None

        self.decisions = []
        self.samples = []

        self.error = None

        self._last_change = float("-inf")
        self._previous_time = None
        self._previous_bytes = None

        self._trial = None
        self._cpu_streak = 0

        # Auto-tune search state.
        self._window = None
        self._search_high = None
        self._search_time = float("-inf")

    def _apply(
        self,
        workers,
        admission,
        reason,
        resource,
        throughput,
        now
    ):

        before = self.engine.snapshot()

        old_workers = before["active_worker_limit"]

        old_admission = before["memory"][
            "admission_limit_bytes"
        ]

        workers = max(
            1,
            min(before["workers"], int(workers))
        )

        admission = max(
            before["minimum_admission_bytes"],
            min(
                before["memory"]["budget_bytes"],
                int(admission)
            )
        )

        if (
            workers == old_workers
            and admission == old_admission
        ):
            return None

        self.engine.set_worker_limit(workers)

        self.engine.set_admission_limit(admission)

        after = self.engine.snapshot()

        decision = {
            "timestamp": time.time(),

            "reason": reason,

            "old_workers": old_workers,

            "new_workers":
                after["active_worker_limit"],

            "old_admission_bytes": old_admission,

            "new_admission_bytes":
                after["memory"]["admission_limit_bytes"],

            "competing_cpu_percent":
                resource["competing_cpu_percent"],

            "available_ram_bytes":
                resource["available_ram_bytes"],

            "throughput_mib_per_second":
                throughput
        }

        self.decisions.append(decision)

        self._last_change = now

        # Measure the new limits from a clean window.
        self._window = None

        return decision

    def _cpu_target(self, workers, max_workers, cpu, resource):
        """
        Worker limit to use while other programs need the CPU.
        """

        if not self.auto_tune:

            return max(1, min(workers, max_workers - max(1, math.ceil(max_workers * cpu / 100 / 2))))

        # Auto-tune: fit into the cores that are still free,
        # but keep a small share so compression progresses.
        cores = resource.get("logical_cpu_cores", max_workers)

        free = int(cores * (100 - cpu) / 100)

        floor = max(1, max_workers // 4)

        return min(workers, max(floor, free))

    def _auto_tune(self, state, resource, total_bytes, now):
        """
        Search for the worker count with the best throughput.
        """

        workers = state["active_worker_limit"]
        max_workers = state["workers"]

        admission = state["memory"]["admission_limit_bytes"]
        budget = state["memory"]["budget_bytes"]

        if self._window is None:

            self._window = (now, total_bytes)
            return None

        started, start_bytes = self._window

        elapsed = now - started
        processed = total_bytes - start_bytes

        # Wait until the window holds enough finished chunks
        # for a fair measurement (slow levels need longer).
        chunk_size = max(
            job["chunk_size"] for job in state["jobs"]
        )

        if (
            elapsed < self.cooldown
            or processed < 3 * workers * chunk_size
        ):
            return None

        throughput = processed / elapsed / MIB

        trial = self._trial
        self._trial = None

        # Did the previous increase really help?
        if (
            trial is not None
            and throughput
            < trial["throughput"] * (1 + self.minimum_gain)
        ):

            self._search_high = workers
            self._search_time = now

            return self._apply(
                trial["workers"],
                admission,
                "Auto-tune: no speed gain, stepping back",
                resource,
                throughput,
                now
            )

        # Start a new measurement window.
        self._window = (now, total_bytes)

        if (
            resource["competing_cpu_percent"] > self.low_cpu
            or resource["available_ram_bytes"] < self.recovery_ram
        ):
            return None

        # Restore memory capacity before adding workers.
        if admission < budget:

            return self._apply(
                workers,
                min(budget, admission + state["minimum_admission_bytes"]),
                "Resource headroom available",
                resource,
                throughput,
                now
            )

        # Conditions change, so search again after a while.
        if now - self._search_time >= self.retune_after:
            self._search_high = None

        if workers >= max_workers:
            return None

        if self._search_high is None:
            target = min(max_workers, workers * 2)

        elif self._search_high - workers <= max(1, workers // 2):
            return None  # Best worker count found.

        else:
            target = (workers + self._search_high) // 2

        decision = self._apply(
            target,
            admission,
            "Auto-tune: trying more workers",
            resource,
            throughput,
            now
        )

        if decision is not None:

            self._trial = {
                "workers": workers,
                "throughput": throughput
            }

        return decision

    def evaluate(self, resource, now=None):
        """
        Evaluate one resource sample.

        Also usable independently for deterministic
        automated testing.
        """

        if now is None:
            now = time.monotonic()

        with self.lock:

            state = self.engine.snapshot()

            jobs = state["jobs"]

            total_bytes = sum(
                job["bytes_processed"]
                for job in jobs
            )

            pending = any(
                job["state"] not in (
                    "COMPLETED",
                    "FAILED",
                    "CANCELLED"
                )
                for job in jobs
            )

            throughput = None

            if self._previous_time is not None:

                elapsed = now - self._previous_time

                if elapsed > 0:

                    throughput = max(
                        0,
                        total_bytes - self._previous_bytes
                    ) / elapsed / MIB

            self._previous_time = now
            self._previous_bytes = total_bytes

            workers = state["active_worker_limit"]

            max_workers = state["workers"]

            memory = state["memory"]

            admission = memory[
                "admission_limit_bytes"
            ]

            budget = memory["budget_bytes"]

            minimum = state[
                "minimum_admission_bytes"
            ]

            cpu = resource[
                "competing_cpu_percent"
            ]

            available_ram = resource[
                "available_ram_bytes"
            ]

            self.samples.append({
                "timestamp": time.time(),
                "competing_cpu_percent": cpu,
                "available_ram_bytes": available_ram,
                "active_worker_limit": workers,
                "active_workers": state["active_workers"],
                "admission_limit_bytes": admission,
                "reserved_bytes": memory["used_bytes"],
                "processed_bytes": total_bytes,
                "throughput_mib_per_second": throughput,
                "pending_work": pending
            })

            if not pending:
                self._trial = None
                self._window = None
                return None

            self._cpu_streak = self._cpu_streak + 1 if cpu >= self.high_cpu else 0

            # Respect cooldown between adjustments.
            if now - self._last_change < self.cooldown:
                return None

            # Priority 1: Memory pressure.
            if available_ram < self.low_ram:

                self._trial = None
                self._window = None
                self._search_high = None

                return self._apply(
                    max(1, min(workers, 1 if available_ram < self.low_ram / 4 else max(2, max_workers - 2))),
                    max(minimum, min(admission, minimum if available_ram < self.low_ram / 4 else max(budget * 3 // 4, minimum))),
                    "Low available RAM",
                    resource,
                    throughput,
                    now
                )

            # Priority 2: Competing CPU pressure.
            if cpu >= self.high_cpu:

                self._trial = None
                self._window = None
                self._search_high = None
                if self._cpu_streak < 2:
                    return None

                return self._apply(
                    self._cpu_target(workers, max_workers, cpu, resource),
                    admission,
                    "High competing CPU usage",
                    resource,
                    throughput,
                    now
                )

            # Auto-tune replaces the fixed one-step recovery.
            if self.auto_tune:

                return self._auto_tune(
                    state, resource, total_bytes, now
                )

            # Priority 3: Evaluate a previous increase.
            if self._trial is not None:

                trial = self._trial

                elapsed = now - trial["time"]

                if elapsed > 0:

                    trial_throughput = max(
                        0,
                        total_bytes - trial["bytes"]
                    ) / elapsed / MIB

                    baseline = trial["throughput"]

                    self._trial = None

                    if (
                        baseline is not None
                        and baseline > 0
                        and trial_throughput
                        < baseline * (
                            1 - self.throughput_tolerance
                        )
                    ):

                        return self._apply(
                            trial["workers"],
                            trial["admission"],
                            "Throughput regression: revert increase",
                            resource,
                            trial_throughput,
                            now
                        )

                    # Allow another measurement before
                    # making a further adjustment.
                    self._last_change = now

                    return None

            # Priority 4: Resource recovery.
            if (
                cpu <= self.low_cpu
                and available_ram >= self.recovery_ram
            ):

                new_workers = workers
                new_admission = admission

                # Restore memory capacity gradually.
                if admission < budget:

                    new_admission = min(
                        budget,
                        admission + minimum
                    )

                # Increase concurrency only when
                # memory capacity can support it.
                elif workers < max_workers:

                    new_workers = workers + 1

                decision = self._apply(
                    new_workers,
                    new_admission,
                    "Resource headroom available",
                    resource,
                    throughput,
                    now
                )

                if decision is not None:

                    self._trial = {
                        "time": now,
                        "bytes": total_bytes,
                        "throughput": throughput,
                        "workers": workers,
                        "admission": admission
                    }

                return decision

            # Hysteresis region: retain current limits.
            return None

    def _control_loop(self):

        try:

            last_sample_count = 0

            while not self.stop_event.wait(
                self.interval
            ):

                if self.engine.stop_event.is_set():
                    break

                resource = self.monitor.snapshot()

                count = self.monitor.sample_count

                if (
                    resource is not None
                    and count != last_sample_count
                ):

                    self.evaluate(resource)

                    last_sample_count = count

        except Exception as error:

            if not self.engine.stop_event.is_set():

                with self.lock:
                    self.error = error

            self.stop_event.set()

    def start(self):

        if self.thread is not None:
            raise RuntimeError(
                "Controller is already started."
            )

        self.stop_event.clear()

        with self.lock:

            self.error = None
            self.decisions.clear()
            self.samples.clear()

            self._previous_time = None
            self._previous_bytes = None
            self._last_change = float("-inf")
            self._trial = None
            self._cpu_streak = 0
            self._window = None
            self._search_high = None
            self._search_time = float("-inf")

        if self.auto_tune:

            self.engine.set_worker_limit(
                self.start_workers
                or max(1, self.engine.workers // 4)
            )

        self.monitor.start()

        self.thread = threading.Thread(
            target=self._control_loop,
            name="OptiCompress-AdaptiveController",
            daemon=True
        )

        try:

            self.thread.start()

        except Exception:

            self.thread = None
            self.monitor.stop()

            raise

    def stop(self, timeout=5.0):

        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("Invalid shutdown timeout.")

        if self.thread is None:
            raise RuntimeError(
                "Controller has not been started."
            )

        self.stop_event.set()

        self.thread.join(timeout=timeout)

        if self.thread.is_alive():

            raise TimeoutError(
                "Adaptive controller shutdown timed out."
            )

        self.thread = None

        self.monitor.stop(timeout=timeout)

        if self.error is not None:

            raise RuntimeError(
                "Adaptive controller failed."
            ) from self.error

        return self.snapshot()

    def snapshot(self):

        with self.lock:

            return {
                "decision_count": len(self.decisions),

                "sample_count": len(self.samples),

                "decisions": [
                    dict(item)
                    for item in self.decisions
                ],

                "samples": [
                    dict(item)
                    for item in self.samples
                ],

                "error": (
                    str(self.error)
                    if self.error is not None
                    else None
                )
            }

    def run(self):
        """
        Execute the engine with adaptive monitoring.
        """

        self.start()

        primary_error = None

        try:

            result = self.engine.run()

        except BaseException as error:

            primary_error = error
            raise

        finally:

            try:

                self.stop()

            except Exception as error:

                if primary_error is None:
                    raise

                primary_error.add_note(
                    f"Controller shutdown: {error}"
                )

        result["adaptive"] = self.snapshot()

        return result
