
import threading
import time


DEFAULT_MEMORY_BUDGET = 16 * 1024 * 1024


def compression_bound(size):
    """
    Conservative Zstandard compressed-size bound.
    """
    if size < 0:
        raise ValueError("Size cannot be negative.")

    extra = (
        ((128 * 1024) - size) >> 11
        if size < 128 * 1024
        else 0
    )

    return size + (size >> 8) + extra


def chunk_reservation_size(chunk_size):
    """
    Reserve space for input and maximum compressed output.
    """
    if chunk_size <= 0:
        raise ValueError("Chunk size must be positive.")

    return chunk_size + compression_bound(chunk_size)


class MemoryManager:
    """
    Thread-safe byte-based memory reservation manager.

    The hard budget remains fixed.
    The admission limit can change during execution.

    Controls managed buffers, not total process RAM.
    """

    def __init__(self, budget_bytes):

        if budget_bytes <= 0:
            raise ValueError(
                "Memory budget must be positive."
            )

        self.budget_bytes = budget_bytes

        self._admission_limit = budget_bytes

        self._used_bytes = 0
        self._peak_bytes = 0
        self._wait_count = 0
        self._wait_time = 0.0
        self._cancelled = False

        self._condition = threading.Condition(
            threading.Lock()
        )

    def set_admission_limit(self, limit_bytes):
        """
        Change the soft admission limit.

        Existing reservations remain valid.
        """

        if not isinstance(limit_bytes, int):
            raise TypeError(
                "Admission limit must be an integer."
            )

        if not 0 < limit_bytes <= self.budget_bytes:
            raise ValueError(
                "Admission limit must be positive "
                "and cannot exceed the hard budget."
            )

        with self._condition:

            previous_limit = self._admission_limit

            self._admission_limit = limit_bytes

            self._condition.notify_all()

            return previous_limit

    def reset_admission_limit(self):
        """
        Restore admission capacity to the hard budget.
        """

        return self.set_admission_limit(
            self.budget_bytes
        )

    def reserve(self, amount):

        if amount <= 0:
            raise ValueError(
                "Reservation must be positive."
            )

        if amount > self.budget_bytes:
            raise ValueError(
                "Memory budget is too small for one chunk."
            )

        with self._condition:

            wait_start = None

            try:

                while (
                    self._used_bytes + amount
                    > self._admission_limit
                    and not self._cancelled
                ):

                    if wait_start is None:

                        wait_start = time.perf_counter()

                        self._wait_count += 1

                    self._condition.wait()

                if self._cancelled:
                    raise RuntimeError(
                        "Memory reservation cancelled."
                    )

                self._used_bytes += amount

                self._peak_bytes = max(
                    self._peak_bytes,
                    self._used_bytes
                )

            finally:

                if wait_start is not None:

                    self._wait_time += (
                        time.perf_counter() - wait_start
                    )

    def try_reserve(self, amount):
        """
        Attempt a reservation without blocking.

        Returns False when admission capacity
        is currently insufficient.
        """

        if amount <= 0:
            raise ValueError(
                "Reservation must be positive."
            )

        if amount > self.budget_bytes:
            raise ValueError(
                "Memory budget is too small for one chunk."
            )

        with self._condition:

            if self._cancelled:
                raise RuntimeError(
                    "Memory reservation cancelled."
                )

            if (
                self._used_bytes + amount
                > self._admission_limit
            ):
                return False

            self._used_bytes += amount

            self._peak_bytes = max(
                self._peak_bytes,
                self._used_bytes
            )

            return True

    def release(self, amount):

        if amount <= 0:
            raise ValueError(
                "Release amount must be positive."
            )

        with self._condition:

            if amount > self._used_bytes:
                raise RuntimeError(
                    "Cannot release unreserved memory."
                )

            self._used_bytes -= amount

            self._condition.notify_all()

    def cancel(self):
        """
        Wake blocked threads during cancellation
        or failure.
        """

        with self._condition:

            self._cancelled = True

            self._condition.notify_all()

    def snapshot(self):

        with self._condition:

            return {
                "budget_bytes":
                    self.budget_bytes,

                "admission_limit_bytes":
                    self._admission_limit,

                "used_bytes":
                    self._used_bytes,

                "peak_bytes":
                    self._peak_bytes,

                "available_bytes":
                    self.budget_bytes - self._used_bytes,

                "admission_available_bytes":
                    max(
                        0,
                        self._admission_limit
                        - self._used_bytes
                    ),

                "above_admission_limit":
                    self._used_bytes
                    > self._admission_limit,

                "wait_count":
                    self._wait_count,

                "wait_time":
                    self._wait_time
            }
