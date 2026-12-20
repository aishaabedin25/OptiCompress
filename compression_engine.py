import math
import queue
import threading
import time

import zstandard as zstd

from models import CompressionJob, JobState
from scheduler import JobScheduler
from memory_manager import (
    MemoryManager,
    chunk_reservation_size,
    DEFAULT_MEMORY_BUDGET
)
from output_writer import OrderedOutputWriter


class CompressionEngine:

    def __init__(
        self,
        workers=4,
        memory_budget=DEFAULT_MEMORY_BUDGET,
        policy="resource-aware",
        aging_threshold=5.0,
        max_inflight_per_job=None,
        shutdown_timeout=5.0
    ):

        if not 1 <= workers <= 32:
            raise ValueError(
                "Worker count must be between 1 and 32."
            )

        if not math.isfinite(shutdown_timeout) or shutdown_timeout <= 0:
            raise ValueError("Shutdown timeout must be finite and positive.")

        self.shutdown_timeout = shutdown_timeout
        self.shutdown_incomplete = False
        self.cleanup_errors = []

        self._control_lock = threading.Lock()
        self._worker_condition = threading.Condition()
        self._active_worker_limit = workers
        self._active_workers = 0
        self._busy_workers = 0
        self._minimum_admission = 1
        self.workers = workers
        self.max_inflight = workers * 2

        # Default: let one job use the whole worker pool. A smaller fixed
        # limit (previously 2) left workers idle for single-file jobs.
        if max_inflight_per_job is None:
            max_inflight_per_job = self.max_inflight

        self.memory_manager = MemoryManager(
            memory_budget
        )

        self.scheduler = JobScheduler(
            policy=policy,
            aging_threshold=aging_threshold,
            max_inflight_per_job=max_inflight_per_job
        )

        self.task_queue = queue.Queue(
            maxsize=self.max_inflight
        )

        self.result_queue = queue.Queue(
            maxsize=self.max_inflight
        )

        self.slots = threading.BoundedSemaphore(
            self.max_inflight
        )

        self.stop_event = threading.Event()
        self.wake_event = threading.Event()

        self.error_lock = threading.Lock()
        self.lifecycle_lock = threading.Lock()

        self.errors = []

        self.worker_threads = []
        self.producer_thread = None
        self.writer_thread = None

        self._started = False
        self._accepting_jobs = True

        self._sentinel = object()

        # Output files owned by the writer thread.
        self._outputs = {}

        # Paths created by this engine.
        self._created_outputs = {}

        # Reservations for chunks awaiting ordered writing.
        self._pending_metadata = {}

    def submit_job(
        self,
        input_path,
        output_path,
        chunk_size=1024 * 1024,
        level=3
    ):

        job = CompressionJob(
            input_path=input_path,
            output_path=output_path,
            chunk_size=chunk_size,
            level=level
        )

        required = chunk_reservation_size(
            chunk_size
        )

        if required > self.memory_manager.budget_bytes:
            raise ValueError(
                "Memory budget is too small for one chunk. "
                f"Required: {required} bytes."
            )

        with self.lifecycle_lock:

            if (
                not self._accepting_jobs
                or self.stop_event.is_set()
            ):
                raise RuntimeError(
                    "Engine is not accepting new jobs."
                )

            with self._control_lock:
                job_id = self.scheduler.add_job(job)
                self._minimum_admission = max(self._minimum_admission, required)
                current = self.memory_manager.snapshot()["admission_limit_bytes"]
                if current < self._minimum_admission:
                    self.memory_manager.set_admission_limit(self._minimum_admission)

            self.wake_event.set()

        return job_id

    def set_worker_limit(self, limit):
        if type(limit) is not int or not 1 <= limit <= self.workers:
            raise ValueError("Worker limit must be between 1 and pool size.")
        with self._worker_condition:
            previous = self._active_worker_limit
            self._active_worker_limit = limit
            self._worker_condition.notify_all()
            return previous

    def set_admission_limit(self, limit_bytes):
        if type(limit_bytes) is not int:
            raise TypeError("Admission limit must be an integer.")
        with self._control_lock:
            if limit_bytes < self._minimum_admission:
                raise ValueError("Admission limit cannot fit the largest submitted chunk.")
            previous = self.memory_manager.set_admission_limit(limit_bytes)
        self.wake_event.set()
        return previous

    def _acquire_worker(self):
        with self._worker_condition:
            while not self.stop_event.is_set():
                if self._active_workers < self._active_worker_limit:
                    try:
                        task = self.task_queue.get_nowait()
                    except queue.Empty:
                        pass
                    else:
                        self._active_workers += 1
                        return task
                self._worker_condition.wait()
            return None

    def _release_worker(self):
        with self._worker_condition:
            self._active_workers -= 1
            self._worker_condition.notify_all()

    def snapshot(self):
        with self._worker_condition:
            active = self._busy_workers
            occupied = self._active_workers
            limit = self._active_worker_limit
        with self._control_lock:
            minimum = self._minimum_admission

        return {
            "workers": self.workers,
            "active_workers": active,
            "occupied_worker_slots": occupied,
            "active_worker_limit": limit,
            "minimum_admission_bytes": minimum,
            "shutdown_incomplete": self.shutdown_incomplete,
            "cleanup_errors": list(self.cleanup_errors),
            "max_inflight": self.max_inflight,
            "policy": self.scheduler.policy,
            "memory": self.memory_manager.snapshot(),
            "jobs": self.scheduler.snapshot(),
            "task_queue_size": self.task_queue.qsize(),
            "result_queue_size": self.result_queue.qsize()
        }

    def _record_error(self, error):

        with self.error_lock:

            if not self.errors:
                self.errors.append(error)

        self.cancel()

    def _check_error(self):

        with self.error_lock:
            error = self.errors[0] if self.errors else None

        if error is not None:
            raise error

        if self.stop_event.is_set():
            raise RuntimeError(
                "Compression engine cancelled."
            )

    def _safe_put(self, target_queue, item):

        while not self.stop_event.is_set():

            try:
                target_queue.put(item, timeout=0.1)
                if target_queue is self.task_queue:
                    with self._worker_condition:
                        self._worker_condition.notify_all()
                return True

            except queue.Full:
                continue

        return False

    def _safe_get(self, target_queue):

        while not self.stop_event.is_set():

            try:
                return target_queue.get(timeout=0.1)

            except queue.Empty:
                continue

        return self._sentinel

    def _release_resources(self, reservation):

        self.memory_manager.release(reservation)
        self.slots.release()
        self.wake_event.set()

    def _producer(self):

        current_job = None

        try:

            while not self.stop_event.is_set():

                self.wake_event.clear()

                with self.lifecycle_lock:
                    accepting = self._accepting_jobs

                if (
                    not accepting
                    and self.scheduler.all_finished()
                ):
                    break

                if not self.slots.acquire(timeout=0.1):
                    continue

                # Only the producer reserves memory. Serialize selection and
                # reservation with admission-limit updates.
                with self._control_lock:
                    available = self.memory_manager.snapshot()["admission_available_bytes"]
                    selected = self.scheduler.dispatch_next(available_bytes=available)
                    if selected is not None:
                        job, chunk_index = selected
                        current_job = job.job_id
                        reservation = chunk_reservation_size(job.chunk_size)
                        try:
                            if not self.memory_manager.try_reserve(reservation):
                                raise RuntimeError("Admission changed during dispatch.")
                        except BaseException:
                            self.slots.release()
                            raise

                if selected is None:
                    self.slots.release()
                    self.wake_event.wait(timeout=0.1)
                    continue

                try:

                    offset = (
                        chunk_index * job.chunk_size
                    )

                    expected_size = min(
                        job.chunk_size,
                        max(0, job.file_size - offset)
                    )

                    with job.input_path.open("rb") as source:

                        source.seek(offset)

                        chunk_data = source.read(
                            expected_size
                        )

                    if len(chunk_data) != expected_size:
                        raise RuntimeError(
                            "Input file size changed "
                            "during compression."
                        )

                except BaseException:

                    self._release_resources(
                        reservation
                    )

                    raise

                task = (
                    job.job_id,
                    chunk_index,
                    chunk_data,
                    job.level,
                    reservation,
                    job.output_path,
                    job.total_chunks
                )

                if not self._safe_put(
                    self.task_queue,
                    task
                ):

                    del task
                    del chunk_data

                    self._release_resources(
                        reservation
                    )

                    break

                del task
                del chunk_data

                current_job = None

            if not self.stop_event.is_set():

                for _ in range(self.workers):

                    if not self._safe_put(
                        self.task_queue,
                        self._sentinel
                    ):
                        break

        except BaseException as error:

            if not self.stop_event.is_set():

                if current_job is not None:
                    self.scheduler.fail_job(
                        current_job,
                        error
                    )

                self._record_error(error)

    def _compression_worker(self):

        current_job = None

        compressor = None
        current_level = None

        try:

            while not self.stop_event.is_set():

                task = self._acquire_worker()
                if task is None:
                    break
                try:

                    if task is self._sentinel:
                        break

                    (
                        job_id,
                        chunk_index,
                        chunk_data,
                        level,
                        reservation,
                        output_path,
                        total_chunks
                    ) = task

                    current_job = job_id

                    with self._worker_condition:
                        self._busy_workers += 1
                    try:
                        # Each worker owns its compression context.
                        if (
                            compressor is None
                            or current_level != level
                        ):

                            compressor = zstd.ZstdCompressor(
                                level=level,
                                threads=0,
                                write_checksum=True
                            )

                            current_level = level

                        original_bytes = len(chunk_data)

                        compressed_data = compressor.compress(
                            chunk_data
                        )

                    finally:
                        with self._worker_condition:
                            self._busy_workers -= 1

                    del chunk_data
                    del task

                    result = (
                        job_id,
                        chunk_index,
                        compressed_data,
                        original_bytes,
                        reservation,
                        output_path,
                        total_chunks
                    )

                    if not self._safe_put(
                        self.result_queue,
                        result
                    ):
                        break

                    del compressed_data
                    del result

                    current_job = None
                finally:
                    self._release_worker()

        except BaseException as error:

            if not self.stop_event.is_set():

                if current_job is not None:
                    self.scheduler.fail_job(
                        current_job,
                        error
                    )

                self._record_error(error)

    def _writer(self):

        current_job = None

        try:

            while not self.stop_event.is_set():

                result = self._safe_get(
                    self.result_queue
                )

                if result is self._sentinel:
                    break

                (
                    job_id,
                    chunk_index,
                    compressed_data,
                    original_bytes,
                    reservation,
                    output_path,
                    total_chunks
                ) = result

                current_job = job_id

                # Create a separate ordered writer
                # for each compression job.
                if job_id not in self._outputs:

                    destination = output_path.open("xb")

                    self._created_outputs[
                        job_id
                    ] = output_path

                    self._outputs[job_id] = (
                        destination,
                        OrderedOutputWriter(destination)
                    )

                    self._pending_metadata[job_id] = {}

                destination, writer = self._outputs[
                    job_id
                ]

                metadata = self._pending_metadata[
                    job_id
                ]

                metadata[chunk_index] = (
                    original_bytes,
                    len(compressed_data),
                    reservation
                )

                first_index = writer.next_index

                written_count = writer.submit(
                    chunk_index,
                    compressed_data
                )

                del compressed_data
                del result

                # Release each reservation only after
                # its corresponding chunk is written.
                for index in range(
                    first_index,
                    first_index + written_count
                ):

                    (
                        original_size,
                        compressed_size,
                        reserved_bytes
                    ) = metadata.pop(index)

                    self.scheduler.complete_chunk(
                        job_id,
                        original_size,
                        compressed_size
                    )

                    self._release_resources(
                        reserved_bytes
                    )

                if writer.next_index == total_chunks:

                    writer.finish(total_chunks)

                    destination.close()

                    del self._outputs[job_id]
                    del self._pending_metadata[job_id]

                    self.scheduler.complete_job(
                        job_id
                    )

                    self.wake_event.set()

                current_job = None

        except BaseException as error:

            if not self.stop_event.is_set():

                if current_job is not None:
                    self.scheduler.fail_job(
                        current_job,
                        error
                    )

                self._record_error(error)

    def start(self):

        with self.lifecycle_lock:

            if self._started:
                raise RuntimeError(
                    "Engine has already been started."
                )

            if self.stop_event.is_set():
                raise RuntimeError(
                    "Cancelled engine cannot be started."
                )

            self._started = True

        try:

            self.writer_thread = threading.Thread(
                target=self._writer,
                name="OptiCompress-Engine-Writer"
            )

            self.writer_thread.start()

            for index in range(self.workers):

                thread = threading.Thread(
                    target=self._compression_worker,
                    name=(
                        f"OptiCompress-Engine-Worker-"
                        f"{index + 1}"
                    )
                )

                thread.start()

                self.worker_threads.append(thread)

            self.producer_thread = threading.Thread(
                target=self._producer,
                name="OptiCompress-Engine-Producer"
            )

            self.producer_thread.start()

        except BaseException as error:

            self._record_error(error)
            self._shutdown(error)

            raise

    def close_submissions(self):

        with self.lifecycle_lock:
            self._accepting_jobs = False

        self.wake_event.set()

    def cancel(self):

        self.stop_event.set()
        with self._worker_condition:
            self._worker_condition.notify_all()
        self.memory_manager.cancel()
        self.wake_event.set()

        with self.lifecycle_lock:
            self._accepting_jobs = False

    def _pipeline_threads(self):
        return [
            thread for thread in [
                self.producer_thread,
                *self.worker_threads,
                self.writer_thread
            ]
            if thread is not None and thread.ident is not None
        ]

    def _wait_for_thread(self, thread):
        # No execution deadline for healthy compression.
        while thread.is_alive():
            self._check_error()
            thread.join(timeout=0.1)
        self._check_error()

    def _join_threads(self):
        # One shared deadline for cooperative shutdown.
        deadline = time.monotonic() + self.shutdown_timeout
        threads = self._pipeline_threads()
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(timeout=max(0, deadline - time.monotonic()))
        return [thread.name for thread in threads if thread.is_alive()]

    def _shutdown(self, primary_error=None):
        self.cancel()
        alive = self._join_threads()
        self.shutdown_incomplete = bool(alive)
        if alive:
            # Live threads may still own buffers or file handles.
            error = TimeoutError(
                "Shutdown incomplete; live threads: " + ", ".join(alive)
            )
            if primary_error is not None:
                primary_error.add_note(str(error))
                raise error from primary_error
            raise error

        self._cleanup()
        if self.cleanup_errors:
            message = "Cleanup errors: " + "; ".join(self.cleanup_errors)
            if primary_error is not None:
                primary_error.add_note(message)
            else:
                raise RuntimeError(message)

    @staticmethod
    def _clear_queue(target_queue):

        while True:

            try:
                target_queue.get_nowait()

            except queue.Empty:
                break

    def _cleanup(self):
        # Only called after all pipeline threads have terminated.
        self.cleanup_errors = []

        def attempt(label, operation):
            try:
                operation()
                return True
            except Exception as error:
                self.cleanup_errors.append(
                    f"{label}: {type(error).__name__}: {error}"
                )
                return False

        for job_id, (destination, writer) in list(self._outputs.items()):
            closed = attempt(f"Close output {job_id}", destination.close)
            attempt(f"Clear writer {job_id}", writer.pending_chunks.clear)
            if closed:
                del self._outputs[job_id]

        self._pending_metadata.clear()
        attempt("Clear task queue", lambda: self._clear_queue(self.task_queue))
        attempt("Clear result queue", lambda: self._clear_queue(self.result_queue))

        def release_remaining():
            remaining = self.memory_manager.snapshot()["used_bytes"]
            if remaining:
                self.memory_manager.release(remaining)

        attempt("Release managed reservations", release_remaining)
        attempt("Close scheduler", self.scheduler.close)

        jobs = {job["job_id"]: job for job in self.scheduler.snapshot()}
        for job_id, path in list(self._created_outputs.items()):
            if jobs[job_id]["state"] != JobState.COMPLETED.value:
                if attempt(f"Delete incomplete output {path}",
                           lambda: path.unlink(missing_ok=True)):
                    del self._created_outputs[job_id]

    def wait(self):

        if not self._started:
            raise RuntimeError(
                "Engine has not been started."
            )

        self.close_submissions()

        primary_error = None
        try:

            self._wait_for_thread(self.producer_thread)

            self._check_error()

            for thread in self.worker_threads:
                self._wait_for_thread(thread)

            self._check_error()

            if not self._safe_put(
                self.result_queue,
                self._sentinel
            ):
                self._check_error()

            self._wait_for_thread(self.writer_thread)

            self._check_error()

            if not self.scheduler.all_finished():
                raise RuntimeError(
                    "Engine stopped with unfinished jobs."
                )

            if self.memory_manager.snapshot()[
                "used_bytes"
            ] != 0:

                raise RuntimeError(
                    "Unreleased memory reservations."
                )

        except BaseException as error:
            primary_error = error
            raise

        finally:
            self._shutdown(primary_error)

        return self.snapshot()

    def run(self):

        self.close_submissions()
        self.start()

        return self.wait()
