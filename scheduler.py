
import threading
import time

from models import CompressionJob, JobState


class JobScheduler:

    POLICIES = (
        "fcfs",
        "sjf",
        "resource-aware"
    )

    TERMINAL_STATES = (
        JobState.COMPLETED,
        JobState.FAILED,
        JobState.CANCELLED
    )

    def __init__(
        self,
        policy="resource-aware",
        aging_threshold=5.0,
        max_inflight_per_job=2
    ):

        if policy not in self.POLICIES:
            raise ValueError("Invalid scheduling policy.")

        if aging_threshold <= 0:
            raise ValueError(
                "Aging threshold must be positive."
            )

        if max_inflight_per_job <= 0:
            raise ValueError(
                "Inflight limit must be positive."
            )

        self.policy = policy
        self.aging_threshold = aging_threshold
        self.max_inflight_per_job = max_inflight_per_job

        self._jobs = {}
        self._outputs = set()
        self._closed = False

        self._condition = threading.Condition(
            threading.Lock()
        )

    def _update_state(self, job, now):

        if job.state in self.TERMINAL_STATES:
            return

        if job.inflight_chunks > 0:
            new_state = JobState.RUNNING

        elif job.remaining_chunks > 0:
            new_state = JobState.READY

        else:
            new_state = JobState.WAITING

        if job.state == JobState.READY:
            if new_state != JobState.READY:
                if job.ready_since is not None:
                    job.waiting_time += (
                        now - job.ready_since
                    )

                job.ready_since = None

        elif new_state == JobState.READY:
            job.ready_since = now

        job.state = new_state

    def add_job(self, job):

        if not isinstance(job, CompressionJob):
            raise TypeError(
                "Expected a CompressionJob."
            )

        with self._condition:

            if self._closed:
                raise RuntimeError(
                    "Scheduler is closed."
                )

            if job.job_id in self._jobs:
                raise ValueError("Duplicate job ID.")

            if job.state != JobState.NEW:
                raise ValueError(
                    "Only new jobs can be submitted."
                )

            output = job.output_path.resolve()

            if output in self._outputs:
                raise ValueError(
                    "Duplicate output path."
                )

            if output.exists():
                raise FileExistsError(
                    "Output file already exists."
                )

            now = time.monotonic()

            job.arrival_time = now
            job.state = JobState.READY
            job.ready_since = now

            self._jobs[job.job_id] = job
            self._outputs.add(output)

            self._condition.notify_all()

            return job.job_id

    def _eligible_jobs(self, available_bytes):

        from memory_manager import (
            chunk_reservation_size
        )

        eligible = []

        for job in self._jobs.values():

            if job.state in self.TERMINAL_STATES:
                continue

            if job.remaining_chunks <= 0:
                continue

            if (
                job.inflight_chunks
                >= self.max_inflight_per_job
            ):
                continue

            required = chunk_reservation_size(
                job.chunk_size
            )

            if (
                available_bytes is not None
                and required > available_bytes
            ):
                continue

            eligible.append(job)

        return eligible

    def _select_job(self, eligible, now):

        if self.policy == "fcfs":
            return min(
                eligible,
                key=lambda job: job.arrival_time
            )

        if self.policy == "sjf":
            return min(
                eligible,
                key=lambda job: (
                    job.file_size,
                    job.arrival_time
                )
            )

        # Resource-aware scheduling with aging.
        aged_jobs = [
            job for job in eligible
            if (
                job.ready_since is not None
                and now - job.ready_since
                >= self.aging_threshold
            )
        ]

        if aged_jobs:
            return min(
                aged_jobs,
                key=lambda job: job.ready_since
            )

        return min(
            eligible,
            key=lambda job: (
                job.remaining_bytes,
                job.arrival_time
            )
        )

    def dispatch_next(self, available_bytes=None):

        with self._condition:

            if self._closed:
                return None

            eligible = self._eligible_jobs(
                available_bytes
            )

            if not eligible:
                return None

            now = time.monotonic()

            job = self._select_job(
                eligible,
                now
            )

            chunk_index = job.chunks_dispatched

            if job.start_time is None:
                job.start_time = now

            job.chunks_dispatched += 1

            self._update_state(job, now)

            return job, chunk_index

    def complete_chunk(
        self,
        job_id,
        original_bytes,
        compressed_bytes
    ):

        with self._condition:

            job = self._jobs[job_id]

            if job.state in self.TERMINAL_STATES:
                raise RuntimeError(
                    "Job is already terminated."
                )

            if job.inflight_chunks <= 0:
                raise RuntimeError(
                    "No dispatched chunk to complete."
                )

            if (
                original_bytes < 0
                or compressed_bytes < 0
            ):
                raise ValueError(
                    "Byte counts cannot be negative."
                )

            if (
                job.bytes_processed + original_bytes
                > job.file_size
            ):
                raise ValueError(
                    "Processed bytes exceed file size."
                )

            job.chunks_completed += 1
            job.bytes_processed += original_bytes
            job.compressed_size += compressed_bytes

            now = time.monotonic()

            self._update_state(job, now)

            self._condition.notify_all()

    def complete_job(self, job_id):

        with self._condition:

            job = self._jobs[job_id]

            if job.state in self.TERMINAL_STATES:
                raise RuntimeError(
                    "Job is already terminated."
                )

            if (
                job.chunks_completed != job.total_chunks
                or job.bytes_processed != job.file_size
            ):
                raise RuntimeError(
                    "Job still has unfinished work."
                )

            job.state = JobState.COMPLETED
            job.completion_time = time.monotonic()

            self._condition.notify_all()

    def _terminate_job(
        self,
        job,
        state,
        message=None
    ):

        if job.state in self.TERMINAL_STATES:
            return

        now = time.monotonic()

        if job.ready_since is not None:
            job.waiting_time += (
                now - job.ready_since
            )

            job.ready_since = None

        job.state = state
        job.completion_time = now
        job.error_message = message

    def fail_job(self, job_id, error):

        with self._condition:

            self._terminate_job(
                self._jobs[job_id],
                JobState.FAILED,
                str(error)
            )

            self._condition.notify_all()

    def cancel_job(self, job_id):

        with self._condition:

            self._terminate_job(
                self._jobs[job_id],
                JobState.CANCELLED
            )

            self._condition.notify_all()

    def get_job(self, job_id):

        with self._condition:
            return self._jobs[job_id].snapshot()

    def snapshot(self):

        with self._condition:

            return [
                job.snapshot()
                for job in self._jobs.values()
            ]

    def all_finished(self):

        with self._condition:

            return all(
                job.state in self.TERMINAL_STATES
                for job in self._jobs.values()
            )

    def close(self):

        with self._condition:

            self._closed = True

            for job in self._jobs.values():
                self._terminate_job(
                    job,
                    JobState.CANCELLED
                )

            self._condition.notify_all()
