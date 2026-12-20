
import time

import pytest

from models import CompressionJob, JobState
from scheduler import JobScheduler
from memory_manager import chunk_reservation_size


def create_job(tmp_path, name, size, chunk_size=1024):

    source = tmp_path / f"{name}.txt"
    output = tmp_path / f"{name}.zst"

    source.write_bytes(b"A" * size)

    return CompressionJob(
        input_path=source,
        output_path=output,
        chunk_size=chunk_size
    )


def test_initial_state(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "initial", 4096)

    assert job.state == JobState.NEW

    scheduler.add_job(job)

    assert job.state == JobState.READY
    assert job.total_chunks == 4
    assert job.progress == 0


def test_fcfs(tmp_path):

    scheduler = JobScheduler(policy="fcfs")

    large = create_job(tmp_path, "large", 8192)
    small = create_job(tmp_path, "small", 1024)

    scheduler.add_job(large)
    scheduler.add_job(small)

    selected, index = scheduler.dispatch_next()

    assert selected.job_id == large.job_id
    assert index == 0


def test_sjf(tmp_path):

    scheduler = JobScheduler(policy="sjf")

    large = create_job(tmp_path, "large", 8192)
    small = create_job(tmp_path, "small", 1024)

    scheduler.add_job(large)
    scheduler.add_job(small)

    selected, index = scheduler.dispatch_next()

    assert selected.job_id == small.job_id
    assert index == 0


def test_resource_aware(tmp_path):

    scheduler = JobScheduler(
        policy="resource-aware"
    )

    large = create_job(tmp_path, "large", 8192)
    small = create_job(tmp_path, "small", 1024)

    scheduler.add_job(large)
    scheduler.add_job(small)

    selected, _ = scheduler.dispatch_next()

    assert selected.job_id == small.job_id


def test_resource_eligibility(tmp_path):

    scheduler = JobScheduler()

    large = create_job(
        tmp_path, "large", 8192, 4096
    )

    small = create_job(
        tmp_path, "small", 1024, 1024
    )

    scheduler.add_job(large)
    scheduler.add_job(small)

    available = chunk_reservation_size(1024)

    selected, _ = scheduler.dispatch_next(
        available_bytes=available
    )

    assert selected.job_id == small.job_id


def test_insufficient_memory(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "memory", 4096)

    scheduler.add_job(job)

    assert scheduler.dispatch_next(
        available_bytes=1
    ) is None

    assert job.chunks_dispatched == 0


def test_aging(tmp_path):

    scheduler = JobScheduler(
        policy="resource-aware",
        aging_threshold=0.05
    )

    large = create_job(tmp_path, "large", 8192)
    scheduler.add_job(large)

    time.sleep(0.08)

    small = create_job(tmp_path, "small", 1024)
    scheduler.add_job(small)

    selected, _ = scheduler.dispatch_next()

    assert selected.job_id == large.job_id


def test_inflight_limit(tmp_path):

    scheduler = JobScheduler(
        max_inflight_per_job=2
    )

    job = create_job(tmp_path, "limit", 8192)

    scheduler.add_job(job)

    assert scheduler.dispatch_next() is not None
    assert scheduler.dispatch_next() is not None

    assert scheduler.dispatch_next() is None
    assert job.inflight_chunks == 2


def test_chunk_completion(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "chunk", 4096)

    scheduler.add_job(job)

    scheduler.dispatch_next()

    assert job.state == JobState.RUNNING

    scheduler.complete_chunk(
        job.job_id,
        original_bytes=1024,
        compressed_bytes=100
    )

    assert job.chunks_completed == 1
    assert job.bytes_processed == 1024
    assert job.progress == 25.0
    assert job.state == JobState.READY


def test_job_completion(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "complete", 2048)

    scheduler.add_job(job)

    for _ in range(2):

        scheduler.dispatch_next()

        scheduler.complete_chunk(
            job.job_id,
            original_bytes=1024,
            compressed_bytes=100
        )

    scheduler.complete_job(job.job_id)

    assert job.state == JobState.COMPLETED
    assert job.progress == 100.0
    assert job.compressed_size == 200
    assert scheduler.all_finished()


def test_premature_completion(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "unfinished", 4096)

    scheduler.add_job(job)

    with pytest.raises(RuntimeError):
        scheduler.complete_job(job.job_id)


def test_scheduling_metrics(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "metrics", 1024)

    scheduler.add_job(job)

    time.sleep(0.02)

    scheduler.dispatch_next()

    scheduler.complete_chunk(
        job.job_id, 1024, 100
    )

    scheduler.complete_job(job.job_id)

    assert job.response_time > 0
    assert job.waiting_time > 0
    assert job.turnaround_time >= job.response_time
    assert job.execution_time >= 0


def test_cancel_job(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "cancel", 4096)

    scheduler.add_job(job)
    scheduler.cancel_job(job.job_id)

    assert job.state == JobState.CANCELLED
    assert scheduler.dispatch_next() is None
    assert scheduler.all_finished()


def test_failed_job(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "failure", 4096)

    scheduler.add_job(job)

    scheduler.fail_job(
        job.job_id,
        "Simulated worker failure"
    )

    assert job.state == JobState.FAILED
    assert job.error_message == "Simulated worker failure"
    assert scheduler.all_finished()


def test_duplicate_job(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "duplicate", 1024)

    scheduler.add_job(job)

    with pytest.raises(ValueError):
        scheduler.add_job(job)


def test_duplicate_output(tmp_path):

    scheduler = JobScheduler()

    first = create_job(tmp_path, "first", 1024)
    second = create_job(tmp_path, "second", 1024)

    second.output_path = first.output_path

    scheduler.add_job(first)

    with pytest.raises(ValueError):
        scheduler.add_job(second)


def test_new_job_arrival(tmp_path):

    scheduler = JobScheduler(
        policy="resource-aware"
    )

    large = create_job(tmp_path, "large", 8192)

    scheduler.add_job(large)

    selected, _ = scheduler.dispatch_next()

    assert selected.job_id == large.job_id

    small = create_job(tmp_path, "small", 1024)

    scheduler.add_job(small)

    selected, _ = scheduler.dispatch_next()

    assert selected.job_id == small.job_id


def test_scheduler_close(tmp_path):

    scheduler = JobScheduler()

    job = create_job(tmp_path, "close", 4096)

    scheduler.add_job(job)
    scheduler.close()

    assert job.state == JobState.CANCELLED
    assert scheduler.dispatch_next() is None

    new_job = create_job(tmp_path, "new", 1024)

    with pytest.raises(RuntimeError):
        scheduler.add_job(new_job)


@pytest.mark.parametrize(
    "policy",
    ["invalid", "", "round-robin"]
)
def test_invalid_policy(policy):

    with pytest.raises(ValueError):
        JobScheduler(policy=policy)

