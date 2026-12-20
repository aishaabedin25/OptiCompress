import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from uuid import uuid4


class JobState(str, Enum):
    NEW = "NEW"
    READY = "READY"
    RUNNING = "RUNNING"
    WAITING = "WAITING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


@dataclass
class CompressionJob:

    input_path: Path
    output_path: Path

    job_id: str = field(
        default_factory=lambda: uuid4().hex
    )

    chunk_size: int = 1024 * 1024
    level: int = 3

    state: JobState = JobState.NEW

    file_size: int = field(init=False)
    total_chunks: int = field(init=False)

    arrival_time: float = field(
        default_factory=time.monotonic
    )

    start_time: float | None = None
    completion_time: float | None = None

    ready_since: float | None = None
    waiting_time: float = 0.0

    chunks_dispatched: int = 0
    chunks_completed: int = 0
    bytes_processed: int = 0

    compressed_size: int = 0

    error_message: str | None = None

    def __post_init__(self):

        self.input_path = Path(self.input_path)
        self.output_path = Path(self.output_path)

        if not self.input_path.is_file():
            raise FileNotFoundError(
                f"Input file does not exist: "
                f"{self.input_path}"
            )

        if self.chunk_size <= 0:
            raise ValueError(
                "Chunk size must be positive."
            )

        if (
            self.input_path.resolve()
            == self.output_path.resolve()
        ):
            raise ValueError(
                "Input and output paths must differ."
            )

        self.file_size = (
            self.input_path.stat().st_size
        )

        self.total_chunks = max(
            1,
            (
                self.file_size
                + self.chunk_size - 1
            ) // self.chunk_size
        )

    @property
    def remaining_chunks(self):

        return max(
            0,
            self.total_chunks
            - self.chunks_dispatched
        )

    @property
    def inflight_chunks(self):

        return (
            self.chunks_dispatched
            - self.chunks_completed
        )

    @property
    def remaining_bytes(self):

        return max(
            0,
            self.file_size
            - self.bytes_processed
        )

    @property
    def progress(self):

        if self.state == JobState.COMPLETED:
            return 100.0

        if self.file_size == 0:
            return 0.0

        return min(
            100.0,
            self.bytes_processed
            / self.file_size * 100
        )

    @property
    def response_time(self):

        if self.start_time is None:
            return None

        return (
            self.start_time
            - self.arrival_time
        )

    @property
    def turnaround_time(self):

        if self.completion_time is None:
            return None

        return (
            self.completion_time
            - self.arrival_time
        )

    @property
    def execution_time(self):

        if (
            self.start_time is None
            or self.completion_time is None
        ):
            return None

        return (
            self.completion_time
            - self.start_time
        )

    @property
    def compression_ratio(self):

        # Final statistics are available only
        # after successful job completion.
        if self.state != JobState.COMPLETED:
            return None

        if self.compressed_size == 0:
            return 0.0

        return (
            self.file_size
            / self.compressed_size
        )

    @property
    def storage_reduction(self):

        # Prevent misleading storage reduction
        # values before compression is completed.
        if self.state != JobState.COMPLETED:
            return None

        if self.file_size == 0:
            return 0.0

        return (
            (
                self.file_size
                - self.compressed_size
            )
            / self.file_size * 100
        )

    def snapshot(self):

        return {
            "job_id": self.job_id,
            "input_path": str(self.input_path),
            "output_path": str(self.output_path),
            "state": self.state.value,
            "file_size": self.file_size,
            "chunk_size": self.chunk_size,
            "total_chunks": self.total_chunks,
            "chunks_dispatched": self.chunks_dispatched,
            "chunks_completed": self.chunks_completed,
            "inflight_chunks": self.inflight_chunks,
            "remaining_chunks": self.remaining_chunks,
            "remaining_bytes": self.remaining_bytes,
            "bytes_processed": self.bytes_processed,
            "progress": self.progress,
            "arrival_time": self.arrival_time,
            "start_time": self.start_time,
            "completion_time": self.completion_time,
            "response_time": self.response_time,
            "waiting_time": self.waiting_time,
            "turnaround_time": self.turnaround_time,
            "execution_time": self.execution_time,
            "compressed_size": self.compressed_size,
            "compression_ratio": self.compression_ratio,
            "storage_reduction": self.storage_reduction,
            "error_message": self.error_message
        }