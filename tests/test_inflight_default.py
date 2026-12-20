import threading
from unittest.mock import patch

import pytest
import zstandard as zstd

from compression_engine import CompressionEngine

MIB = 1024 * 1024


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_default_limit_follows_worker_count(workers):

    engine = CompressionEngine(workers=workers)

    assert engine.scheduler.max_inflight_per_job == workers * 2


def test_explicit_limit_is_respected():

    engine = CompressionEngine(workers=4, max_inflight_per_job=2)

    assert engine.scheduler.max_inflight_per_job == 2


def test_single_file_uses_every_worker(tmp_path):
    """
    Each compressor waits until four workers are busy together.
    With the old limit of 2 the barrier times out and the job fails.
    """

    source = tmp_path / "single.bin"
    output = tmp_path / "single.zst"
    data = b"OptiCompress" * (4 * MIB // 12 + 1)
    source.write_bytes(data[:4 * MIB])

    barrier = threading.Barrier(4)
    real_compressor = zstd.ZstdCompressor

    class WaitingCompressor:

        def __init__(self, *args, **kwargs):
            self.inner = real_compressor(*args, **kwargs)

        def compress(self, chunk):
            barrier.wait(timeout=5)
            return self.inner.compress(chunk)

    engine = CompressionEngine(workers=4, memory_budget=16 * MIB)
    engine.submit_job(source, output)

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        WaitingCompressor
    ):
        result = engine.run()

    assert result["jobs"][0]["state"] == "COMPLETED"
