import random
import subprocess
import sys
from pathlib import Path

import pytest

from compression_core import decompress_file, verify_files


PROJECT_ROOT = Path(__file__).resolve().parents[1]
MAIN_FILE = PROJECT_ROOT / "main.py"


def run_parallel(
    source,
    destination,
    workers=4,
    chunk_size=65536
):
    return subprocess.run(
        [
            sys.executable,
            str(MAIN_FILE),
            "compress",
            str(source),
            str(destination),
            "--mode",
            "parallel",
            "--workers",
            str(workers),
            "--chunk-size",
            str(chunk_size)
        ],
        capture_output=True,
        text=True,
        timeout=30,
        cwd=PROJECT_ROOT
    )


@pytest.mark.parametrize("workers", [1, 2, 4, 8])
def test_different_worker_counts(tmp_path, workers):

    source = tmp_path / "original.bin"
    compressed = tmp_path / "compressed.zst"
    restored = tmp_path / "restored.bin"

    data = random.Random(42).randbytes(2 * 1024 * 1024)
    source.write_bytes(data)

    result = run_parallel(
        source,
        compressed,
        workers=workers
    )

    assert result.returncode == 0, result.stderr

    decompress_file(compressed, restored)

    assert verify_files(source, restored)


@pytest.mark.parametrize(
    "size",
    [0, 1, 100, 65536, 65537, 200000]
)
def test_different_file_sizes(tmp_path, size):

    source = tmp_path / "original.bin"
    compressed = tmp_path / "compressed.zst"
    restored = tmp_path / "restored.bin"

    source.write_bytes(
        random.Random(42).randbytes(size)
    )

    result = run_parallel(source, compressed)

    assert result.returncode == 0, result.stderr

    decompress_file(compressed, restored)

    assert verify_files(source, restored)


def test_chunk_ordering(tmp_path):

    source = tmp_path / "ordered.bin"
    compressed = tmp_path / "ordered.zst"
    restored = tmp_path / "restored.bin"

    generator = random.Random(42)

    with source.open("wb") as file:

        for index in range(64):

            if index % 2 == 0:
                chunk = bytes([index]) * 65536
            else:
                chunk = generator.randbytes(65536)

            file.write(chunk)

    result = run_parallel(
        source,
        compressed,
        workers=8
    )

    assert result.returncode == 0, result.stderr

    decompress_file(compressed, restored)

    assert verify_files(source, restored)


@pytest.mark.parametrize("workers", [0, -1])
def test_invalid_worker_count(tmp_path, workers):

    source = tmp_path / "original.txt"
    compressed = tmp_path / "compressed.zst"

    source.write_bytes(b"OptiCompress test")

    result = run_parallel(
        source,
        compressed,
        workers=workers
    )

    assert result.returncode != 0
    assert not compressed.exists()


def test_parallel_prevent_overwrite(tmp_path):

    source = tmp_path / "original.txt"
    compressed = tmp_path / "existing.zst"

    source.write_bytes(b"Original data")
    compressed.write_bytes(b"Existing file")

    result = run_parallel(source, compressed)

    assert result.returncode != 0

    assert compressed.read_bytes() == b"Existing file"


def test_parallel_missing_input(tmp_path):

    source = tmp_path / "missing.txt"
    compressed = tmp_path / "compressed.zst"

    result = run_parallel(source, compressed)

    assert result.returncode != 0
    assert not compressed.exists()


def test_parallel_invalid_chunk_size(tmp_path):

    source = tmp_path / "original.txt"
    compressed = tmp_path / "compressed.zst"

    source.write_bytes(b"Test data")

    result = run_parallel(
        source,
        compressed,
        chunk_size=0
    )

    assert result.returncode != 0
    assert not compressed.exists()


def test_parallel_stress(tmp_path):

    source = tmp_path / "stress.bin"

    source.write_bytes(
        random.Random(42).randbytes(4 * 1024 * 1024)
    )

    for run in range(5):

        compressed = tmp_path / f"stress_{run}.zst"
        restored = tmp_path / f"restored_{run}.bin"

        result = run_parallel(
            source,
            compressed,
            workers=8,
            chunk_size=16384
        )

        assert result.returncode == 0, result.stderr

        decompress_file(compressed, restored)

        assert verify_files(source, restored)