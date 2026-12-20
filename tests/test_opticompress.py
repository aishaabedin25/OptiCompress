
import random

import pytest
import zstandard as zstd

from compression_core import (
    compress_file,
    decompress_file,
    verify_files,
    DEFAULT_CHUNK_SIZE
)


@pytest.mark.parametrize("data", [
    b"OptiCompress test file." * 1000,
    b"",
    b"A",
    b"A" * DEFAULT_CHUNK_SIZE,
    b"ABC" * 500000,
    random.Random(42).randbytes(100000)
])
def test_lossless_compression(tmp_path, data):
    original = tmp_path / "original.bin"
    compressed = tmp_path / "compressed.zst"
    restored = tmp_path / "restored.bin"

    original.write_bytes(data)

    compress_file(original, compressed)
    decompress_file(compressed, restored)

    assert verify_files(original, restored)
    assert restored.read_bytes() == data
    assert original.read_bytes() == data


def test_missing_input(tmp_path):
    with pytest.raises(FileNotFoundError):
        compress_file(
            tmp_path / "missing.txt",
            tmp_path / "output.zst"
        )


def test_invalid_chunk_size(tmp_path):
    original = tmp_path / "original.txt"
    original.write_bytes(b"Test data")

    with pytest.raises(ValueError):
        compress_file(
            original,
            tmp_path / "output.zst",
            chunk_size=0
        )


def test_prevent_overwrite(tmp_path):
    original = tmp_path / "original.txt"
    compressed = tmp_path / "output.zst"

    original.write_bytes(b"Original data")
    compressed.write_bytes(b"Existing data")

    with pytest.raises(FileExistsError):
        compress_file(original, compressed)

    assert compressed.read_bytes() == b"Existing data"


def test_corrupted_file(tmp_path):
    corrupted = tmp_path / "corrupted.zst"
    restored = tmp_path / "restored.txt"

    corrupted.write_bytes(b"This is not a valid Zstandard file.")

    with pytest.raises(zstd.ZstdError):
        decompress_file(corrupted, restored)

    assert not restored.exists()


def test_integrity_failure(tmp_path):
    first = tmp_path / "first.txt"
    second = tmp_path / "second.txt"

    first.write_bytes(b"Original data")
    second.write_bytes(b"Modified data")

    assert not verify_files(first, second)


def test_multiple_chunks(tmp_path):
    original = tmp_path / "original.txt"
    compressed = tmp_path / "output.zst"

    original.write_bytes(
        b"A" * (DEFAULT_CHUNK_SIZE * 2 + 100)
    )

    result = compress_file(original, compressed)

    assert result["chunk_count"] == 3
