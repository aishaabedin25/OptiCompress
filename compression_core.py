
import hashlib
import time
from pathlib import Path

import zstandard as zstd


DEFAULT_CHUNK_SIZE = 1024 * 1024  # 1 MiB
DEFAULT_LEVEL = 3


def compress_file(
    input_path,
    output_path,
    chunk_size=DEFAULT_CHUNK_SIZE,
    level=DEFAULT_LEVEL
):
    input_path = Path(input_path)
    output_path = Path(output_path)

    if not input_path.is_file():
        raise FileNotFoundError("Input file does not exist.")

    if chunk_size <= 0:
        raise ValueError("Chunk size must be positive.")

    original_size = input_path.stat().st_size

    compressor = zstd.ZstdCompressor(
        level=level,
        threads=0,
        write_checksum=True
    )

    start_time = time.perf_counter()
    chunk_count = 0
    created = False

    try:
        with input_path.open("rb") as source:
            with output_path.open("xb") as destination:
                created = True

                while True:
                    chunk = source.read(chunk_size)

                    if not chunk:
                        break

                    compressed_chunk = compressor.compress(chunk)
                    destination.write(compressed_chunk)

                    chunk_count += 1

                # Produce a valid frame for an empty file.
                if chunk_count == 0:
                    destination.write(compressor.compress(b""))

    except BaseException:
        if created:
            output_path.unlink(missing_ok=True)
        raise

    elapsed_time = time.perf_counter() - start_time
    compressed_size = output_path.stat().st_size

    compression_ratio = (
        original_size / compressed_size
        if compressed_size > 0 else 0
    )

    storage_reduction = (
        (original_size - compressed_size)
        / original_size * 100
        if original_size > 0 else 0
    )

    throughput = (
        original_size / (1024 * 1024) / elapsed_time
        if elapsed_time > 0 else 0
    )

    return {
        "original_size": original_size,
        "compressed_size": compressed_size,
        "compression_ratio": compression_ratio,
        "storage_reduction": storage_reduction,
        "elapsed_time": elapsed_time,
        "throughput": throughput,
        "chunk_count": chunk_count
    }


def decompress_file(input_path, output_path):
    input_path = Path(input_path)
    output_path = Path(output_path)

    if not input_path.is_file():
        raise FileNotFoundError("Compressed file does not exist.")

    decompressor = zstd.ZstdDecompressor()
    start_time = time.perf_counter()
    created = False

    try:
        with input_path.open("rb") as source:
            with output_path.open("xb") as destination:
                created = True
                decompressor.copy_stream(source, destination)

    except BaseException:
        if created:
            output_path.unlink(missing_ok=True)
        raise

    return time.perf_counter() - start_time


def calculate_sha256(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        while True:
            chunk = file.read(DEFAULT_CHUNK_SIZE)

            if not chunk:
                break

            sha256.update(chunk)

    return sha256.hexdigest()


def verify_files(original_path, decompressed_path):
    return (
        calculate_sha256(original_path)
        == calculate_sha256(decompressed_path)
    )
