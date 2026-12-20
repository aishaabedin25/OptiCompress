import time
from pathlib import Path

import psutil
import zstandard as zstd

from compression_core import DEFAULT_LEVEL, DEFAULT_CHUNK_SIZE


def compress_full_file(
    input_path,
    output_path,
    chunk_size=DEFAULT_CHUNK_SIZE,
    level=DEFAULT_LEVEL
):
    input_path = Path(input_path)
    output_path = Path(output_path)

    if not input_path.is_file():
        raise FileNotFoundError("Input file does not exist.")

    if output_path.exists():
        raise FileExistsError("Output file already exists.")

    if chunk_size <= 0:
        raise ValueError("Chunk size must be positive.")

    original_size = input_path.stat().st_size

    # Safety limit for full-file memory allocation
    available_memory = psutil.virtual_memory().available

    if original_size > min(
        available_memory // 4,
        512 * 1024 * 1024
    ):
        raise ValueError(
            "File is too large for safe full-file compression."
        )

    compressor = zstd.ZstdCompressor(
        level=level,
        threads=0
    )

    start_time = time.perf_counter()
    created = False
    chunk_count = 0

    try:
        # Load the entire file into RAM
        data = input_path.read_bytes()

        with output_path.open("xb") as destination:
            created = True

            # Use the same chunk format for fair comparison
            if not data:
                destination.write(compressor.compress(b""))
                chunk_count = 1
            else:
                for offset in range(0, len(data), chunk_size):
                    chunk = data[offset:offset + chunk_size]
                    compressed = compressor.compress(chunk)
                    destination.write(compressed)
                    chunk_count += 1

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
        (1 - compressed_size / original_size) * 100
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