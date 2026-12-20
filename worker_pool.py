import queue
import threading
import time
from pathlib import Path

import zstandard as zstd

from compression_core import DEFAULT_CHUNK_SIZE, DEFAULT_LEVEL
from output_writer import OrderedOutputWriter
from memory_manager import (
    MemoryManager,
    chunk_reservation_size
)


def compress_parallel(
    input_path,
    output_path,
    chunk_size=DEFAULT_CHUNK_SIZE,
    level=DEFAULT_LEVEL,
    workers=4,
    memory_budget=None
):
    input_path = Path(input_path)
    output_path = Path(output_path)

    # Input validation
    if not input_path.is_file():
        raise FileNotFoundError(
            "Input file does not exist."
        )

    if chunk_size <= 0:
        raise ValueError(
            "Chunk size must be positive."
        )

    if not 1 <= workers <= 32:
        raise ValueError(
            "Worker count must be between 1 and 32."
        )

    original_size = input_path.stat().st_size

    # Limit outstanding chunks.
    max_inflight = workers * 2

    # Optional byte-based memory management.
    memory_manager = None
    reservation_size = 0

    if memory_budget is not None:
        memory_manager = MemoryManager(memory_budget)

        reservation_size = chunk_reservation_size(
            chunk_size
        )

        if reservation_size > memory_budget:
            raise ValueError(
                "Memory budget is too small for one chunk. "
                f"Required: {reservation_size} bytes."
            )

    task_queue = queue.Queue(maxsize=max_inflight)
    result_queue = queue.Queue(maxsize=max_inflight)

    slots = threading.BoundedSemaphore(max_inflight)

    stop_event = threading.Event()
    error_lock = threading.Lock()
    errors = []

    sentinel = object()

    chunk_count = 0
    created = False

    worker_threads = []
    writer_thread = None

    def cancel_operations():
        stop_event.set()

        if memory_manager is not None:
            memory_manager.cancel()

    def record_error(error):
        with error_lock:
            if not errors:
                errors.append(error)

        cancel_operations()

    def check_error():
        with error_lock:
            error = errors[0] if errors else None

        if error is not None:
            raise error

        if stop_event.is_set():
            raise RuntimeError(
                "Compression cancelled."
            )

    # Blocking queue operations with cancellation.
    def safe_put(target_queue, item):
        while not stop_event.is_set():
            try:
                target_queue.put(item, timeout=0.1)
                return True

            except queue.Full:
                continue

        return False

    def safe_get(target_queue):
        while not stop_event.is_set():
            try:
                return target_queue.get(timeout=0.1)

            except queue.Empty:
                continue

        return sentinel

    # Reserve resources before reading a chunk.
    def acquire_resources():
        while not stop_event.is_set():
            if slots.acquire(timeout=0.1):
                try:
                    if memory_manager is not None:
                        memory_manager.reserve(
                            reservation_size
                        )

                    return True

                except BaseException:
                    slots.release()
                    raise

        check_error()

    def release_resources():
        if memory_manager is not None:
            memory_manager.release(
                reservation_size
            )

        slots.release()

    # Each worker owns a compression context.
    def compression_worker():
        try:
            compressor = zstd.ZstdCompressor(
                level=level,
                threads=0,
                write_checksum=True
            )

            while not stop_event.is_set():
                task = safe_get(task_queue)

                if task is sentinel:
                    break

                chunk_index, chunk_data = task

                compressed_data = compressor.compress(
                    chunk_data
                )

                del chunk_data
                del task

                result = (
                    chunk_index,
                    compressed_data
                )

                if not safe_put(result_queue, result):
                    break

                del compressed_data
                del result

        except BaseException as error:
            record_error(error)

    # Dedicated ordered output writer.
    def writer_worker(destination):
        try:
            writer = OrderedOutputWriter(destination)

            while not stop_event.is_set():
                result = safe_get(result_queue)

                if result is sentinel:
                    break

                chunk_index, compressed_data = result

                written_count = writer.submit(
                    chunk_index,
                    compressed_data
                )

                del compressed_data
                del result

                # Release resources only after writing.
                for _ in range(written_count):
                    release_resources()

            if not stop_event.is_set():
                writer.finish(chunk_count)

        except BaseException as error:
            record_error(error)

    def clear_queue(target_queue):
        while True:
            try:
                target_queue.get_nowait()

            except queue.Empty:
                break

    start_time = time.perf_counter()

    try:
        with input_path.open("rb") as source:
            with output_path.open("xb") as destination:
                created = True

                try:
                    # Start the output writer.
                    writer_thread = threading.Thread(
                        target=writer_worker,
                        args=(destination,),
                        name="OptiCompress-Writer"
                    )

                    writer_thread.start()

                    # Start compression workers.
                    for index in range(workers):
                        thread = threading.Thread(
                            target=compression_worker,
                            name=(
                                f"OptiCompress-Worker-"
                                f"{index + 1}"
                            )
                        )

                        thread.start()
                        worker_threads.append(thread)

                    # Producer loop.
                    while True:
                        check_error()

                        acquire_resources()

                        try:
                            chunk = source.read(chunk_size)

                        except BaseException:
                            release_resources()
                            raise

                        if not chunk:
                            release_resources()
                            break

                        submitted = safe_put(
                            task_queue,
                            (chunk_count, chunk)
                        )

                        if not submitted:
                            del chunk
                            release_resources()
                            check_error()

                        chunk_count += 1
                        del chunk

                    # Produce a valid empty-file frame.
                    empty_file = chunk_count == 0

                    if empty_file:
                        acquire_resources()

                        if not safe_put(
                            task_queue,
                            (0, b"")
                        ):
                            release_resources()
                            check_error()

                        chunk_count = 1

                    # Notify workers that input is complete.
                    for _ in range(workers):
                        if not safe_put(
                            task_queue,
                            sentinel
                        ):
                            check_error()

                    # Wait for compression workers.
                    for thread in worker_threads:
                        thread.join()

                    check_error()

                    # Notify the writer.
                    if not safe_put(
                        result_queue,
                        sentinel
                    ):
                        check_error()

                    writer_thread.join()

                    check_error()

                    if empty_file:
                        chunk_count = 0

                    # Successful execution must release
                    # every managed reservation.
                    if memory_manager is not None:
                        snapshot = memory_manager.snapshot()

                        if snapshot["used_bytes"] != 0:
                            raise RuntimeError(
                                "Unreleased memory reservations."
                            )

                finally:
                    # Stop and wake waiting threads.
                    cancel_operations()

                    for thread in worker_threads:
                        thread.join()

                    if (
                        writer_thread is not None
                        and writer_thread.ident is not None
                    ):
                        writer_thread.join()

                    # Discard queued buffers after all
                    # worker and writer threads terminate.
                    clear_queue(task_queue)
                    clear_queue(result_queue)

                    # Reconcile outstanding reservations
                    # on failure or cancellation.
                    if memory_manager is not None:
                        remaining = memory_manager.snapshot()[
                            "used_bytes"
                        ]

                        if remaining > 0:
                            memory_manager.release(
                                remaining
                            )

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

    result = {
        "original_size": original_size,
        "compressed_size": compressed_size,
        "compression_ratio": compression_ratio,
        "storage_reduction": storage_reduction,
        "elapsed_time": elapsed_time,
        "throughput": throughput,
        "chunk_count": chunk_count,
        "workers": workers,
        "max_inflight": max_inflight
    }

    if memory_manager is not None:
        result["memory_manager"] = (
            memory_manager.snapshot()
        )

        result["reservation_size"] = (
            reservation_size
        )

    return result