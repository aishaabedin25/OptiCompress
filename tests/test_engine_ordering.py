import hashlib
import threading
from unittest.mock import patch

import zstandard as zstd

from compression_engine import CompressionEngine
from memory_manager import chunk_reservation_size
from output_writer import OrderedOutputWriter


def test_forced_out_of_order_completion(tmp_path):

    chunk_size = 1024 * 1024
    reservation = chunk_reservation_size(chunk_size)

    input_path = tmp_path / "ordering_input.txt"
    output_path = tmp_path / "ordering_output.zst"

    # Distinct contents make incorrect chunk ordering detectable.
    original_data = (
        b"A" * chunk_size
        + b"B" * chunk_size
        + b"C" * chunk_size
        + b"D" * chunk_size
    )

    input_path.write_bytes(original_data)

    engine = CompressionEngine(
        workers=2,
        memory_budget=2 * reservation,
        max_inflight_per_job=2
    )

    engine.submit_job(
        input_path,
        output_path,
        chunk_size=chunk_size
    )

    first_chunk_started = threading.Event()
    second_chunk_buffered = threading.Event()

    completion_order = []
    writer_arrival_order = []
    observations = {}

    observation_lock = threading.Lock()

    real_compressor = zstd.ZstdCompressor
    real_submit = OrderedOutputWriter.submit

    class DelayedCompressor:

        def __init__(self, *args, **kwargs):

            self.compressor = real_compressor(
                *args,
                **kwargs
            )

        def compress(self, data):

            marker = data[:1]

            if marker == b"A":

                first_chunk_started.set()

                if not second_chunk_buffered.wait(
                    timeout=5
                ):
                    raise RuntimeError(
                        "Chunk 1 did not reach the "
                        "reorder buffer."
                    )

            elif marker == b"B":

                if not first_chunk_started.wait(
                    timeout=5
                ):
                    raise RuntimeError(
                        "Chunk 0 did not start."
                    )

            compressed = self.compressor.compress(data)

            with observation_lock:
                completion_order.append(
                    marker.decode()
                )

            return compressed

    def observed_submit(writer, index, data):

        written_count = real_submit(
            writer,
            index,
            data
        )

        writer_arrival_order.append(index)

        if index == 1:

            observations["written_count"] = (
                written_count
            )

            observations["next_index"] = (
                writer.next_index
            )

            observations["chunk_1_pending"] = (
                1 in writer.pending_chunks
            )

            observations["reserved_memory"] = (
                engine.memory_manager.snapshot()[
                    "used_bytes"
                ]
            )

            second_chunk_buffered.set()

        return written_count

    with patch(
        "compression_engine.zstd.ZstdCompressor",
        DelayedCompressor
    ), patch.object(
        OrderedOutputWriter,
        "submit",
        observed_submit
    ):

        result = engine.run()

    # Confirm that Chunk 1 finished before Chunk 0.
    assert completion_order.index("B") < (
        completion_order.index("A")
    )

    assert writer_arrival_order.index(1) < (
        writer_arrival_order.index(0)
    )

    # Confirm that Chunk 1 was buffered, not written.
    assert observations["written_count"] == 0
    assert observations["next_index"] == 0
    assert observations["chunk_1_pending"] is True

    # Both reservations must remain active.
    assert observations["reserved_memory"] == (
        2 * reservation
    )

    # Confirm successful completion.
    assert result["jobs"][0]["state"] == "COMPLETED"
    assert result["jobs"][0]["chunks_completed"] == 4
    assert result["jobs"][0]["progress"] == 100.0

    # Confirm memory safety.
    assert result["memory"]["used_bytes"] == 0

    assert result["memory"]["peak_bytes"] <= (
        2 * reservation
    )

    assert result["task_queue_size"] == 0
    assert result["result_queue_size"] == 0

    # Decompress all independent Zstandard frames.
    with output_path.open("rb") as source:

        decompressor = zstd.ZstdDecompressor()

        with decompressor.stream_reader(source) as reader:
            restored_data = reader.read()

    # Verify exact content and SHA-256 integrity.
    assert restored_data == original_data

    assert hashlib.sha256(restored_data).hexdigest() == (
        hashlib.sha256(original_data).hexdigest()
    )

    print("\n--- OUT-OF-ORDER TEST RESULTS ---")
    print("Compression completion order:", completion_order)
    print("Writer arrival order:", writer_arrival_order)
    print("Chunk 1 buffered:", observations["chunk_1_pending"])
    print("Chunks written before Chunk 0:", observations["written_count"])
    print("Reserved memory while waiting:", observations["reserved_memory"])
    print("Memory budget:", result["memory"]["budget_bytes"])
    print("Peak reserved memory:", result["memory"]["peak_bytes"])
    print("Final reserved memory:", result["memory"]["used_bytes"])
    print("SHA-256 integrity: PASSED")
    print("Out-of-order completion test: PASSED")