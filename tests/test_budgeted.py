import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
MIB = 1024 * 1024
TIMEOUT = 30


def run_script(script, *args):
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent(script),
            *map(str, args)
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=TIMEOUT
    )

    assert result.returncode == 0, (
        f"\nSTDOUT:\n{result.stdout}"
        f"\nSTDERR:\n{result.stderr}"
    )

    return result


def run_budgeted(
    source,
    compressed,
    restored,
    workers,
    budget
):
    return run_script(
        """
        import sys
        import threading

        from worker_pool import compress_parallel
        from compression_core import (
            decompress_file,
            verify_files
        )
        from memory_manager import chunk_reservation_size

        source = sys.argv[1]
        compressed = sys.argv[2]
        restored = sys.argv[3]
        workers = int(sys.argv[4])
        budget = int(sys.argv[5])

        result = compress_parallel(
            source,
            compressed,
            workers=workers,
            memory_budget=budget
        )

        state = result["memory_manager"]

        assert state["peak_bytes"] <= budget
        assert state["used_bytes"] == 0
        assert state["available_bytes"] == budget

        assert state["peak_bytes"] >= (
            chunk_reservation_size(1024 * 1024)
        )

        decompress_file(compressed, restored)

        assert verify_files(source, restored)

        assert not any(
            thread.name.startswith("OptiCompress-")
            for thread in threading.enumerate()
        )

        print("Budgeted compression verified.")
        """,
        source,
        compressed,
        restored,
        workers,
        budget
    )


# --------------------------------------------------
# 1. Different worker counts and memory budgets
# --------------------------------------------------

@pytest.mark.parametrize(
    "workers,budget_mib",
    [
        (1, 3),
        (2, 3),
        (4, 3),
        (8, 3),
        (4, 8),
        (8, 8),
        (4, 16),
        (8, 16)
    ]
)
def test_budget_configurations(
    tmp_path,
    workers,
    budget_mib
):
    source = tmp_path / "source.bin"
    compressed = tmp_path / "compressed.zst"
    restored = tmp_path / "restored.bin"

    source.write_bytes(
        os.urandom(5 * MIB + 123)
    )

    run_budgeted(
        source,
        compressed,
        restored,
        workers,
        budget_mib * MIB
    )


# --------------------------------------------------
# 2. Empty, small and partial-chunk files
# --------------------------------------------------

@pytest.mark.parametrize(
    "size",
    [
        0,
        1,
        100,
        MIB,
        MIB + 1,
        3 * MIB + 123
    ]
)
def test_budgeted_file_sizes(tmp_path, size):
    source = tmp_path / "source.bin"
    compressed = tmp_path / "compressed.zst"
    restored = tmp_path / "restored.bin"

    source.write_bytes(os.urandom(size))

    run_budgeted(
        source,
        compressed,
        restored,
        workers=4,
        budget=3 * MIB
    )


# --------------------------------------------------
# 3. Reject impossible memory requests
# --------------------------------------------------

@pytest.mark.parametrize(
    "budget",
    [
        0,
        -1,
        MIB,
        2 * MIB
    ]
)
def test_insufficient_budget(tmp_path, budget):
    source = tmp_path / "source.bin"
    compressed = tmp_path / "compressed.zst"

    source.write_bytes(b"OptiCompress" * 100)

    run_script(
        """
        import sys
        from pathlib import Path
        from worker_pool import compress_parallel

        source = Path(sys.argv[1])
        output = Path(sys.argv[2])
        budget = int(sys.argv[3])

        try:
            compress_parallel(
                source,
                output,
                workers=8,
                memory_budget=budget
            )
        except ValueError:
            pass
        else:
            raise AssertionError(
                "Invalid budget was accepted."
            )

        assert not output.exists()
        """,
        source,
        compressed,
        budget
    )


# --------------------------------------------------
# 4. Preserve existing output files
# --------------------------------------------------

def test_budgeted_prevent_overwrite(tmp_path):
    source = tmp_path / "source.bin"
    compressed = tmp_path / "compressed.zst"

    source.write_bytes(b"Original input")
    compressed.write_bytes(b"Existing output")

    run_script(
        """
        import sys
        from pathlib import Path
        from worker_pool import compress_parallel

        source = Path(sys.argv[1])
        output = Path(sys.argv[2])

        try:
            compress_parallel(
                source,
                output,
                workers=4,
                memory_budget=3 * 1024 * 1024
            )
        except FileExistsError:
            pass
        else:
            raise AssertionError(
                "Existing output was overwritten."
            )

        assert output.read_bytes() == b"Existing output"
        assert source.read_bytes() == b"Original input"
        """,
        source,
        compressed
    )


# --------------------------------------------------
# 5. Forced worker and writer failures
# --------------------------------------------------

@pytest.mark.parametrize(
    "failure_type",
    ["worker", "writer"]
)
def test_failure_cleanup(tmp_path, failure_type):
    source = tmp_path / "source.bin"
    compressed = tmp_path / "compressed.zst"

    source.write_bytes(os.urandom(4 * MIB))

    run_script(
        """
        import sys
        import threading
        from pathlib import Path

        import worker_pool

        source = Path(sys.argv[1])
        output = Path(sys.argv[2])
        failure_type = sys.argv[3]

        original_input = source.read_bytes()

        managers = []
        original_manager = worker_pool.MemoryManager

        class TrackingManager(original_manager):
            def __init__(self, budget_bytes):
                super().__init__(budget_bytes)
                managers.append(self)

        worker_pool.MemoryManager = TrackingManager

        if failure_type == "worker":

            class FailingCompressor:
                def __init__(self, *args, **kwargs):
                    pass

                def compress(self, data):
                    raise RuntimeError(
                        "Injected worker failure"
                    )

            worker_pool.zstd.ZstdCompressor = (
                FailingCompressor
            )

        else:

            def failing_submit(
                self,
                chunk_index,
                compressed_data
            ):
                raise OSError(
                    "Injected writer failure"
                )

            worker_pool.OrderedOutputWriter.submit = (
                failing_submit
            )

        try:
            worker_pool.compress_parallel(
                source,
                output,
                workers=8,
                memory_budget=3 * 1024 * 1024
            )

        except (RuntimeError, OSError):
            pass

        else:
            raise AssertionError(
                "Injected failure was not handled."
            )

        assert managers

        for manager in managers:
            state = manager.snapshot()

            assert state["used_bytes"] == 0

            assert state["peak_bytes"] <= (
                state["budget_bytes"]
            )

        assert not output.exists()
        assert source.read_bytes() == original_input

        assert not any(
            thread.name.startswith("OptiCompress-")
            for thread in threading.enumerate()
        )

        print("Failure cleanup verified.")
        """,
        source,
        compressed,
        failure_type
    )


# --------------------------------------------------
# 6. Cancellation while producer waits for memory
# --------------------------------------------------

def test_cancel_while_waiting(tmp_path):
    source = tmp_path / "source.bin"
    compressed = tmp_path / "compressed.zst"

    source.write_bytes(os.urandom(4 * MIB))

    run_script(
        """
        import sys
        import threading
        import time
        from pathlib import Path

        import worker_pool

        source = Path(sys.argv[1])
        output = Path(sys.argv[2])

        managers = []
        original_manager = worker_pool.MemoryManager

        class TrackingManager(original_manager):
            def __init__(self, budget_bytes):
                super().__init__(budget_bytes)
                managers.append(self)

        worker_pool.MemoryManager = TrackingManager

        class ControlledCompressor:

            def __init__(self, *args, **kwargs):
                pass

            def compress(self, data):

                deadline = time.monotonic() + 5

                while time.monotonic() < deadline:

                    state = managers[0].snapshot()

                    if state["wait_count"] > 0:

                        managers[0].cancel()

                        raise RuntimeError(
                            "Injected cancellation"
                        )

                    time.sleep(0.01)

                raise AssertionError(
                    "Producer did not enter memory wait."
                )

        worker_pool.zstd.ZstdCompressor = (
            ControlledCompressor
        )

        try:
            worker_pool.compress_parallel(
                source,
                output,
                workers=8,
                memory_budget=3 * 1024 * 1024
            )

        except RuntimeError:
            pass

        else:
            raise AssertionError(
                "Cancellation was not handled."
            )

        state = managers[0].snapshot()

        assert state["wait_count"] > 0
        assert state["used_bytes"] == 0

        assert state["peak_bytes"] <= (
            state["budget_bytes"]
        )

        assert not output.exists()

        assert not any(
            thread.name.startswith("OptiCompress-")
            for thread in threading.enumerate()
        )

        print("Cancellation cleanup verified.")
        """,
        source,
        compressed
    )


# --------------------------------------------------
# 7. Repeated resource-constrained execution
# --------------------------------------------------

def test_budgeted_repeated_stress(tmp_path):
    source = tmp_path / "source.bin"

    source.write_bytes(
        os.urandom(10 * MIB + 123)
    )

    for index in range(3):

        compressed = (
            tmp_path / f"compressed_{index}.zst"
        )

        restored = (
            tmp_path / f"restored_{index}.bin"
        )

        run_budgeted(
            source,
            compressed,
            restored,
            workers=8,
            budget=3 * MIB
        )