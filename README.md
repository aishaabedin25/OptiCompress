# OptiCompress

**Resource-Aware Adaptive Parallel Compression and Scheduling System for Memory-Constrained Environments**

CSE323 — Operating System Design

## 1. Overview

OptiCompress is a Python-based lossless file compression system that combines parallel compression, bounded memory management, job scheduling and adaptive resource control. It provides a desktop GUI and command-line interface (CLI).

The objective is to improve compression throughput and resource efficiency while maintaining file integrity and responsiveness under changing system load. OptiCompress uses the existing Zstandard codec; its contribution is resource management and coordination, not a new compression codec or kernel scheduler.

The project explores how operating-system concepts can be applied to a practical file-processing workload. In particular, it compares a full-file baseline approach with chunk-based processing and investigates how worker limits, memory admission, scheduling and resource monitoring affect performance.

## 2. Features

- Single-file and scheduled multi-file compression.
- Chunk-based processing and parallel compression workers.
- Managed buffer reservations and bounded memory admission.
- FCFS, estimated SJF and resource-aware scheduling with aging.
- Live CPU, RAM and process resource monitoring.
- Adaptive worker and memory admission limits.
- Ordered output writing, cooperative cancellation and cleanup.
- Lossless decompression and SHA-256 integrity verification.
- Command-line and desktop GUI interfaces.
- Benchmark scripts, CSV results and performance graphs.

## 3. Architecture

```mermaid
flowchart TD
    A[GUI or CLI] --> B[Job queue and scheduler]
    B --> C[Producer and chunk reader]
    M[Memory manager] --> C
    C --> D[Bounded task queue]
    D --> E[Parallel compression workers]
    E --> F[Result queue and ordered writer]
    F --> G[Zstandard output files]
    F -->|Release reservations| M
    H[Resource monitor] --> I[Adaptive controller]
    I -->|Worker limits| E
    I -->|Admission limits| M
```

Memory is reserved before reading a chunk and retained until its output is written. Independent compressed frames are written in their original order. The adaptive controller uses measured resource conditions to adjust processing limits without forcibly terminating workers.

The main processing path is:

1. A user submits one or more compression jobs through the GUI or CLI.
2. The scheduler selects eligible jobs according to the chosen policy.
3. The producer reads input data in fixed-size chunks, subject to managed memory admission.
4. Compression workers process chunks concurrently.
5. The writer places completed compressed chunks in their original order and releases their memory reservations.
6. The resource monitor supplies system measurements to the adaptive controller when adaptive mode is selected.

## 4. Requirements

- Windows (tested with Python 3.14.7).
- Python with Tkinter support for the GUI.
- PowerShell or a compatible terminal; VS Code is optional.
- Sufficient disk space for inputs, compressed files and restored files.
- Dependencies listed in `requirements.txt`, including zstandard, psutil, matplotlib and pytest.

The project has been validated on Windows. Other operating systems have not yet been verified.

## 5. Installation

1. Download or clone the project repository.
2. Open a terminal in the extracted project directory.
3. Create a virtual environment and install the dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

The virtual environment should be recreated after transferring the project to another machine. Do not distribute the existing `.venv` directory.

If the project is opened in a different directory or drive, run the commands from that project directory. The examples in this README use relative project paths wherever possible and do not require a particular drive letter or folder name.

## 6. GUI usage

Launch the desktop application from the project directory:

```powershell
.\.venv\Scripts\python.exe gui.py
```

1. Select **Add files** and choose one or more input files.
2. Select an output folder with sufficient free space.
3. Choose a compression mode, scheduling policy, worker count, managed buffer budget and compression level. A starting configuration is adaptive mode, resource-aware policy, 4 workers, 16 MiB and level 3.
4. Select **Start compression** and observe progress, throughput and resource metrics.
5. Use **Cancel compression** to request cooperative cancellation when needed.
6. Use **Decompress** to restore a compressed file to a new destination.
7. Use **Verify SHA-256** to compare the original and restored files.
8. Use **Benchmark graphs** to access saved performance evidence.

An integrity indicator is not a substitute for performing verification. Existing output files should not be overwritten; choose unused output paths.

## 7. Command-line usage

Display available commands:

```powershell
.\.venv\Scripts\python.exe main.py --help
```

The examples below assume `datasets/sample.txt` and `datasets/test_100mb.txt` exist. Use other existing input files if needed. Create the output directory if it is missing and use fresh output names for repeated runs.

```powershell
New-Item -ItemType Directory -Force -Path output
```

### Single-file compression

```powershell
.\.venv\Scripts\python.exe main.py compress datasets/sample.txt output/sample_demo.zst --mode adaptive --workers 4 --memory-budget 16 --policy resource-aware --level 3 --chunk-size 1048576
```

### Scheduled batch compression

```powershell
.\.venv\Scripts\python.exe main.py batch datasets/sample.txt datasets/test_100mb.txt --output-dir output/batch_demo --mode adaptive --workers 4 --memory-budget 16 --policy resource-aware
```

### Decompression and verification

```powershell
.\.venv\Scripts\python.exe main.py decompress output/sample_demo.zst output/sample_restored.txt
.\.venv\Scripts\python.exe main.py verify datasets/sample.txt output/sample_restored.txt
```

### JSON reporting

```powershell
.\.venv\Scripts\python.exe main.py compress datasets/sample.txt output/sample_report.zst --mode adaptive --json-report results/sample_demo.json
```

### Available compression options

| Option | Meaning |
|---|---|
| `--mode` | baseline, sequential, parallel, budgeted or adaptive (batch supports budgeted and adaptive) |
| `--chunk-size` | Chunk size in bytes |
| `--level` | Zstandard compression level |
| `--workers` | Worker count or maximum worker limit |
| `--memory-budget` | Managed buffer budget in MiB |
| `--policy` | fcfs, sjf or resource-aware |
| `--aging-threshold` | Scheduling aging threshold |
| `--max-inflight-per-job` | Maximum outstanding chunks per job |
| `--interval` | Adaptive sampling interval in seconds |
| `--cooldown` | Adaptive adjustment cooldown |
| `--initial-workers` | Initial worker limit |
| `--initial-admission` | Initial admission limit in MiB |
| `--json-report` | JSON report destination |

Options are mode-dependent. Consult `main.py compress --help` and `main.py batch --help` for the complete supported syntax.

## 8. Compression modes

| Mode | Purpose |
|---|---|
| baseline | Full-file sequential reference for comparison |
| sequential | Sequential chunk-based compression |
| parallel | Fixed multithreaded chunk compression |
| budgeted | Parallel compression with managed memory reservations |
| adaptive | Resource-aware parallel compression with runtime adjustments |

The baseline may require substantial RAM for large files. Use controlled input sizes.

## 9. Scheduling and operating system concepts

FCFS selects jobs in arrival order. SJF estimates job cost using file size or remaining work. Resource-aware scheduling incorporates resource eligibility and aging to reduce prolonged waiting. Scheduling is performed at application level rather than replacing the operating system's CPU scheduler.

The implementation demonstrates:

- **Multithreading:** independent chunks can be compressed by multiple worker threads.
- **Producer-consumer coordination:** the producer supplies work to a bounded task queue and workers consume it.
- **Mutual exclusion:** shared state and resources are protected during concurrent access.
- **Condition-based waiting and event signaling:** threads wait for work or resource availability and are notified when conditions change.
- **Memory management:** buffer reservations limit how much chunk data is admitted for processing at a time.
- **Job scheduling:** FCFS, estimated SJF and resource-aware scheduling determine which jobs receive processing opportunities.
- **File I/O and performance monitoring:** the system records processing and resource measurements for evaluation.

Deadlock prevention relies on controlled resource acquisition and release, rather than Banker's Algorithm.

## 10. Datasets and benchmarks

Datasets are ordinary test files, not machine-learning training data. Existing datasets may be retained locally. For a small generated test dataset, use a separate directory:

```powershell
.\.venv\Scripts\python.exe generate_datasets.py --output-dir datasets/smoke --smoke
```

Benchmark commands (optional; not required to launch the application):

```powershell
.\.venv\Scripts\python.exe benchmark.py --quick
.\.venv\Scripts\python.exe benchmark.py --repeats 3
.\.venv\Scripts\python.exe benchmark_pressure.py --quick
.\.venv\Scripts\python.exe benchmark_pressure.py --jobs 4 --level 15
```

Check available disk space before running full experiments. Pressure benchmarks deliberately introduce controlled competing workloads and can take significant time. Do not intentionally exhaust system resources.

To regenerate general benchmark plots, supply a benchmark directory containing `raw_results.csv`:

```powershell
.\.venv\Scripts\python.exe plot_results.py --help
```

Example (replace the directory if necessary):

```powershell
.\.venv\Scripts\python.exe plot_results.py results/benchmark_20261206_191619
```

This script writes summary CSV and plots into the supplied directory. Preserve original evidence before regenerating plots. The curated final graphs are stored separately in `results/OptiCompress_Final_Graphs`.

Performance evaluation considers elapsed time, throughput, sampled peak process RAM, managed buffer reservations, storage reduction, scheduling latency and integrity. Results depend on input content, hardware, compression settings and competing workloads. Consult the saved CSV files and final technical report for measured comparisons.

## 11. Automated testing

Run the test suite from the project directory:

```powershell
.\.venv\Scripts\python.exe -m pytest tests -q
```

If you want to keep pytest's temporary files away from a drive with limited free space, choose a dedicated writable temporary directory. For example:

```powershell
New-Item -ItemType Directory -Force -Path .\test_temp
.\.venv\Scripts\python.exe -m pytest tests -q --basetemp=.\test_temp\Regression
```

Pytest may clear its designated `--basetemp` directory, so never point it at important files. Make sure the selected location is writable and has sufficient free space.

**Final regression result recorded for 7 December 2026: 215 passed in 85.03 seconds.**

Tests cover compression integrity, ordering, memory reservations, scheduling, adaptive adjustments, resource monitoring, cancellation, error handling and concurrency stress scenarios. The passing suite is evidence of tested behavior, not a formal proof of correctness for every possible execution. Re-run the tests after making code changes; the recorded result describes that test run, not necessarily every later version.

## 12. Project structure

```text
OptiCompress/
  main.py                  CLI entry point
  gui.py                   Desktop interface
  compression_core.py      Sequential compression, decompression and verification
  baseline.py              Full-file reference mode
  worker_pool.py           Parallel compression
  compression_engine.py    Integrated compression pipeline
  memory_manager.py        Managed buffer reservations
  output_writer.py         Ordered output handling
  models.py                Job data and states
  scheduler.py             Job scheduling
  resource_monitor.py      Resource telemetry
  adaptive_controller.py   Runtime resource adjustments
  generate_datasets.py     Test data generation
  benchmark.py             General experiments
  benchmark_autotune.py    Adaptive/autotuning experiments
  benchmark_pressure.py    Resource pressure experiments
  pressure_workload.py     Competing workload generation
  plot_results.py          Benchmark summaries and plots
  requirements.txt         Python dependencies
  tests/                   Automated tests
  datasets/                Local test inputs
  output/                  Generated output files
  results/                 Experimental evidence
  docs/                    Project documentation
  README.md                This guide
```

Some folders, such as `tests/`, `datasets/`, `output/`, `results/` and `docs/`, may be created or populated locally and may not be present in a source-only archive. Keep the project files and folders required by your actual repository structure.

## 13. Known limitations

- The managed buffer budget is not a hard limit on total process RAM; interpreter, codec contexts and other allocations also consume memory.
- Compression ratios depend on input content. Random or already compressed files may shrink very little or expand.
- Adaptive processing may sacrifice its own throughput to reduce contention with competing workloads; it is not guaranteed to be the fastest mode.
- Scheduling is application-level, and SJF uses an estimate rather than known future execution time.
- Cancellation is cooperative. A shutdown timeout cannot forcibly terminate a permanently stuck Python thread, and normal waiting can still hang if a worker never returns.
- The integrated engine uses fail-fast handling for worker failures; unrelated pending jobs may also be cancelled. Cleanup errors can prevent complete removal of incomplete files.
- Concurrency stress tests do not establish universal deadlock freedom.
- Windows is the verified platform; other operating systems have not been validated.

## 14. Troubleshooting

- **Module not found:** install dependencies using the project virtual environment.
- **Matplotlib/gzip import conflict:** the final project uses `compression_core.py`, not `compression.py`, to avoid shadowing Python 3.14's standard library `compression` package.
- **Output already exists:** select a fresh destination rather than overwriting existing data.
- **Insufficient memory budget:** increase the managed budget or reduce chunk size so at least one chunk reservation fits.
- **Insufficient disk space:** choose a drive with adequate capacity for output and temporary files.
- **VS Code terminal blocked:** trust only the verified project workspace, reload VS Code, or use standalone PowerShell.

## 15. GitHub and project showcase

When publishing the project, include the GitHub repository link in the submission/report. The repository should contain the source code, `requirements.txt`, tests, README and relevant project documentation. Include benchmark CSV files and final graphs when they are part of the evidence used in the report.

Add your actual links below before submitting:

- **GitHub repository:** [Add repository URL]
- **Project demonstration video (2–5 minutes):** [Add video URL]
- **Technical report:** [Add report file or repository link]

The demonstration video should briefly introduce the problem and project, show the GUI or CLI running, demonstrate compression and verification, and highlight relevant resource or benchmark results. Use results generated by the submitted version of the project.

## 16. Submission notes

Preserve source files, tests, dependency specifications, documentation and benchmark evidence. Exclude virtual environments, caches, disposable outputs and personal test documents from the submission archive. Large generated datasets can be reproduced with the dataset generator; include them only if required by the submission instructions.

Before submitting, check that:

- the repository can be set up using the installation instructions;
- the test command works from the project directory;
- the README's project structure matches the files actually committed;
- benchmark figures and test counts match the evidence included in the report;
- the GitHub, video and report links are filled in and accessible.

## 17. Technologies

Python, Zstandard, psutil, Tkinter, Matplotlib and pytest. The application runs locally and does not require an AI API, cloud service or database.
