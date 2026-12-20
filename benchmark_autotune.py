"""
Final experiment: auto-tune compared with fixed worker counts.

Part 1 (idle PC):   how fast is each setting?
Part 2 (busy PC):   how much CPU is left for other programs?

Writes raw_results.csv, summary.csv and two graphs.
"""
import argparse
import csv
import json
import random
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import psutil

from compression_core import decompress_file, verify_files

ROOT = Path(__file__).resolve().parent
CORES = min(32, psutil.cpu_count() or 4)
AUTO = 'Auto-tune'

BLUE, GRAY, INK, MUTED, GRID = '#257de0', '#a9a8a2', '#0b0b0b', '#52514e', '#e6e5e0'


def settings():
    """Fixed worker counts up to the core count, then auto-tune."""
    fixed = [n for n in (1, 2, 4, 6, 8, 12, 16, 24, 32) if n < CORES] + [CORES]
    return [str(n) for n in fixed] + [AUTO]


def read_rate(logs, start, end):
    """Operations per second done by the other programs."""
    total = 0.0
    for log in logs:
        operations = duration = 0.0
        for line in log.read_text(encoding='utf-8').splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get('event') == 'sample' and event['start'] >= start and event['end'] <= end:
                operations += event['operations']
                duration += event['end'] - event['start']
        total += operations / duration if duration else 0
    return total


def run_case(part, setting, repeat, dataset, level, budget, folder):
    with tempfile.TemporaryDirectory(dir=folder) as directory:
        temp = Path(directory)
        report = temp / 'report.json'
        stop = temp / 'stop'
        command = [sys.executable, str(ROOT / 'main.py'), 'batch', str(dataset),
                   '--output-dir', str(temp), '--level', str(level),
                   '--memory-budget', str(budget), '--json-report', str(report)]
        if setting == AUTO:
            command += ['--mode', 'adaptive', '--auto-tune', '--workers', str(CORES)]
        else:
            command += ['--mode', 'budgeted', '--workers', setting]

        processes, handles, logs = [], [], []
        try:
            if part == 'busy':
                for index in range(CORES):
                    log = temp / f'load_{index}.jsonl'
                    handle = log.open('w', encoding='utf-8')
                    logs.append(log)
                    handles.append(handle)
                    processes.append(subprocess.Popen(
                        [sys.executable, str(ROOT / 'pressure_workload.py'), 'cpu',
                         '--duration', '60', '--stop-file', str(stop)],
                        stdout=handle, stderr=subprocess.STDOUT))
                deadline = time.monotonic() + 20
                while not all('"ready"' in log.read_text(encoding='utf-8') for log in logs):
                    if time.monotonic() > deadline:
                        raise RuntimeError('CPU load did not start.')
                    time.sleep(0.1)
            start = time.time()
            done = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=900)
            end = time.time()
        finally:
            stop.touch()
            for process in processes:
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            for handle in handles:
                handle.close()
        if done.returncode:
            raise RuntimeError(done.stdout + done.stderr)

        result = json.loads(report.read_text(encoding='utf-8'))['result']
        restored = temp / 'restored.bin'
        decompress_file(temp / (dataset.name + '.zst'), restored)
        if not verify_files(dataset, restored):
            raise RuntimeError('Integrity check failed.')
        decisions = result.get('adaptive', {}).get('decisions', [])
        return dict(
            part=part, setting=setting, repeat=repeat,
            elapsed_s=round(result['elapsed_time'], 3),
            throughput_mib_s=round(result['throughput'], 2),
            storage_saved_pct=round(result['storage_reduction'], 2),
            other_programs_ops_s=round(read_rate(logs, start, end)) if logs else '',
            final_workers=result['active_worker_limit'],
            decisions=len(decisions),
            worker_path=' > '.join(str(n) for n in
                                   [d['old_workers'] for d in decisions[:1]]
                                   + [d['new_workers'] for d in decisions]),
            integrity='PASS')


def style(ax, title, subtitle, ylabel):
    ax.set_title(title + '\n', loc='left', fontsize=14, fontweight='bold', color=INK)
    ax.text(0, 1.03, subtitle, transform=ax.transAxes, fontsize=10, color=MUTED)
    ax.set_ylabel(ylabel, color=MUTED)
    ax.spines[['top', 'right', 'left']].set_visible(False)
    ax.spines['bottom'].set_color(GRID)
    ax.tick_params(length=0, colors=MUTED)
    ax.yaxis.grid(True, color=GRID)
    ax.set_axisbelow(True)


def bars(ax, rows, metric, fmt):
    names = [r['setting'] for r in rows]
    values = [r[metric] for r in rows]
    errors = [[v - r[metric + '_min'] for v, r in zip(values, rows)],
              [r[metric + '_max'] - v for v, r in zip(values, rows)]]
    ax.bar(names, values, width=0.62, yerr=errors,
           color=[BLUE if n == AUTO else GRAY for n in names],
           error_kw=dict(ecolor=MUTED, elinewidth=1, capsize=3))
    top = max(r[metric + '_max'] for r in rows)
    for index, row in enumerate(rows):
        ax.text(index, row[metric + '_max'] + top * 0.02, format(row[metric], fmt),
                ha='center', color=INK, fontsize=10, bbox=dict(facecolor='white', edgecolor='none', pad=1), fontweight='bold' if names[index] == AUTO else None)
    ax.set_ylim(0, top * 1.12)


def summarise(rows):
    summary = []
    for part in ('idle', 'busy'):
        for setting in settings():
            items = [r for r in rows if r['part'] == part and r['setting'] == setting]
            if not items:
                continue
            row = dict(part=part, setting=setting, repeats=len(items))
            for metric in ('elapsed_s', 'throughput_mib_s', 'other_programs_ops_s'):
                values = [r[metric] for r in items if r[metric] != '']
                row[metric] = statistics.median(values) if values else ''
                row[metric + '_min'] = min(values) if values else ''
                row[metric + '_max'] = max(values) if values else ''
            summary.append(row)
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dataset', type=Path, default=ROOT / 'datasets/benchmark/structured_500mb.csv')
    parser.add_argument('--level', type=int, default=12)
    parser.add_argument('--memory-budget', type=int, default=32)
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error('repeats must be positive')
    dataset = args.dataset.resolve()
    if not dataset.is_file():
        parser.error(f'Dataset not found: {dataset}')

    folder = ROOT / 'results' / ('autotune_' + time.strftime('%Y%m%d_%H%M%S'))
    folder.mkdir(parents=True)
    (folder / 'environment.json').write_text(json.dumps(dict(
        python=sys.version, physical_cores=psutil.cpu_count(logical=False), logical_cores=psutil.cpu_count(),
        ram_bytes=psutil.virtual_memory().total, dataset=dataset.name, level=args.level,
        memory_budget_mib=args.memory_budget, repeats=args.repeats, load_processes=CORES), indent=2), encoding='utf-8')

    cases = []
    for repeat in range(1, args.repeats + 1):
        cases += [('idle', s, repeat) for s in settings()]
        cases += [('busy', s, repeat) for s in (str(CORES), AUTO)]
    random.Random(323).shuffle(cases)

    rows = []
    with (folder / 'raw_results.csv').open('w', newline='', encoding='utf-8') as f:
        writer = None
        for index, (part, setting, repeat) in enumerate(cases, 1):
            label = setting if setting == AUTO else f'{setting} workers'
            print(f'[{index}/{len(cases)}] {part} PC, {label}, repeat {repeat} ... ', end='', flush=True)
            row = run_case(part, setting, repeat, dataset, args.level, args.memory_budget, folder)
            rows.append(row)
            if writer is None:
                writer = csv.DictWriter(f, fieldnames=list(row))
                writer.writeheader()
            writer.writerow(row)
            f.flush()
            print(f"{row['elapsed_s']:.2f} s" + (f"  workers {row['worker_path']}" if row['worker_path'] else ''), flush=True)
            time.sleep(1)

    summary = summarise(rows)
    with (folder / 'summary.csv').open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=list(summary[0]))
        writer.writeheader()
        writer.writerows(summary)

    idle = [r for r in summary if r['part'] == 'idle']
    busy = [r for r in summary if r['part'] == 'busy']
    note = f'{dataset.name}, level {args.level}, {args.memory_budget} MiB budget. Median of {args.repeats}; lines show min to max.'

    fig, ax = plt.subplots(figsize=(9, 5))
    bars(ax, idle, 'elapsed_s', '.1f')
    style(ax, 'Compression time by worker setting (lower is better)', note, 'Seconds')
    ax.set_xlabel('Fixed number of workers, or auto-tune', color=MUTED)
    fig.tight_layout()
    fig.savefig(folder / '12_autotune_vs_fixed.png', dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(11, 5))
    for ax, metric, fmt, title, label in (
            (axes[0], 'other_programs_ops_s', ',.0f', 'Speed of other programs (higher is better)', 'Operations per second'),
            (axes[1], 'elapsed_s', '.1f', 'Compression time (lower is better)', 'Seconds')):
        bars(ax, busy, metric, fmt)
        style(ax, title, f'While {CORES} other programs are busy. Median of {args.repeats}.', label)
        ax.set_xticks(range(len(busy)), [r['setting'] if r['setting'] == AUTO else f"Fixed {r['setting']} workers" for r in busy])
    fig.tight_layout()
    fig.savefig(folder / '13_autotune_busy_pc.png', dpi=160)
    plt.close(fig)

    print('\nSUMMARY (median)')
    for r in summary:
        label = r['setting'] if r['setting'] == AUTO else f"{r['setting']} workers"
        extra = f"   other programs {r['other_programs_ops_s']:,.0f} ops/s" if r['part'] == 'busy' else ''
        print(f"  {r['part']:<5} {label:<11} {r['elapsed_s']:>7.2f} s{extra}")
    print('All outputs verified with SHA-256: PASS')
    print('Results:', folder)


if __name__ == '__main__':
    main()
