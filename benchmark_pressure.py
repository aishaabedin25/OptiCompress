import argparse
import csv
import json
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import psutil
from compression_engine import CompressionEngine
from adaptive_controller import AdaptiveController
from compression_core import decompress_file, verify_files
from resource_monitor import MemoryMonitor, ResourceMonitor

ROOT = Path(__file__).resolve().parent
MIB = 1024**2
DATASET = ROOT / 'datasets/benchmark/mixed_500mb.bin'
BUDGET = 16 * MIB
WORKERS = 8


def read_events(path):
    events = []
    for line in path.read_text(encoding='utf-8').splitlines():
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return events


def run_case(scenario, mode, repeat, destination, jobs, level):
    if psutil.virtual_memory().available < 2 * 1024**3:
        raise RuntimeError('Insufficient available RAM')
    if shutil.disk_usage(ROOT).free < (jobs + 1) * DATASET.stat().st_size + 1024**3:
        raise RuntimeError('Insufficient disk space for conservative output estimate')
    with tempfile.TemporaryDirectory(dir=destination) as directory:
        temp = Path(directory)
        stop = temp / 'stop'
        processes, logs, handles = [], [], []
        timer = None
        engine = CompressionEngine(workers=WORKERS, memory_budget=BUDGET,
                                   policy='resource-aware', max_inflight_per_job=8)
        outputs = [temp / f'job_{i}.zst' for i in range(jobs)]
        for output in outputs:
            engine.submit_job(DATASET, output, level=level)
        before = psutil.virtual_memory().available
        # Only the memory experiment uses an elevated experimental RAM threshold.
        low_ram = max(512*MIB, before - 256*MIB) if scenario == 'memory' else 512*MIB
        recovery_ram = low_ram + 128*MIB if scenario == 'memory' else 1024*MIB
        controller = AdaptiveController(engine, interval=.2, cooldown=.5,
            high_cpu=30 if scenario in ('cpu', 'recovery') else 95,
            low_cpu=20 if scenario in ('cpu', 'recovery') else 40,
            low_ram=low_ram, recovery_ram=recovery_ram)
        monitor = MemoryMonitor()
        release = []
        observations = []
        sampling_stop = threading.Event()
        def observe():
            while not sampling_stop.is_set():
                state = engine.snapshot()
                observations.append(dict(timestamp=time.time(), reserved_bytes=state["memory"]["used_bytes"], rss_bytes=psutil.Process().memory_info().rss, available_ram_bytes=psutil.virtual_memory().available, active_workers=state["active_workers"]))
                sampling_stop.wait(.2)
        sampler = threading.Thread(target=observe, daemon=True)
        def release_pressure():
            release.append(time.time())
            stop.touch()
        try:
            kind = 'cpu' if scenario in ('cpu', 'recovery') else scenario
            count = min(6, max(1, (psutil.cpu_count() or 2)//2)) if kind == 'cpu' else int(kind == 'memory')
            for i in range(count):
                log = temp / f'workload_{i}.jsonl'
                handle = log.open('w', encoding='utf-8')
                handles.append(handle)
                logs.append(log)
                processes.append(subprocess.Popen([sys.executable, str(ROOT/'pressure_workload.py'), kind,
                    '--duration', '60', '--memory-mib', '512', '--stop-file', str(stop)],
                    stdout=handle, stderr=subprocess.STDOUT))
            deadline = time.monotonic() + 10
            while not all(any(e.get('event') == 'ready' for e in read_events(log)) for log in logs):
                if time.monotonic() > deadline or any(p.poll() is not None for p in processes):
                    raise RuntimeError('Pressure workload failed readiness check')
                time.sleep(.05)
            during = psutil.virtual_memory().available
            cpu_before = psutil.cpu_percent(interval=.3)
            monitor.start()
            sampler.start()
            start_wall = time.time()
            started = time.perf_counter()
            try:
                if scenario == 'recovery':
                    timer = threading.Timer(1.5, release_pressure)
                    timer.start()
                result = controller.run() if mode == 'adaptive' else engine.run()
                elapsed = time.perf_counter() - started
                end_wall = time.time()
            finally:
                sampling_stop.set()
                sampler.join()
                memory_result = monitor.stop()
        finally:
            if timer is not None:
                timer.cancel()
                timer.join()
            stop.touch()
            for process in processes:
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            for handle in handles:
                handle.close()
        events = [read_events(log) for log in logs]
        rates = []
        for stream in events:
            samples = [e for e in stream if e.get('event') == 'sample' and e['start'] >= start_wall and e['end'] <= end_wall]
            duration = sum(e['end']-e['start'] for e in samples)
            if duration and kind == 'cpu':
                rates.append(sum(e['operations'] for e in samples)/duration)
        compressed_bytes = sum(p.stat().st_size for p in outputs)
        for output in outputs:
            restored = temp / 'restored.bin'
            decompress_file(output, restored)
            if not verify_files(DATASET, restored):
                raise RuntimeError('Integrity failure')
            restored.unlink()
        memory = result['memory']
        if memory['peak_bytes'] > BUDGET or memory['used_bytes'] != 0:
            raise RuntimeError('Memory reservation invariant failed')
        adaptive = result.get('adaptive', {})
        decisions = adaptive.get('decisions', [])
        report = f'{scenario}_{mode}_{repeat}.json'
        row = dict(scenario=scenario, mode=mode, repeat=repeat, jobs=jobs, level=level,
            elapsed_s=elapsed, throughput_mib_s=jobs*DATASET.stat().st_size/MIB/elapsed,
            compressed_bytes=compressed_bytes, peak_rss_mib=memory_result['peak_memory_mib'],
            peak_reserved_mib=memory['peak_bytes']/MIB, mean_reserved_mib=sum(x["reserved_bytes"] for x in observations)/max(1,len(observations))/MIB, mean_rss_mib=sum(x["rss_bytes"] for x in observations)/max(1,len(observations))/MIB, available_before_mib=before/MIB,
            available_during_mib=during/MIB, system_cpu_before=cpu_before,
            low_ram_mib=low_ram/MIB, high_cpu=controller.high_cpu,
            decisions=len(decisions), samples=adaptive.get('sample_count',0),
            cpu_reductions=sum(d['reason']=='High competing CPU usage' for d in decisions),
            memory_reductions=sum(d['reason']=='Low available RAM' for d in decisions),
            recovery_increases=sum(d['reason']=='Resource headroom available' and bool(release) and d['timestamp']>=release[0] for d in decisions),
            release_during_run=bool(release and release[0]<end_wall),
            competing_ops_s=sum(rates) if rates and len(rates)==len(processes) else None,
            integrity='PASS', report=report)
        (destination/report).write_text(json.dumps(dict(row=row, engine=result, workload_events=events, resource_observations=observations,
            start_wall=start_wall,end_wall=end_wall,release_wall=release),indent=2,default=str),encoding='utf-8')
        return row


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--quick', action='store_true')
    p.add_argument('--jobs', type=int, default=4)
    p.add_argument('--level', type=int, default=15)
    a = p.parse_args()
    if not 1 <= a.jobs <= 4 or not 1 <= a.level <= 15:
        p.error('Use 1â€“4 jobs and level 1â€“15')
    destination = ROOT/'results'/('pressure_v3_'+time.strftime('%Y%m%d_%H%M%S'))
    destination.mkdir(parents=True)
    cases = [(s,m,r) for s in ('normal','cpu','memory','recovery') for m in ('fixed','adaptive') for r in range(1,2 if a.quick else 4)]
    random.Random(323).shuffle(cases)
    with (destination/'pressure_results.csv').open('w',newline='',encoding='utf-8') as f:
        writer = None
        for i,case in enumerate(cases,1):
            print(f'[{i}/{len(cases)}] {case}',flush=True)
            row = run_case(*case,destination,a.jobs,a.level)
            if writer is None:
                writer = csv.DictWriter(f,fieldnames=list(row)); writer.writeheader()
            writer.writerow(row); f.flush()
            print(f"PASS | {row['elapsed_s']:.2f}s | decisions={row['decisions']} | CPU={row['cpu_reductions']} | RAM={row['memory_reductions']} | recovery={row['recovery_increases']}",flush=True)
            time.sleep(1)
    print('Results:',destination)


if __name__ == '__main__':
    main()
