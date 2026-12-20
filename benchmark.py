import argparse
import csv
import json
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psutil

MIB = 1024**2
ROOT = Path(__file__).resolve().parent
DATA = ROOT / 'datasets' / 'benchmark'


def command(*args):
    p = subprocess.run([sys.executable, str(ROOT/'main.py'), *map(str,args)], cwd=ROOT, capture_output=True, text=True, timeout=300)
    if p.returncode:
        raise RuntimeError(p.stdout + '\n' + p.stderr)
    return p.stdout


def cases():
    for name in ('repetitive_100mb.txt','structured_100mb.csv','system_100mb.log','random_100mb.bin','mixed_100mb.bin','structured_500mb.csv','mixed_500mb.bin'):
        for mode in ('baseline','sequential','parallel','budgeted','adaptive'):
            yield ('E1',name,mode,4,16,'resource-aware',False)
    for w in (1,2,4,8):
        yield ('E2','mixed_500mb.bin','budgeted',w,32,'resource-aware',True)
    for b in (3,8,16,32):
        yield ('E3','mixed_500mb.bin','budgeted',8,b,'resource-aware',True)
    for policy in ('fcfs','sjf','resource-aware'):
        yield ('E4','mixed_500mb.bin,medium_25mb.txt,small_5mb.txt','budgeted',4,16,policy,True)
    for mode in ('budgeted','adaptive'):
        yield ('E4-fixed-adaptive','mixed_500mb.bin,medium_25mb.txt,small_5mb.txt',mode,4,16,'resource-aware',True)


def run_case(case, repeat, dest, index):
    experiment,names,mode,workers,budget,policy,batch = case
    sources = [DATA/n for n in names.split(',')]
    size = sum(p.stat().st_size for p in sources)
    if shutil.disk_usage(ROOT).free < 3*1024**3 + 2*size:
        raise RuntimeError('Insufficient free disk space for safe temporary outputs.')
    if mode == 'baseline' and psutil.virtual_memory().available < 2*size + 1024**3:
        raise RuntimeError('Insufficient available RAM for full-file baseline.')
    report = dest / f'run_{index:04d}.json'
    with tempfile.TemporaryDirectory(prefix='bench_',dir=dest) as tmp:
        tmp = Path(tmp)
        outputs = [tmp/(p.name+'.zst') for p in sources]
        options = ['--mode',mode,'--workers',workers,'--memory-budget',budget,'--policy',policy,'--chunk-size',MIB,'--level',3,'--max-inflight-per-job',16,'--json-report',report]
        if batch:
            command('batch',*sources,'--output-dir',tmp,*options)
        else:
            command('compress',sources[0],outputs[0],*options)
        for source,output in zip(sources,outputs):
            restored = tmp/'restored.tmp'
            command('decompress',output,restored)
            command('verify',source,restored)
            restored.unlink()
        data = json.loads(report.read_text(encoding='utf-8'))
        r = data['result']; m = data['process_memory']; jobs = r.get('jobs',[])
        row = dict(experiment=experiment,dataset=names,mode=mode,workers=workers,budget_mib=budget,policy=policy,batch=batch,repeat=repeat,original_bytes=r['original_size'],compressed_bytes=r['compressed_size'],elapsed_s=r['elapsed_time'],throughput_mib_s=r['throughput'],storage_reduction_pct=r['storage_reduction'],peak_rss_mib=m['peak_memory_mib'],additional_rss_mib=m['additional_memory_mib'],peak_reserved_mib=r['memory_manager']['peak_bytes']/MIB if 'memory_manager' in r else None,decisions=r.get('adaptive',{}).get('decision_count'),integrity='PASS',report=report.name)
        for field in ('response_time','waiting_time','turnaround_time'):
            row['mean_'+field+'_s'] = statistics.mean(j[field] for j in jobs) if jobs else None
        return row


def main():
    p=argparse.ArgumentParser(); p.add_argument('--quick',action='store_true'); p.add_argument('--repeats',type=int,default=3); a=p.parse_args()
    if a.repeats<1: p.error('repeats must be positive')
    plan=list(cases())
    if a.quick: plan=[c for c in plan if c[0]=='E1' and c[1]=='mixed_100mb.bin']
    repeats=1 if a.quick else a.repeats
    dest=ROOT/'results'/('benchmark_'+time.strftime('%Y%m%d_%H%M%S')); dest.mkdir(parents=True)
    (dest/'environment.json').write_text(json.dumps(dict(python=sys.version,physical_cores=psutil.cpu_count(logical=False),logical_cores=psutil.cpu_count(),ram_bytes=psutil.virtual_memory().total,platform=sys.platform,quick=a.quick,repeats=repeats),indent=2))
    tasks=[(c,i+1) for i in range(repeats) for c in plan]; random.Random(323).shuffle(tasks)
    with (dest/'raw_results.csv').open('x',newline='',encoding='utf-8') as f:
        writer=None
        for index,(case,repeat) in enumerate(tasks,1):
            print(f'[{index}/{len(tasks)}] {case} repeat {repeat}',flush=True)
            row=run_case(case,repeat,dest,index)
            if writer is None: writer=csv.DictWriter(f,fieldnames=list(row)); writer.writeheader()
            writer.writerow(row); f.flush()
            print(f"  PASS: {row['throughput_mib_s']:.2f} MiB/s",flush=True)
    print('Results:',dest)

if __name__=='__main__': main()
