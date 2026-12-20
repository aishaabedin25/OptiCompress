import argparse
import csv
import statistics
from collections import defaultdict
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt


def main():
    p=argparse.ArgumentParser(); p.add_argument('folder',type=Path); a=p.parse_args()
    with (a.folder/'raw_results.csv').open(newline='',encoding='utf-8') as f: rows=list(csv.DictReader(f))
    groups=defaultdict(list)
    keys=('experiment','dataset','mode','workers','budget_mib','policy','batch')
    metrics=('elapsed_s','throughput_mib_s','peak_rss_mib','additional_rss_mib','peak_reserved_mib','storage_reduction_pct','mean_response_time_s','mean_waiting_time_s','mean_turnaround_time_s')
    for r in rows:
        if r['integrity']=='PASS': groups[tuple(r[k] for k in keys)].append(r)
    summary=[]
    for key,items in groups.items():
        row=dict(zip(keys,key)); row['repeats']=len(items)
        for metric in metrics:
            values=[float(r[metric]) for r in items if r[metric]!='']
            row[metric]=statistics.median(values) if values else None
            row[metric+'_min']=min(values) if values else None
            row[metric+'_max']=max(values) if values else None
        summary.append(row)
    if not summary: raise ValueError('No successful results')
    with (a.folder/'summary.csv').open('w',newline='',encoding='utf-8') as f:
        w=csv.DictWriter(f,fieldnames=list(summary[0])); w.writeheader(); w.writerows(summary)
    panels=defaultdict(list)
    for r in summary: panels[(r['experiment'],r['dataset'])].append(r)
    for index,((experiment,dataset),items) in enumerate(sorted(panels.items()),1):
        items.sort(key=lambda r:(r['mode'],int(r['workers']),int(r['budget_mib']),r['policy']))
        for metric,label in [('throughput_mib_s','Throughput (MiB/s)'),('peak_rss_mib','Sampled peak process RAM (MiB)'),('elapsed_s','Execution time (s)'),('peak_reserved_mib','Peak managed reservations (MiB)'),('mean_turnaround_time_s','Mean job turnaround (s)')]:
            valid=[r for r in items if r[metric] is not None]
            if not valid: continue
            labels=[f"{r['mode']}\n{r['workers']} workers / {r['budget_mib']} MiB\n{r['policy']}" for r in valid]
            fig,ax=plt.subplots(figsize=(max(8,len(valid)*1.7),5))
            vals=[r[metric] for r in valid]; errors=[[r[metric]-r[metric+'_min'] for r in valid],[r[metric+'_max']-r[metric] for r in valid]]
            ax.bar(labels,vals,yerr=errors,capsize=4); ax.set_ylabel(label); ax.set_title(f'{experiment}: {dataset}\nMedian; error bars show min–max'); ax.tick_params(axis='x',labelsize=8); fig.tight_layout(); fig.savefig(a.folder/f'{index:02d}_{metric}.png',dpi=160); plt.close(fig)
    print('Summary and graphs:',a.folder)

if __name__=='__main__': main()
