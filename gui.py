"""OptiCompress desktop interface. Uses the existing compression backend."""
import os
import errno
import psutil
import queue
import subprocess
import sys
import tempfile
import threading
import time
import tkinter as tk
from tkinter import ttk, filedialog, messagebox
from pathlib import Path
from compression_engine import CompressionEngine
from adaptive_controller import AdaptiveController
from resource_monitor import ResourceMonitor
from compression_core import decompress_file, verify_files

MIB = 1024 ** 2

class OptiCompressApp:
    def __init__(self, root):
        self.root = root
        root.title('OptiCompress | Resource-aware parallel compression')
        root.geometry('1120x800')
        root.minsize(850, 650)
        self.files = []
        self.ids = {}
        self.events = queue.Queue()
        self.engine = self.controller = self.monitor = None
        self.busy = False
        self.cancel_requested = False
        self.started = 0
        self.seen = 0
        self.controls = []
        self.load_processes = []
        self.load_stop = None
        self.process = psutil.Process()
        self.cores = psutil.cpu_count(logical=True) or 1
        self.process.cpu_percent(None)
        psutil.cpu_percent(None)
        self.last_telemetry = time.monotonic()
        self.mode = tk.StringVar(value='adaptive')
        self.policy = tk.StringVar(value='resource-aware')
        # Workers is the maximum; auto-tune finds the best count below it.
        self.workers = tk.StringVar(value=str(min(32,self.cores)))
        self.budget = tk.StringVar(value='32')
        self.back_off = tk.StringVar(value='25')
        self.auto_tune = tk.BooleanVar(value=True)
        self.level = tk.StringVar(value='3')
        self.output = tk.StringVar(value=str(Path('output').resolve()))
        self.status = tk.StringVar(value='Ready')
        self.metrics = {k: tk.StringVar(value='—') for k in ('CPU / competing', 'Available RAM', 'Process RAM', 'Managed buffers', 'Worker limit', 'Throughput', 'Storage saved', 'Integrity')}
        self.build()
        self.telemetry()
        root.protocol('WM_DELETE_WINDOW', self.close)
        root.after(200, self.poll)

    def build(self):
        style = ttk.Style(self.root)
        style.theme_use('clam')
        style.configure('Title.TLabel', font=('Segoe UI', 24, 'bold'))
        style.configure('Metric.TLabel', font=('Segoe UI', 13, 'bold'))
        style.configure('Treeview', rowheight=27)
        style.configure('Opti.Horizontal.TProgressbar', background='#2673b8', troughcolor='#dce4eb', thickness=16)
        frame = ttk.Frame(self.root, padding=16)
        frame.pack(fill='both', expand=True)
        ttk.Label(frame, text='OptiCompress', style='Title.TLabel').pack(anchor='w')
        ttk.Label(frame, text='Resource-aware adaptive parallel compression • CSE323').pack(anchor='w', pady=(0,12))
        metrics = ttk.Frame(frame); metrics.pack(fill='x')
        for i,(name,var) in enumerate(self.metrics.items()):
            card = ttk.LabelFrame(metrics, text=name, padding=8)
            card.grid(row=i//4,column=i%4,sticky='nsew',padx=3,pady=3)
            metrics.columnconfigure(i%4,weight=1)
            ttk.Label(card,textvariable=var,style='Metric.TLabel').pack(anchor='w')
        settings = ttk.LabelFrame(frame,text='Compression settings',padding=8); settings.pack(fill='x',pady=8)
        for i,(label,var,values) in enumerate([('Mode',self.mode,['adaptive','budgeted']),('Policy',self.policy,['resource-aware','fcfs','sjf']),('Max workers',self.workers,None),('Budget (MiB)',self.budget,None),('Level',self.level,None),('Back off at CPU %',self.back_off,None)]):
            ttk.Label(settings,text=label).grid(row=0,column=i,sticky='w',padx=4)
            widget = ttk.Combobox(settings,textvariable=var,values=values,state='readonly',width=16) if values else ttk.Entry(settings,textvariable=var,width=10)
            widget.grid(row=1,column=i,sticky='ew',padx=4); self.controls.append((widget,'readonly' if values else 'normal')); settings.columnconfigure(i,weight=1)
        check=ttk.Checkbutton(settings,text='Auto-tune workers (adaptive mode)',variable=self.auto_tune)
        check.grid(row=2,column=0,columnspan=6,sticky='w',padx=4,pady=(6,0)); self.controls.append((check,'normal'))
        bar=ttk.Frame(frame); bar.pack(fill='x',pady=4)
        self.button(bar,'Add files',self.add); self.button(bar,'Remove selected',self.remove)
        self.button(bar,'Output folder',self.choose_output)
        ttk.Label(bar,textvariable=self.output,wraplength=500).pack(side='left',padx=8)
        table=ttk.Frame(frame); table.pack(fill='x',pady=5)
        self.tree=ttk.Treeview(table,columns=('file','size','progress','state'),show='headings',height=3)
        for col,label,width in [('file','File',440),('size','Size (MiB)',110),('progress','Progress',110),('state','Status',150)]:
            self.tree.heading(col,text=label); self.tree.column(col,width=width,stretch=col=='file')
        scroll=ttk.Scrollbar(table,orient='vertical',command=self.tree.yview); self.tree.configure(yscrollcommand=scroll.set)
        self.tree.pack(side='left',fill='both',expand=True); scroll.pack(side='right',fill='y')
        actions=ttk.Frame(frame); actions.pack(fill='x',pady=5)
        self.button(actions,'Start compression',self.start)
        self.cancel_button=ttk.Button(actions,text='Cancel compression',command=self.cancel,state='disabled'); self.cancel_button.pack(side='left',padx=4)
        self.button(actions,'Decompress',self.decompress); self.button(actions,'Verify SHA-256',self.verify)
        self.button(actions,'Benchmark graphs',self.graphs)
        # Stays enabled during compression so the reaction can be watched.
        self.load_button=ttk.Button(actions,text='Simulate CPU load',command=self.toggle_load); self.load_button.pack(side='left',padx=4)
        self.progress=ttk.Progressbar(frame,maximum=100,style='Opti.Horizontal.TProgressbar'); self.progress.pack(fill='x',pady=5)
        ttk.Label(frame,textvariable=self.status).pack(anchor='w')
        logframe=ttk.LabelFrame(frame,text='Activity and adaptive decisions',padding=4); logframe.pack(fill='both',expand=True,pady=(8,0))
        self.logbox=tk.Text(logframe,height=8,wrap='word',state='disabled',font=('Consolas',10)); self.logbox.pack(side='left',fill='both',expand=True)
        sb=ttk.Scrollbar(logframe,command=self.logbox.yview); sb.pack(side='right',fill='y'); self.logbox.configure(yscrollcommand=sb.set)

    def button(self,parent,text,command):
        b=ttk.Button(parent,text=text,command=command); b.pack(side='left',padx=4); self.controls.append((b,'normal'))

    def log(self,text):
        self.logbox.configure(state='normal'); self.logbox.insert('end',time.strftime('[%H:%M:%S] ')+str(text)+'\n'); self.logbox.see('end'); self.logbox.configure(state='disabled')

    def set_busy(self,value,compress=False):
        self.busy=value
        for w,state in self.controls: w.configure(state='disabled' if value else state)
        self.cancel_button.configure(state='normal' if value and compress else 'disabled')

    def add(self):
        for name in filedialog.askopenfilenames():
            p=Path(name).resolve()
            if p not in self.files:
                try:
                    size=p.stat().st_size
                    if not p.is_file(): raise ValueError('Select a regular file.')
                except Exception as e:
                    messagebox.showerror('Cannot add file',self.error_text(e)); continue
                self.files.append(p); self.tree.insert('', 'end',iid=str(p),values=(p.name,f'{size/MIB:.2f}','0%','Ready'))

    def remove(self):
        for item in self.tree.selection():
            self.files.remove(Path(item)); self.tree.delete(item)

    def choose_output(self):
        p=filedialog.askdirectory()
        if p: self.output.set(p)

    def start(self):
        try:
            if not self.files: raise ValueError('Add at least one file.')
            workers,budget,level=int(self.workers.get()),int(self.budget.get()),int(self.level.get())
            if not 1<=workers<=32 or not 3<=budget<=4096 or not 1<=level<=22: raise ValueError('Workers: 1–32; budget: 3–4096 MiB; level: 1–22.')
            for p in self.files:
                if not p.is_file(): raise FileNotFoundError(f'Input no longer exists: {p}')
            out=Path(self.output.get()); out.mkdir(parents=True,exist_ok=True)
            pairs=[(p,out/(p.name+'.zst')) for p in self.files]
            if len({os.path.normcase(str(d.resolve())) for _,d in pairs})!=len(pairs): raise ValueError('Duplicate output names. Select files with distinct names.')
            if any(d.exists() for _,d in pairs): raise FileExistsError('Output already exists. Choose a new output folder.')
            back_off=float(self.back_off.get())
            if not 5<=back_off<=100: raise ValueError('Back off at CPU %: 5–100.')
            tune=self.auto_tune.get()
            engine=CompressionEngine(workers=workers,memory_budget=budget*MIB,policy=self.policy.get())
            ids={engine.submit_job(p,d,level=level):str(p) for p,d in pairs}
            controller=None
            if self.mode.get()=='adaptive':
                controller=AdaptiveController(engine,interval=0.25 if tune else 1.0,cooldown=0.75 if tune else 3.0,
                    high_cpu=back_off,low_cpu=min(40.0,back_off*0.6),auto_tune=tune)
            monitor=controller.monitor if controller else ResourceMonitor(interval=0.5)
        except Exception as e:
            messagebox.showerror('Cannot start',self.error_text(e)); return
        self.engine,self.controller,self.monitor,self.ids=engine,controller,monitor,ids
        self.seen=0; self.cancel_requested=False; self.started=time.perf_counter(); self.progress['value']=0
        for name,var in self.metrics.items():
            if name not in ('CPU / competing','Available RAM','Process RAM'): var.set('—')
        self.metrics['Managed buffers'].set(f'0.0 / {budget} MiB')
        self.metrics['Worker limit'].set(f'{workers} / {workers}')
        self.telemetry()
        for p in self.files: self.tree.item(str(p),values=(p.name,f'{p.stat().st_size/MIB:.2f}','0%','Ready'))
        self.set_busy(True,True); self.status.set('Compressing…'); self.log('Compression started: '+self.mode.get()+(', auto-tune' if controller and tune else ''))
        def work():
            try:
                if controller: result=controller.run()
                else:
                    monitor.start()
                    try: result=engine.run()
                    finally: monitor.stop()
                self.events.put(('complete',result))
            except Exception as e: self.events.put(('error',e))
        threading.Thread(target=work,name='GUI-Compression',daemon=False).start()

    def cancel(self):
        if self.engine and self.busy:
            self.cancel_requested=True; self.cancel_button.configure(state='disabled'); self.status.set('Cancelling…'); self.engine.cancel(); self.log('Cancellation requested.')

    def refresh(self,snap):
        mem=snap['memory']; jobs=snap['jobs']; total=sum(j['file_size'] for j in jobs); done=sum(j['bytes_processed'] for j in jobs)
        for j in jobs:
            iid=self.ids.get(j['job_id'])
            if iid and self.tree.exists(iid): self.tree.item(iid,values=(Path(iid).name,f"{j['file_size']/MIB:.2f}",f"{j['progress']:.1f}%",j['state']))
        self.progress['value']=100*done/total if total else (100 if jobs and all(str(j['state']).upper()=='COMPLETED' for j in jobs) else 0)
        self.metrics['Managed buffers'].set(f"{mem['used_bytes']/MIB:.1f} / {mem['budget_bytes']/MIB:.0f} MiB")
        self.metrics['Worker limit'].set(f"{snap['active_worker_limit']} / {snap['workers']}")
        self.metrics['Throughput'].set(f'{done/MIB/max(time.perf_counter()-self.started,0.001):.1f} MiB/s')
        if total and all(str(j['state']).upper()=='COMPLETED' for j in jobs): self.metrics['Storage saved'].set(f"{100*(1-sum(j['compressed_size'] for j in jobs)/total):.2f}%")
        if self.controller:
            decisions=self.controller.snapshot()['decisions']
            for d in decisions[self.seen:]: self.log(self.describe(d))
            self.seen=len(decisions)

    @staticmethod
    def describe(d):
        text=f"{d['reason']}: workers {d['old_workers']} → {d['new_workers']}"
        if d['old_admission_bytes']!=d['new_admission_bytes']: text+=f"; memory {d['old_admission_bytes']/MIB:.0f} → {d['new_admission_bytes']/MIB:.0f} MiB"
        return text+f" (speed {d['throughput_mib_per_second'] or 0:.0f} MiB/s, other programs {d['competing_cpu_percent']:.0f}% CPU)"

    def toggle_load(self):
        # Starts one busy process per core for up to 30 seconds.
        if self.load_processes:
            self.stop_load(); return
        try:
            self.load_stop=Path(tempfile.mkdtemp(prefix='opti_load_'))/'stop'
            command=[sys.executable,str(Path(__file__).resolve().parent/'pressure_workload.py'),'cpu','--duration','30','--stop-file',str(self.load_stop)]
            for _ in range(self.cores):
                self.load_processes.append(subprocess.Popen(command,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0)))
        except OSError as e:
            self.stop_load(); messagebox.showerror('Cannot start CPU load',self.error_text(e)); return
        self.load_button.configure(text='Stop CPU load'); self.log(f'Simulated CPU load started: {self.cores} busy processes')

    def stop_load(self):
        if not self.load_processes: return
        for p in self.load_processes:
            if p.poll() is None: p.terminate()
        for p in self.load_processes: p.wait()
        self.load_processes=[]
        if self.load_stop: self.load_stop.parent.rmdir()
        self.load_stop=None
        self.load_button.configure(text='Simulate CPU load'); self.log('Simulated CPU load stopped')

    def telemetry(self):
        # GUI-only sampling; does not change the adaptive controller's monitor.
        try:
            self.metrics['Available RAM'].set(f'{psutil.virtual_memory().available/MIB:.0f} MiB')
            self.metrics['Process RAM'].set(f'{self.process.memory_info().rss/MIB:.1f} MiB')
            now=time.monotonic()
            if now-self.last_telemetry >= 0.5:
                system=psutil.cpu_percent(None)
                own=min(100.0,self.process.cpu_percent(None)/self.cores)
                self.metrics['CPU / competing'].set(f'{system:.1f}% / {max(0.0,system-own):.1f}%')
                self.last_telemetry=now
        except (psutil.Error,OSError):
            pass

    @staticmethod
    def error_text(error):
        if isinstance(error,FileExistsError):
            return f'An output file already exists. Choose a different output folder or filename. No existing file will be overwritten.\n\n{error}'
        if isinstance(error,OSError) and (error.errno==errno.ENOSPC or getattr(error,'winerror',None)==112):
            return f'Not enough free disk space. Choose a drive with more free space (such as F: if available).\n\n{error}'
        return str(error)

    def poll(self):
        self.telemetry()
        if self.load_processes and all(p.poll() is not None for p in self.load_processes): self.stop_load()
        try:
            if self.busy and self.engine:
                self.refresh(self.engine.snapshot())
        except Exception as e:
            # A display error must not prevent completion events being handled.
            self.log('Display update: '+str(e))
        try:
            while True:
                kind,value=self.events.get_nowait()
                if kind in ('complete','error') and self.engine:
                    try:
                        snap=value if kind=='complete' else self.engine.snapshot()
                        self.refresh(snap)
                    except Exception as e:
                        self.log('Final display update: '+str(e))
                        snap=None
                    jobs=snap.get('jobs',[]) if snap else []
                    states=[str(j['state']).upper() for j in jobs]
                    if kind=='complete' and states and all(x=='COMPLETED' for x in states):
                        self.progress['value']=100
                        self.status.set('Compression completed (100%)')
                        self.log('Compression completed. Use Verify SHA-256 after decompression.')
                    elif self.cancel_requested and 'CANCELLED' in states and 'FAILED' not in states and not isinstance(value,(TimeoutError,OSError)):
                        self.status.set('Compression cancelled')
                        self.log('Compression cancelled: '+str(value) if kind=='error' else 'Compression cancelled.')
                    else:
                        detail=self.error_text(value) if kind=='error' else 'Not all jobs completed. Check job status and activity log.'
                        self.status.set('Compression failed')
                        self.log(detail)
                        messagebox.showerror('Compression failed',detail)
                elif kind=='error':
                    self.status.set('Operation failed')
                    self.log(self.error_text(value))
                    messagebox.showerror('Operation failed',self.error_text(value))
                else:
                    self.status.set(value); self.log(value)
                    if kind=='verify': self.metrics['Integrity'].set('PASS' if value.startswith('PASS') else 'FAIL')
                self.engine=self.controller=self.monitor=None
                self.set_busy(False)
                self.root.update_idletasks()
        except queue.Empty:
            pass
        self.root.after(200,self.poll)

    def utility(self,fn,kind):
        self.cancel_requested=False; self.set_busy(True); self.status.set('Working…')
        self.metrics['Integrity'].set('—')
        def work():
            try: self.events.put((kind,fn()))
            except Exception as e: self.events.put(('error',e))
        threading.Thread(target=work,daemon=False).start()

    def decompress(self):
        src=filedialog.askopenfilename(filetypes=[('Zstandard','*.zst'),('All files','*.*')]);
        if not src: return
        dst=filedialog.asksaveasfilename(initialfile=Path(src).stem)
        if dst:
            if Path(dst).exists():
                messagebox.showerror('Output exists','Choose a new filename. Existing files will not be overwritten.'); return
            self.utility(lambda:f'Decompressed in {decompress_file(src,dst):.3f} seconds','message')

    def verify(self):
        src=filedialog.askopenfilename(title='Select original file')
        if not src: return
        dst=filedialog.askopenfilename(title='Select restored file')
        if dst: self.utility(lambda:'PASS: SHA-256 hashes match' if verify_files(src,dst) else 'FAIL: SHA-256 hashes differ','verify')

    def graphs(self):
        folder=Path('results/OptiCompress_Final_Graphs')
        if not folder.is_dir(): folder=Path('results')
        if folder.is_dir(): os.startfile(str(folder.resolve()))
        else: messagebox.showinfo('Graphs','Results folder not found.')

    def close(self):
        if self.busy:
            if self.engine and messagebox.askyesno('Compression running','Request cancellation? Close the window after cancellation finishes.'): self.cancel()
            elif not self.engine: messagebox.showinfo('Working','Wait for the current operation to finish.')
            return
        self.stop_load()
        self.root.destroy()

if __name__=='__main__':
    root=tk.Tk(); OptiCompressApp(root); root.mainloop()
