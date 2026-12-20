import argparse
import hashlib
import json
import time
from pathlib import Path

MIB = 1024 * 1024


def emit(**values):
    print(json.dumps(values), flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('kind', choices=['cpu', 'memory'])
    p.add_argument('--duration', type=float, default=30)
    p.add_argument('--memory-mib', type=int, default=512)
    p.add_argument('--stop-file', type=Path, required=True)
    a = p.parse_args()
    if not 0 < a.duration <= 60 or not 1 <= a.memory_mib <= 512:
        p.error('Invalid workload limits')
    buffer = None
    if a.kind == 'memory':
        buffer = bytearray(a.memory_mib * MIB)
        for i in range(0, len(buffer), 4096):
            buffer[i] = 1
    emit(event='ready', kind=a.kind, timestamp=time.time())
    deadline = time.monotonic() + a.duration
    data = b'OptiCompress CPU workload' * 4096
    while time.monotonic() < deadline and not a.stop_file.exists():
        start = time.time()
        end = time.monotonic() + .2
        operations = 0
        if a.kind == 'cpu':
            while time.monotonic() < end:
                hashlib.sha256(data).digest()
                operations += 1
        else:
            time.sleep(.2)
        emit(event='sample', start=start, end=time.time(), operations=operations)
    del buffer
    emit(event='stopped', timestamp=time.time())


if __name__ == '__main__':
    main()
