import argparse
import hashlib
import json
import random
import shutil
from pathlib import Path

MIB = 1024 ** 2
BLOCK = MIB
SPECS = [
    ('repetitive_100mb.txt', 100, 'text'),
    ('structured_100mb.csv', 100, 'csv'),
    ('system_100mb.log', 100, 'log'),
    ('random_100mb.bin', 100, 'random'),
    ('mixed_100mb.bin', 100, 'mixed'),
    ('structured_500mb.csv', 500, 'csv'),
    ('mixed_500mb.bin', 500, 'mixed'),
    ('small_5mb.txt', 5, 'text'),
    ('medium_25mb.txt', 25, 'text'),
]


def blocks(kind, seed):
    rng = random.Random(seed)
    index = 0
    if kind == 'csv':
        yield b'id,device,temperature,humidity,status\n'
    while True:
        if kind == 'random':
            yield rng.randbytes(BLOCK)
        elif kind == 'mixed':
            yield (b'OptiCompress sensor record: normal\n' * 32768)[:BLOCK // 2] + rng.randbytes(BLOCK // 2)
        elif kind == 'text':
            line = b'OptiCompress resource-aware parallel compression benchmark.\n'
            yield line * (BLOCK // len(line))
        else:
            rows = []
            for _ in range(8192):
                index += 1
                device = rng.randrange(1, 101)
                temp = rng.randrange(180, 450) / 10
                humidity = rng.randrange(30, 91)
                status = rng.choice(('OK', 'OK', 'OK', 'WARN'))
                if kind == 'csv':
                    row = f'{index},{device},{temp:.1f},{humidity},{status}\n'
                else:
                    row = f'2026-12-06T{index//3600%24:02d}:{index//60%60:02d}:{index%60:02d} {status} device={device} temp={temp:.1f} humidity={humidity} event={index}\n'
                rows.append(row)
            yield ''.join(rows).encode('ascii')


def generate(path, size, kind, seed):
    digest = hashlib.sha256()
    remaining = size
    with path.open('xb') as f:
        try:
            for block in blocks(kind, seed):
                if len(block) >= remaining:
                    # Preserve complete text records; pad the final record
                    # with spaces to obtain the exact target byte count.
                    if kind in ('csv', 'log', 'text'):
                        cut = block[:remaining]
                        end = cut.rfind(b'\n') + 1
                        block = cut[:end] + b' ' * (remaining-end)
                    else:
                        block = block[:remaining]
                f.write(block)
                digest.update(block)
                remaining -= len(block)
                if remaining == 0:
                    break
        except BaseException:
            f.close()
            path.unlink(missing_ok=True)
            raise
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output-dir', type=Path, default=Path('datasets/benchmark'))
    parser.add_argument('--smoke', action='store_true', help='Generate 1 MiB per file for a quick test')
    args = parser.parse_args()
    root = args.output_dir
    root.mkdir(parents=True, exist_ok=True)
    specs = [(name, 1 if args.smoke else size, kind) for name, size, kind in SPECS]
    manifest = root / 'manifest.json'
    if manifest.exists() or any((root / name).exists() for name, _, _ in specs):
        raise SystemExit('Destination contains benchmark files. Choose a new output directory; no files overwritten.')
    total = sum(size * MIB for _, size, _ in specs)
    if shutil.disk_usage(root).free < total + 3 * 1024**3:
        raise SystemExit('Insufficient free space: generation must leave at least 3 GiB free.')
    records = []
    for i, (name, size, kind) in enumerate(specs):
        path = root / name
        seed = 323 + i
        digest = generate(path, size * MIB, kind, seed)
        records.append(dict(filename=name, size_bytes=path.stat().st_size, kind=kind, seed=seed, sha256=digest))
        print(f'Created {name}: {size} MiB', flush=True)
    with manifest.open('x', encoding='utf-8') as f:
        json.dump({'synthetic': True, 'smoke': args.smoke, 'files': records}, f, indent=2)
    print(f'Total: {total/MIB:.0f} MiB; manifest: {manifest}')


if __name__ == '__main__':
    main()
