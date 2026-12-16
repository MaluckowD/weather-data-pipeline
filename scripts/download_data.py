import argparse
import csv
import hashlib
import json
import urllib.request
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--revision', default='0367cf5f7077d3d22a6fe597dcd1502649837fcd')
parser.add_argument('--output', type=Path, default=Path('data/weather_daily.csv'))
args = parser.parse_args()
url = f'https://huggingface.co/datasets/AkshayKarthick/india-weather-air-quality/resolve/{args.revision}/weather_daily.csv'
args.output.parent.mkdir(parents=True, exist_ok=True)
if args.output.exists():
    raise SystemExit(f'{args.output} already exists; remove it explicitly to replace')
tmp = args.output.with_suffix('.tmp')
h = hashlib.sha256()
try:
    with urllib.request.urlopen(url, timeout=90) as response, tmp.open('wb') as out:
        while chunk := response.read(1024 * 1024):
            h.update(chunk)
            out.write(chunk)
    with tmp.open(encoding='utf-8-sig', newline='') as f:
        count = sum(1 for _ in csv.DictReader(f))
    if count < 100000:
        raise ValueError(f'Only {count} rows downloaded')
    tmp.replace(args.output)
finally:
    tmp.unlink(missing_ok=True)
meta = {'url': url, 'rows': count, 'bytes': args.output.stat().st_size, 'sha256': h.hexdigest()}
print(json.dumps(meta, indent=2))
