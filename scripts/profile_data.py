import argparse
import hashlib
import json
import math
import statistics
import sys
from collections import Counter
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from weather_schema import COLUMNS, CITIES, WEATHER_CODES
from stream_generator import iter_rows


def classify(row):
    try:
        value = date.fromisoformat(row['date'])
        if value.isoformat() != row['date'] or not date(2020, 1, 1) <= value <= date.today():
            return 'invalid_date'
    except (ValueError, TypeError):
        return 'invalid_date'
    if row['city'] not in CITIES:
        return 'invalid_city'
    v = {}
    for c in COLUMNS[2:]:
        try:
            v[c] = float(row[c])
            if not math.isfinite(v[c]):
                raise ValueError('nonfinite')
        except (TypeError, ValueError):
            return 'invalid_number_' + c
    for c in COLUMNS[2:6]:
        if not -90 <= v[c] <= 65:
            return 'out_of_range_' + c
    checks = [
        (not v['temperature_2m_min'] <= v['temperature_2m_mean'] <= v['temperature_2m_max'], 'inconsistent_temperature'),
        (v['precipitation_sum'] < 0, 'invalid_precipitation'),
        (not 0 <= v['precipitation_hours'] <= 24, 'invalid_precipitation_hours'),
        (not 0 <= v['relative_humidity_2m_mean'] <= 100, 'invalid_humidity'),
        (v['wind_speed_10m_max'] < 0, 'invalid_wind_speed'),
        (not 0 <= v['wind_direction_10m_dominant'] <= 360, 'invalid_wind_direction'),
        (v['shortwave_radiation_sum'] < 0, 'invalid_radiation'),
        (v['et0_fao_evapotranspiration'] < 0, 'invalid_evapotranspiration'),
        (v['weather_code'] not in WEATHER_CODES, 'invalid_weather_code'),
    ]
    return next((reason for failed, reason in checks if failed), 'valid')


def profile(path):
    keys = set()
    duplicates = 0
    counts, nulls, cities = Counter(), Counter(), Counter()
    numeric = {c: [] for c in COLUMNS[2:]}
    first, last = None, None
    rows = 0
    for rows, row in iter_rows(path):
        counts[classify(row)] += 1
        key = (row['date'], row['city'])
        duplicates += key in keys
        keys.add(key)
        cities[row['city']] += 1
        try:
            d = date.fromisoformat(row['date'])
            first = d if first is None else min(first, d)
            last = d if last is None else max(last, d)
        except ValueError:
            pass
        for c in COLUMNS:
            if not row[c].strip():
                nulls[c] += 1
            if c in numeric:
                try:
                    x = float(row[c])
                    if math.isfinite(x):
                        numeric[c].append(x)
                except ValueError:
                    pass
    stats = {c: {'min': min(xs), 'max': max(xs), 'mean': statistics.fmean(xs), 'finite_count': len(xs)}
             for c, xs in numeric.items() if xs}
    return {'rows': rows, 'columns': len(COLUMNS), 'cities': len(cities), 'date_min': str(first), 'date_max': str(last),
            'duplicates_city_date': duplicates, 'nulls': {c: nulls[c] for c in COLUMNS},
            'rules': dict(counts), 'stats': stats, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--csv', type=Path, default=Path('data/weather_daily.csv'))
    args = parser.parse_args()
    result = profile(args.csv)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    if result['rows'] < 100000:
        raise SystemExit('CSV has fewer than 100000 records')


if __name__ == '__main__':
    main()
