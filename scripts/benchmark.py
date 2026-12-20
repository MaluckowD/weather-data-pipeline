import argparse
import csv
import io
import statistics
import subprocess
import time
import uuid
from collections import defaultdict

BASE = ['docker', 'compose', 'exec', '-T', 'clickhouse', 'sh', '-ec',
        'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"',
        'clickhouse-client']


def ch(sql, query_id=None):
    args = BASE + (['--query_id', query_id] if query_id else []) + ['--query', sql]
    return subprocess.run(args, check=True, text=True, encoding='utf-8', capture_output=True).stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runs', type=int, default=5)
    parser.add_argument('--month', default='2024-01-01')
    args = parser.parse_args()
    from datetime import date
    month = date.fromisoformat(args.month)
    if month.day != 1 or args.runs < 1:
        parser.error('month must be first day; runs must be positive')
    end = date(month.year + (month.month == 12), month.month % 12 + 1, 1)
    start, end = month.isoformat(), end.isoformat()
    fraw = f"v_date >= toDate('{start}') AND v_date < toDate('{end}')"
    fclean = f"`date` >= toDateTime('{start} 00:00:00','Asia/Kolkata') AND `date` < toDateTime('{end} 00:00:00','Asia/Kolkata')"
    select = 'city, count() AS n, sum(precipitation_sum) AS total_rain, avg(temperature_2m_mean) AS avg_temp'
    raw = f'''SELECT city, count() AS n, sum(v_precipitation_sum) AS total_rain, avg(v_temperature_2m_mean) AS avg_temp
        FROM staging.weather_classified WHERE error_reason = '' AND {fraw} GROUP BY city ORDER BY city'''
    clean = f'SELECT {select} FROM storage.weather_clean WHERE {fclean} GROUP BY city ORDER BY city'
    mart = f'''SELECT city, countMerge(events_cnt) AS n, sumMerge(precipitation_total) AS total_rain,
        avgMerge(temp_avg) AS avg_temp FROM data_marts.weather_monthly_mart WHERE month=toDate('{start}')
        GROUP BY city ORDER BY city'''
    skip = 'SELECT count(), avg(temperature_2m_mean) FROM storage.weather_clean WHERE temperature_2m_mean < -5'
    common = ' SETTINGS use_query_cache=0, use_query_condition_cache=0, log_queries=1'
    disabled = ', optimize_use_projections=0, use_skip_indexes=0'
    cases = {'raw': raw+common, 'clean_no_optimization': clean+common+disabled,
             'clean_optimized': clean+common, 'monthly_mart': mart+common,
             'skip_off': skip+common+disabled, 'skip_on': skip+common+', optimize_use_projections=0'}
    def rows(sql):
        return list(csv.reader(io.StringIO(ch(sql+' FORMAT CSV')), quoting=csv.QUOTE_MINIMAL))
    def equivalent(a,b):
        if len(a)!=len(b): return False
        for x,y in zip(a,b):
            if len(x)!=len(y): return False
            for v,w in zip(x,y):
                if v==w: continue
                try:
                    if abs(float(v)-float(w)) > 1e-7 * max(1,abs(float(v)),abs(float(w))): return False
                except ValueError: return False
        return True
    ref = rows(cases['raw'])
    if not ref:
        raise RuntimeError('No data for chosen month: load full dataset or choose --month')
    for name in ('clean_no_optimization','clean_optimized','monthly_mart'):
        if not equivalent(ref, rows(cases[name])):
            raise RuntimeError(f'Result mismatch for {name}; check pipeline balance, stop producer and finish ETL')
    if not equivalent(rows(cases['skip_off']), rows(cases['skip_on'])):
        raise RuntimeError('Skip index result mismatch')
    ids = {}
    prefix = 'lr8_'+uuid.uuid4().hex[:12]
    for run in range(args.runs):
        for name, sql in cases.items():
            qid = f'{prefix}_{name}_{run}'
            ch(sql, qid)
            ids[qid] = name
    ch('SYSTEM FLUSH LOGS')
    q = f"SELECT query_id,query_duration_ms,read_rows,read_bytes FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'{prefix}') ORDER BY query_id FORMAT CSVWithNames"
    measured = list(csv.DictReader(io.StringIO(ch(q))))
    if len(measured) != len(ids):
        time.sleep(3); ch('SYSTEM FLUSH LOGS'); measured = list(csv.DictReader(io.StringIO(ch(q))))
    if len(measured) != len(ids):
        raise RuntimeError(f'Expected {len(ids)} query_log entries; got {len(measured)}')
    grouped = defaultdict(list)
    for row in measured:
        row['case'] = ids[row['query_id']]
        grouped[row['case']].append(row)
    text = ['# Фактические замеры ClickHouse', '', f'Месяц: {start}; повторений: {args.runs}; кэш результатов выключен.', '',
            'Результаты основных запросов сопоставлены численно до замеров.', '',
            '| Сценарий | Медиана ms | Медиана read_rows | Медиана read_bytes |', '|---|---:|---:|---:|']
    for name in cases:
        vals = [statistics.median(int(r[k]) for r in grouped[name]) for k in ('query_duration_ms','read_rows','read_bytes')]
        text.append(f'| {name} | {vals[0]} | {vals[1]} | {vals[2]} |')
    print('\n'.join(text))
    for name in ('clean_no_optimization','clean_optimized','skip_off','skip_on'):
        print(f'\nEXPLAIN: {name}')
        print(ch('EXPLAIN indexes=1, projections=1 '+cases[name]))


if __name__ == '__main__':
    main()
