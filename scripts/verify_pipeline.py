import argparse
import json
import time
from benchmark import ch

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--expected', type=int, required=True)
parser.add_argument('--timeout', type=int, default=900)
args = parser.parse_args()
if args.expected < 1: parser.error('expected must be positive')
query = '''SELECT
  (SELECT count() FROM staging.weather_raw) AS physical_raw,
  (SELECT uniqExact(tuple(_topic,_partition,_offset)) FROM staging.weather_raw) AS unique_raw,
  (SELECT count() FROM storage.weather_clean) AS clean,
  (SELECT count() FROM staging.weather_errors) AS errors,
  (SELECT count() FROM (SELECT DISTINCT _topic,_partition,_offset FROM staging.weather_raw
    WHERE (_topic,_partition,_offset) NOT IN (SELECT _topic,_partition,_offset FROM storage.weather_clean
    UNION ALL SELECT _topic,_partition,_offset FROM staging.weather_errors))) AS pending,
  (SELECT count()-uniqExact(tuple(_topic,_partition,_offset)) FROM (SELECT _topic,_partition,_offset FROM storage.weather_clean
    UNION ALL SELECT _topic,_partition,_offset FROM staging.weather_errors)) AS duplicate_targets,
  (SELECT countMerge(events_cnt) FROM data_marts.weather_daily_mart) AS daily,
  (SELECT countMerge(events_cnt) FROM data_marts.weather_monthly_mart) AS monthly
FORMAT JSONEachRow'''
deadline = time.monotonic()+args.timeout
while True:
    r = {k:int(v) for k,v in json.loads(ch(query)).items()}
    print(r,flush=True)
    ok = (r['unique_raw']==args.expected==r['clean']+r['errors'] and r['pending']==0
          and r['duplicate_targets']==0 and r['clean']==r['daily']==r['monthly'])
    if ok or time.monotonic() >= deadline: break
    time.sleep(5)
print(json.dumps({'passed':ok,'expected':args.expected,**r},indent=2),flush=True)
if not ok: raise SystemExit('Pipeline did not reach expected balance. Inspect Airflow and Kafka logs.')
