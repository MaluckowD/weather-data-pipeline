import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

from urllib.parse import urlparse


ROOT = Path(__file__).resolve().parents[1]
PROJECT = 'lr8-weather'
DAGS = {'weather_incremental_etl_dag', 'weather_kafka_watcher_dag'}
GROUPS = ('clickhouse_weather_group', 'airflow_kafka_watcher_group')
COMPOSE = ['docker', 'compose', '--project-directory', str(ROOT),
           '--env-file', str(ROOT / '.env'), '-f', str(ROOT / 'compose.yaml'),
           '-p', PROJECT]
SERVICES = {'kafka', 'kafka-init', 'clickhouse', 'airflow-postgres', 'airflow-init',
            'airflow-scheduler', 'airflow-triggerer', 'airflow-webserver'}


class StandError(Exception):
    pass


def run(args, *, capture=False, check=True, timeout=None):
    env = os.environ.copy()
    # Передаём имя Compose-проекта проверочному скрипту.
    env.update(COMPOSE_PROJECT_NAME=PROJECT, COMPOSE_FILE=str(ROOT / 'compose.yaml'))
    env.setdefault('VM_HOST_IP', detect_vm_ip())
    try:
        result = subprocess.run(args, cwd=ROOT, env=env, text=True, encoding='utf-8',
                                errors='replace', capture_output=capture, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise StandError(f'Command timed out: {args[0]}') from exc
    if check and result.returncode:
        detail = (result.stdout + result.stderr).strip() if capture else ''
        raise StandError(f'Command failed (exit {result.returncode}): '
                         + ' '.join(map(str, args[:5])) + ('\n' + detail if detail else ''))
    return result


def detect_vm_ip():
    try:
        result = subprocess.run(['hostname', '-I'], capture_output=True, text=True,
                                check=False, timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        return 'localhost'
    for address in result.stdout.split():
        if address.startswith(('127.', '172.')) or address == '::1':
            continue
        if address.count('.') == 3:
            return address
    return 'localhost'


def compose(*args, **kwargs):
    return run(COMPOSE + list(args), **kwargs)


def script(name, *args, **kwargs):
    return run([sys.executable, str(ROOT / 'scripts' / name), *map(str, args)], **kwargs)


def json_output(output):
    for match in reversed(list(re.finditer(r'(?m)^\s*[\[{]', output))):
        try:
            return json.loads(output[match.start():])
        except json.JSONDecodeError:
            continue
    raise StandError('Expected JSON output from Docker/Airflow; received:\n' + output[-2000:])


def service_rows(output):
    if output.lstrip().startswith('['):
        return json.loads(output)
    return [json.loads(line) for line in output.splitlines() if line.strip()]


def parse_offsets(output):
    offsets = {}
    for line in output.splitlines():
        match = re.fullmatch(r'weather_stream:(\d+):(\d+)', line.strip())
        if match:
            offsets[int(match[1])] = int(match[2])
    if set(offsets) != {0, 1, 2}:
        raise StandError('Expected weather_stream with exactly 3 partitions.\n' + output)
    return offsets


def group_drained(output, group):
    rows = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 6 and fields[:2] == [group, 'weather_stream']:
            if not all(value.isdigit() for value in fields[2:6]):
                return False
            partition, current, end, lag = map(int, fields[2:6])
            rows[partition] = current == end and lag == 0
    return set(rows) == {0, 1, 2} and all(rows.values())


def load_action(end_offsets, counts, expected):
    sent = sum(end_offsets.values())
    if sent == 0 and not any(counts):
        return 'send'
    if sent == expected:
        return 'verify'
    raise StandError(
        f'The stand is not empty: Kafka contains {sent} messages; '
        f'this CSV has {expected} rows. Automatic replay is disabled to prevent duplicates.\n'
        'Use start.py to keep existing data, or reset.py followed by load.py for a clean run.')


def wait_until(label, timeout, probe, interval=5):
    print(label, flush=True)
    deadline = time.monotonic() + timeout
    last_notice = time.monotonic()
    while True:
        if probe():
            print('  OK', flush=True)
            return
        now = time.monotonic()
        if now >= deadline:
            raise StandError(f'Timed out: {label}')
        if now - last_notice >= 30:
            print('  Still waiting...', flush=True)
            last_notice = now
        time.sleep(min(interval, deadline - now))


def preflight():
    if sys.version_info < (3, 11):
        raise StandError('Python 3.11 or newer is required.')
    if not shutil.which('docker'):
        raise StandError('Docker is not installed or is not in PATH.')
    run(['docker', 'compose', 'version'], capture=True, timeout=30)
    result = run(['docker', 'info', '--format', '{{.OSType}}'],
                 capture=True, check=False, timeout=30)
    if result.returncode:
        raise StandError('Docker engine is unavailable. Start Docker Desktop or the Docker '
                         'service, then retry.\n' + result.stderr.strip())
    if result.stdout.strip() != 'linux':
        raise StandError('Start Docker with Linux containers (Docker Desktop: WSL2/Linux engine).')


def containers_ready():
    rows = service_rows(compose('ps', '-a', '--format', 'json', capture=True).stdout)
    by_service = {row['Service']: row for row in rows}
    if not SERVICES.issubset(by_service):
        return False
    ready = True
    for name in SERVICES:
        row = by_service[name]
        state = row.get('State')
        if name.endswith('-init'):
            if state == 'exited' and int(row.get('ExitCode', -1)) != 0:
                raise StandError(f'{name} failed. Inspect: docker compose logs {name}')
            ready &= state == 'exited' and int(row.get('ExitCode', -1)) == 0
        else:
            if state in ('exited', 'dead', 'restarting') or row.get('Health') == 'unhealthy':
                raise StandError(f'{name} is {state}/{row.get("Health", "")}. '
                                 f'Inspect: docker compose logs {name}')
            ready &= state == 'running'
            if name in ('kafka', 'clickhouse', 'airflow-postgres'):
                ready &= row.get('Health') == 'healthy'
    return ready


def airflow_ready():
    code = ("import json,urllib.request; "
            "d=json.load(urllib.request.urlopen('http://127.0.0.1:8080/health',timeout=5)); "
            "raise SystemExit(0 if all(d.get(k,{}).get('status')=='healthy' "
            "for k in ('metadatabase','scheduler','triggerer')) else 1)")
    try:
        result = compose('exec', '-T', 'airflow-webserver', 'python', '-c', code,
                         capture=True, check=False, timeout=20)
    except StandError:
        # При медленном запуске Airflow проверяем готовность повторно.
        return False
    return result.returncode == 0


def dags_ready():
    errors = json_output(compose('exec', '-T', 'airflow-scheduler', 'airflow', 'dags',
                                 'list-import-errors', '--output', 'json', capture=True).stdout)
    if errors:
        raise StandError('DAG import errors:\n' + json.dumps(errors, ensure_ascii=False, indent=2))
    dags = json_output(compose('exec', '-T', 'airflow-scheduler', 'airflow', 'dags',
                               'list', '--output', 'json', capture=True).stdout)
    return DAGS.issubset({dag['dag_id'] for dag in dags if dag.get('is_paused') is not None})


def prepare_data():
    csv = ROOT / 'data' / 'weather_daily.csv'
    if not csv.exists():
        print('Downloading the pinned CSV snapshot...', flush=True)
        script('download_data.py')
    print('Profiling the local CSV...', flush=True)
    result = json.loads(script('profile_data.py', capture=True).stdout)
    print(f"CSV: {result['rows']} rows, {result['columns']} columns, "
          f"{result['cities']} cities; SHA256: {result['sha256']}", flush=True)
    return result['rows']


def group_probe(group):
    result = compose('exec', '-T', 'kafka', '/opt/kafka/bin/kafka-consumer-groups.sh',
                     '--bootstrap-server', 'kafka:9092', '--describe', '--group', group,
                     capture=True, check=False, timeout=60)
    return result.returncode == 0 and group_drained(result.stdout, group)


def start(args):
    print('Building and starting the Compose project lr8-weather...', flush=True)
    compose('up', '-d', '--build')
    wait_until('Waiting for services and successful initialization...', args.timeout, containers_ready)
    wait_until('Waiting for Airflow webserver, scheduler and triggerer...', args.timeout, airflow_ready)
    wait_until('Waiting for both DAGs; checking import errors...', args.timeout, dags_ready)
    for dag in sorted(DAGS):
        compose('exec', '-T', 'airflow-scheduler', 'airflow', 'dags', 'unpause', dag, capture=True)
    print('Infrastructure is ready. No messages were sent; existing data was preserved.\n'
          'On a fresh/reset stand, weather tables are empty.\n'
          'Run: python load.py to send the full CSV and verify the pipeline.', flush=True)
    if args.load:
        load(args)
    compose('ps', '-a')
    host_ip = detect_vm_ip()
    print(f'\nAirflow: http://{host_ip}:8080  login: admin  password: admin\n'
          'An idle Kafka sensor in deferred state is normal.', flush=True)


def load(args):
    if not containers_ready():
        raise StandError('The stand is not ready. Run start.py first.')
    wait_until('Waiting for Airflow before sending data...', args.timeout, airflow_ready)
    wait_until('Checking both DAGs before sending data...', args.timeout, dags_ready)
    for dag in sorted(DAGS):
        compose('exec', '-T', 'airflow-scheduler', 'airflow', 'dags', 'unpause', dag, capture=True)
    expected = prepare_data()
    load_data(args, expected)


def load_data(args, expected):
    offsets = parse_offsets(compose(
        'exec', '-T', 'kafka', '/opt/kafka/bin/kafka-get-offsets.sh',
        '--bootstrap-server', 'kafka:9092', '--topic', 'weather_stream', '--time', '-1',
        capture=True).stdout)
    counts = compose('exec', '-T', 'clickhouse', 'clickhouse-client', '--user', 'lab',
                     '--password', 'lab', '--query',
                     'SELECT (SELECT count() FROM staging.weather_raw), '
                     '(SELECT count() FROM storage.weather_clean), '
                     '(SELECT count() FROM staging.weather_errors)', capture=True).stdout
    action = load_action(offsets, [int(n) for n in counts.split()], expected)
    if action == 'send':
        print(f'Sending {expected} CSV rows to Kafka (once)...', flush=True)
        compose('exec', '-T', 'airflow-scheduler', 'python',
                '/opt/airflow/scripts/stream_generator.py', '--csv',
                '/opt/airflow/data/weather_daily.csv', '--broker', 'kafka:9092')
    else:
        print('The full message count is already in Kafka; skipping CSV replay.', flush=True)
    print('Checking row balances, duplicate identities and both marts...', flush=True)
    script('verify_pipeline.py', '--expected', expected, '--timeout', args.timeout)
    for group in GROUPS:
        wait_until(f'Waiting for LAG=0 in {group}...', args.timeout,
                   lambda group=group: group_probe(group), interval=10)
    print('Full pipeline verification PASSED.', flush=True)


def main(action):
    descriptions = {
        'start': 'Start services and enable DAGs. No CSV is sent by default; existing data is preserved.',
        'reset': 'DELETE all volumes of lr8-weather, then start an EMPTY stand.',
        'load': 'Send the full CSV to a running stand and verify the pipeline.',
    }
    parser = argparse.ArgumentParser(description=descriptions[action])
    if action != 'load':
        group = parser.add_mutually_exclusive_group()
        group.add_argument('--load', action='store_true',
                           help='Explicitly send the full CSV after startup and verify the pipeline.')
        group.add_argument('--no-load', dest='load', action='store_false',
                           help='Compatibility alias: no CSV is sent (already the default).')
        parser.set_defaults(load=False)
    parser.add_argument('--timeout', type=int, default=1800,
                        help='Maximum wait per readiness/processing stage, seconds (default: 1800).')
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error('--timeout must be positive')
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(errors='replace')
    try:
        preflight()
        if action == 'load' and not (ROOT / '.env').exists():
            raise StandError('The stand is not initialized. Run start.py first.')
        script('init_env.py')
        compose('config', '--quiet')
        if action == 'reset':
            print('Deleting ONLY lr8-weather containers and volumes: '
                  'ClickHouse, PostgreSQL, Kafka offsets/messages and Airflow logs.', flush=True)
            compose('down', '--volumes', '--remove-orphans')
        if action == 'load':
            load(args)
        else:
            start(args)
    except (StandError, OSError, ValueError) as exc:
        print(f'\nERROR: {exc}', file=sys.stderr, flush=True)
        print('Inspect: docker compose ps -a\n'
              '        docker compose logs --tail=80\n'
              'No additional reset or CSV replay is attempted after an error.', file=sys.stderr)
        raise SystemExit(1)
    except KeyboardInterrupt:
        print('\nInterrupted. Containers/data were left in their current state.\n'
              'Run start.py to start services, load.py to check/send the full CSV, '
              'or reset.py for an empty stand.', file=sys.stderr)
        raise SystemExit(130)
