import hashlib
import logging
from datetime import datetime

import pendulum
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from weather_common import DEFAULT_ARGS
from weather_schema import COLUMNS

CLICKHOUSE_CONN_ID = 'click_test'
CUTOFF = "record_inserted_at <= now64(3, 'Europe/Moscow') - INTERVAL 3 SECOND"
STATE = 'staging.weather_etl_watermarks'
KEYS = 'staging.weather_batch_keys'
INITIAL_WATERMARK = '1970-01-02 00:00:00.000'
BASE_COLS = ', '.join(f'`{c}`' for c in COLUMNS) + ', _message_timestamp, _topic, _partition, _offset'

default_args = {
    **DEFAULT_ARGS,
    "start_date": pendulum.datetime(2025, 1, 1, tz="Europe/Moscow"),
}


class WeatherDB:
    def __init__(self):
        self.hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
        self.hook.log_sql = False

    def get_first(self, sql):
        logging.info('SQL перед выполнением в ClickHouse:\n%s', sql)
        return self.hook.get_first(sql)

    def run(self, sql):
        logging.info('SQL перед выполнением в ClickHouse:\n%s', sql)
        return self.hook.run(sql)


def literal_time(value):
    dt = datetime.fromisoformat(str(value))
    return "'" + dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3] + "'"


with DAG(
    dag_id="weather_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "weather", "lab8"],
) as dag:
    wait_for_raw_data = SqlSensor(
        task_id='wait_for_raw_data',
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            {% set signal = dag_run.conf.get('signal') %}
            {% if signal %}
            {% set offsets = dag_run.conf.get('offsets', {}) %}
            {% set signal_partition = signal['partition'] | string %}
            {% set signal_offset = [signal['offset'], offsets.get(signal_partition, -1)] | max %}
            SELECT uniqExact(tuple(_partition, _offset)) = {{
                (offsets | length) + (0 if signal_partition in offsets else 1)
            }}
            FROM staging.weather_raw
            WHERE _topic = 'weather_stream'
              AND (_partition, _offset) IN (
                  ({{ signal['partition'] | int }}, {{ signal_offset | int }})
                  {% for partition, offset in offsets.items() if partition != signal_partition %}
                  , ({{ partition | int }}, {{ offset | int }})
                  {% endfor %}
              )
              AND record_inserted_at <= now64(3, 'Europe/Moscow') - INTERVAL 3 SECOND
            {% else %}
            SELECT 1
            {% endif %}
        """,
        mode='reschedule', poke_interval=5, timeout=120, sla=None,
    )

    @task_group(group_id='load_group')
    def load_group():
        upper = SQLExecuteQueryOperator(
            task_id='get_max_raw_inserted_at',
            conn_id=CLICKHOUSE_CONN_ID,
            sql=f'''SELECT toString(maxOrNull(record_inserted_at))
                    FROM staging.weather_raw
                    WHERE {CUTOFF}
                      AND record_inserted_at > (
                          SELECT coalesce(maxOrNullIf(upper_bound, completed = 1),
                                          toDateTime64('{INITIAL_WATERMARK}', 3, 'Europe/Moscow'))
                          FROM {STATE}
                      )''',
            do_xcom_push=True,
        )

        @task(task_id='prepare_batch')
        def prepare_batch(upper_result):
            db = WeatherDB()
            batch_id = hashlib.sha256(get_current_context()['run_id'].encode()).hexdigest()
            previous, state_rows = db.get_first(f'''SELECT
                toString(maxOrNullIf(upper_bound, completed = 1)), count()
                FROM {STATE}''')
            previous = previous or INITIAL_WATERMARK
            if not state_rows and any(db.get_first(f'SELECT 1 FROM {table} LIMIT 1')
                                      for table in ('storage.weather_clean', 'staging.weather_errors')):
                raise AirflowException('Existing target data has no ETL watermark. Initialize a clean lab stand.')
            pending = db.get_first(f'''SELECT batch_id, toString(upper_bound)
                FROM {STATE}
                WHERE lower_bound = {literal_time(previous)} AND completed = 0
                ORDER BY upper_bound LIMIT 1''')
            if pending:
                batch_id, watermark = pending
            else:
                watermark = upper_result[0][0]
                if watermark is None:
                    return {'batch_id': batch_id, 'expected': 0}
                db.run(f'''INSERT INTO {STATE} (batch_id, lower_bound, upper_bound, completed)
                    VALUES ('{batch_id}', {literal_time(previous)}, {literal_time(watermark)}, 0)''')
            lower, upper_time = literal_time(previous), literal_time(watermark)
            raw = f'''FROM staging.weather_raw
                WHERE record_inserted_at > {lower} AND record_inserted_at <= {upper_time}'''
            count, start = db.get_first(f'SELECT count(), toString(minOrNull(record_inserted_at)) {raw}')
            if not count:
                raise AirflowException(f'No raw records found for reserved batch {batch_id}')
            count_keys = f'''SELECT count() FROM {KEYS} FINAL
                WHERE batch_id = '{batch_id}'
                  AND raw_record_inserted_at BETWEEN {literal_time(start)} AND {upper_time}'''
            expected = db.get_first(count_keys)[0] if pending else 0
            if expected != count:
                db.run(f'''INSERT INTO {KEYS}
                    (batch_id, _topic, _partition, _offset, raw_record_inserted_at)
                    SELECT '{batch_id}', _topic, _partition, _offset, record_inserted_at
                    {raw}''')
                expected = db.get_first(count_keys)[0]
            if expected != count:
                raise AirflowException(f'Batch {batch_id}: raw={count}, keys={expected}')
            return {'batch_id': batch_id, 'expected': int(expected), 'start': start,
                    'end': watermark, 'previous': previous}

        def load(batch, valid):
            if not batch['expected']:
                return 0
            db = WeatherDB()
            bid = batch['batch_id']
            target = 'storage.weather_clean' if valid else 'staging.weather_errors'
            view = 'staging.weather_valid_view' if valid else 'staging.weather_errors_view'
            cols = BASE_COLS + (', raw_record_inserted_at' if valid else ', _error, _raw_message, raw_record_inserted_at, error_reason')
            start, end = literal_time(batch['start']), literal_time(batch['end'])
            source = f'{view}(inserted_at_start = {start}, inserted_at_end = {end})'
            saved = f'''FROM {target} WHERE etl_batch_id = '{bid}'
                        AND raw_record_inserted_at BETWEEN {start} AND {end}'''
            count_sql = f'SELECT count() {saved}'
            existing = int(db.get_first(count_sql)[0])
            get_current_context()['ti'].xcom_push(key='already_saved', value=existing)
            recovery = ''
            if existing:
                expected = int(db.get_first(f'SELECT count() FROM {source}')[0])
                if existing == expected:
                    return 0
                if existing > expected:
                    raise AirflowException(f'Too many rows in {target} for batch {bid}')
                recovery = f'''LEFT ALL JOIN (
                    SELECT _topic, _partition, _offset, 1 AS already_saved {saved}
                ) AS saved_rows USING (_topic, _partition, _offset)
                WHERE ifNull(already_saved, 0) = 0
                SETTINGS join_algorithm = 'partial_merge' '''
            db.run(f'''INSERT INTO {target} ({cols}, etl_batch_id)
                SELECT {cols}, '{bid}' AS etl_batch_id
                FROM {source} AS incoming {recovery}''')
            return int(db.get_first(count_sql)[0]) - existing

        @task(task_id='load_valid_data')
        def load_valid_data(batch):
            return load(batch, True)

        @task(task_id='load_error_data')
        def load_error_data(batch):
            return load(batch, False)

        wait_for_raw_data >> upper
        batch = prepare_batch(upper.output)
        return {'batch': batch, 'valid': load_valid_data(batch), 'errors': load_error_data(batch)}

    @task(task_id='check_results')
    def check_results(batch, inserted_rows, inserted_errors):
        summary = {'inserted_rows': inserted_rows, 'inserted_errors': inserted_errors,
                   'expected': batch['expected'], 'batch_id': batch['batch_id']}
        if not batch['expected']:
            return summary
        ti = get_current_context()['ti']
        saved_rows = ti.xcom_pull(task_ids='load_group.load_valid_data', key='already_saved')
        saved_errors = ti.xcom_pull(task_ids='load_group.load_error_data', key='already_saved')
        summary.update(total_rows=saved_rows + inserted_rows, total_errors=saved_errors + inserted_errors)
        if summary['total_rows'] + summary['total_errors'] != batch['expected']:
            raise AirflowException(f'Row balance violated: {summary}')
        db = WeatherDB()
        bid = batch['batch_id']
        db.run(f'''INSERT INTO {STATE} (batch_id, lower_bound, upper_bound, completed)
            VALUES ('{bid}', {literal_time(batch['previous'])}, {literal_time(batch['end'])}, 1)''')
        logging.info('Balance OK: %s', summary)
        return summary

    @task(task_id='notify')
    def notify(summary):
        logging.info('ETL completed: %s', summary)

    result = load_group()
    notify(check_results(result['batch'], result['valid'], result['errors']))
