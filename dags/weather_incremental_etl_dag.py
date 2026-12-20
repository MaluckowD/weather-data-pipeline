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

CONN = 'click_test'
IDENTITY = '(_topic, _partition, _offset)'
CUTOFF = "record_inserted_at <= now64(3, 'Europe/Moscow') - INTERVAL 3 SECOND"
STATE = 'staging.weather_etl_watermarks'
INITIAL_WATERMARK = '1970-01-02 00:00:00.000'
BASE_COLS = ', '.join(f'`{c}`' for c in COLUMNS) + ', _message_timestamp, _topic, _partition, _offset'


def hook():
    return ClickHouseHook(clickhouse_conn_id=CONN)


def first(db, sql):
    return db.get_first(sql)


def literal_time(value):
    dt = datetime.fromisoformat(str(value))
    return "'" + dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3] + "'"


with DAG(
    dag_id='weather_incremental_etl_dag',
    start_date=pendulum.datetime(2025, 1, 1, tz='Europe/Moscow'),
    schedule=None, catchup=False, max_active_runs=1,
    default_args=DEFAULT_ARGS, tags=['lab8', 'weather', 'etl'],
) as dag:
    wait_raw = SqlSensor(
        task_id='wait_for_raw_data', conn_id=CONN,
        sql=('{% if dag_run and "partition" in dag_run.conf and "offset" in dag_run.conf %}'
             'SELECT count() FROM (SELECT 1 FROM staging.weather_raw '
             "WHERE _topic = 'weather_stream' "
             'AND _partition = {{ dag_run.conf["partition"] | int(-1) }} '
             'AND _offset = {{ dag_run.conf["offset"] | int(-1) }} '
             f'AND {CUTOFF} LIMIT 1)'
             '{% else %}SELECT 1{% endif %}'),
        mode='reschedule', poke_interval=5, timeout=120, soft_fail=True,
    )

    @task_group(group_id='load_group')
    def load_group():
        upper = SQLExecuteQueryOperator(
            task_id='get_max_raw_inserted_at', conn_id=CONN,
            sql=f'''SELECT toString(maxOrNull(record_inserted_at))
                FROM staging.weather_raw
                WHERE {CUTOFF} AND record_inserted_at > (
                    SELECT coalesce(maxOrNull(upper_bound), toDateTime64('{INITIAL_WATERMARK}', 3, 'Europe/Moscow'))
                    FROM {STATE} WHERE completed = 1
                )''',
            do_xcom_push=True,
        )

        @task(task_id='prepare_batch')
        def prepare_batch(max_time_result):
            db = hook()
            run_batch_id = hashlib.sha256(get_current_context()['run_id'].encode()).hexdigest()
            checkpoint = first(db, f'''SELECT
                toString(maxOrNullIf(upper_bound, completed = 1)), count()
                FROM {STATE}''')
            previous, state_rows = checkpoint
            previous = previous or INITIAL_WATERMARK
            if not state_rows and any(first(db, f'SELECT count() FROM {table}')[0]
                                      for table in ('storage.weather_clean', 'staging.weather_errors')):
                raise AirflowException('Existing target data has no ETL watermark. Initialize a clean lab stand.')
            pending = first(db, f'''SELECT batch_id, toString(upper_bound)
                FROM {STATE}
                WHERE lower_bound = {literal_time(previous)} AND completed = 0
                ORDER BY upper_bound LIMIT 1''')
            if pending:
                batch_id, value = pending
            else:
                batch_id = run_batch_id
                value = max_time_result[0][0] if max_time_result else None
                if value is None:
                    return {'batch_id': batch_id, 'expected': 0}
                db.run(f'''INSERT INTO {STATE} (batch_id, lower_bound, upper_bound, completed)
                    VALUES ('{batch_id}', {literal_time(previous)}, {literal_time(value)}, 0)''')
            manifest = f"FROM staging.weather_batch_keys WHERE batch_id = '{batch_id}'"
            if not first(db, f'SELECT count() {manifest}')[0]:
                value = max_time_result[0][0] if max_time_result else None
                if value is not None:
                    upper_bound = literal_time(value)
                    db.run(f'''INSERT INTO staging.weather_batch_keys
                        (batch_id, _topic, _partition, _offset, raw_record_inserted_at)
                        SELECT '{batch_id}', _topic, _partition, _offset, min(record_inserted_at)
                        FROM staging.weather_raw
                        WHERE record_inserted_at > {literal_time(previous)}
                          AND record_inserted_at <= {upper_bound}
                        GROUP BY _topic, _partition, _offset''')
            count, lower, upper_bound = first(db, f'''SELECT uniqExact({IDENTITY}),
                toString(minOrNull(raw_record_inserted_at)), toString(maxOrNull(raw_record_inserted_at))
                {manifest}''')
            if not count:
                raise AirflowException(f'No raw records found for reserved batch {batch_id}')
            result = {'batch_id': batch_id, 'expected': int(count), 'start': lower,
                      'end': upper_bound, 'previous': previous, 'watermark': value}
            logging.info('Frozen batch: %s', result)
            return result

        def load(batch, valid):
            if not batch['expected']:
                return 0
            db = hook()
            bid = batch['batch_id']
            target = 'storage.weather_clean' if valid else 'staging.weather_errors'
            view = 'staging.weather_valid_view' if valid else 'staging.weather_errors_view'
            cols = BASE_COLS + (', raw_record_inserted_at' if valid else ', _error, _raw_message, raw_record_inserted_at, error_reason')
            start, end = literal_time(batch['start']), literal_time(batch['end'])
            db.run(f'''INSERT INTO {target} ({cols}, etl_batch_id)
                SELECT {cols}, '{bid}' AS etl_batch_id
                FROM {view}(inserted_at_start = {start}, inserted_at_end = {end})
                WHERE (_topic, _partition, _offset, raw_record_inserted_at) IN (
                    SELECT _topic, _partition, _offset, raw_record_inserted_at
                    FROM staging.weather_batch_keys WHERE batch_id = '{bid}'
                ) AND {IDENTITY} NOT IN (
                    SELECT _topic, _partition, _offset FROM {target}
                    WHERE etl_batch_id = '{bid}' AND raw_record_inserted_at BETWEEN {start} AND {end}
                )
                ORDER BY raw_record_inserted_at
                LIMIT 1 BY _topic, _partition, _offset''')
            count = first(db, f"""SELECT count() FROM {target}
                WHERE etl_batch_id = '{bid}' AND raw_record_inserted_at BETWEEN {start} AND {end}""")[0]
            logging.info('Batch %s, %s: %s rows (including successful prior attempt)', bid, target, count)
            return int(count)

        @task(task_id='load_valid_data')
        def load_valid_data(batch):
            return load(batch, True)

        @task(task_id='load_error_data')
        def load_error_data(batch):
            return load(batch, False)

        wait_raw >> upper
        batch = prepare_batch(upper.output)
        return {'batch': batch, 'valid': load_valid_data(batch), 'errors': load_error_data(batch)}

    @task(task_id='check_results')
    def check_results(batch, inserted_rows, inserted_errors):
        summary = {'inserted_rows': inserted_rows, 'inserted_errors': inserted_errors,
                   'expected': batch['expected'], 'batch_id': batch['batch_id']}
        if inserted_rows + inserted_errors != batch['expected']:
            raise AirflowException(f'Row balance violated: {summary}')
        if not batch['expected']:
            return summary
        db = hook()
        bid = batch['batch_id']
        bounds = f"raw_record_inserted_at BETWEEN {literal_time(batch['start'])} AND {literal_time(batch['end'])}"
        count, distinct_count = first(db, f'''SELECT count(), uniqExact({IDENTITY}) FROM (
            SELECT _topic, _partition, _offset FROM storage.weather_clean WHERE etl_batch_id = '{bid}' AND {bounds}
            UNION ALL
            SELECT _topic, _partition, _offset FROM staging.weather_errors WHERE etl_batch_id = '{bid}' AND {bounds}
        )''')
        if count != distinct_count or distinct_count != batch['expected']:
            raise AirflowException(f'Identity balance violated: {summary}')
        db.run(f'''INSERT INTO {STATE} (batch_id, lower_bound, upper_bound, completed)
            VALUES ('{bid}', {literal_time(batch['previous'])}, {literal_time(batch['watermark'])}, 1)''')
        logging.info('Balance OK: %s', summary)
        return summary

    @task(task_id='notify')
    def notify(summary):
        logging.info('ETL completed: %s', summary)

    result = load_group()
    notify(check_results(result['batch'], result['valid'], result['errors']))
