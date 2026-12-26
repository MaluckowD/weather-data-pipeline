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

CLICKHOUSE_CONN_ID = 'click_test'
CUTOFF = "record_inserted_at <= now64(3, 'Europe/Moscow') - INTERVAL 3 SECOND"
STATE = 'staging.weather_etl_watermarks'
KEYS = 'staging.weather_batch_keys'
INITIAL_WATERMARK = '1970-01-02 00:00:00.000'

default_args = {
    **DEFAULT_ARGS,
    "start_date": pendulum.datetime(2025, 1, 1, tz="Europe/Moscow"),
}


def log_sql(sql):
    logging.info("SQL перед выполнением в ClickHouse:\n%s", sql)
    return sql


def raw_ready_sql(conf):
    signal = conf.get('signal')
    offsets = {int(p): int(value) for p, value in conf.get('offsets', {}).items()}
    if signal:
        partition = int(signal['partition'])
        offsets[partition] = max(int(signal['offset']), offsets.get(partition, -1))

    if not offsets:
        return 'SELECT 1'

    pairs = ', '.join(f'({p}, {offset})' for p, offset in offsets.items())
    return f'''SELECT uniqExact(tuple(_partition, _offset)) = {len(offsets)}
               FROM staging.weather_raw
               WHERE _topic = 'weather_stream'
                 AND (_partition, _offset) IN ({pairs})
                 AND {CUTOFF}'''


def literal_time(value):
    dt = datetime.fromisoformat(str(value))
    return "'" + dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3] + "'"


def skip_saved_rows(saved):
    return f'''LEFT ALL JOIN (
                   SELECT _topic, _partition, _offset, 1 AS already_saved {saved}
               ) AS saved_rows USING (_topic, _partition, _offset)
               WHERE ifNull(already_saved, 0) = 0
               SETTINGS join_algorithm = 'partial_merge' '''


with DAG(
    dag_id="weather_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    user_defined_macros={'raw_ready_sql': raw_ready_sql},
    max_active_runs=1,
    tags=["clickhouse", "weather", "lab8"],
) as dag:
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="{{ raw_ready_sql(dag_run.conf or {}) }}",
        mode="reschedule",
        poke_interval=5,
        timeout=120,
        sla=None,
    )

    @task_group(group_id='load_group')
    def load_group():
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql=f'''WITH (
                        SELECT coalesce(maxOrNullIf(upper_bound, completed = 1),
                                        toDateTime64('{INITIAL_WATERMARK}', 3, 'Europe/Moscow'))
                        FROM {STATE}
                    ) AS previous
                    SELECT toString(maxOrNull(record_inserted_at)), toString(previous)
                    FROM staging.weather_raw
                    WHERE record_inserted_at > previous AND {CUTOFF}''',
            do_xcom_push=True,
        )

        @task(task_id="prepare_batch")
        def prepare_batch(upper_result):
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            hook.log_sql = False
            watermark, previous = upper_result[0]
            pending = hook.get_first(log_sql(f'''SELECT batch_id, toString(upper_bound)
                FROM {STATE}
                WHERE lower_bound = {literal_time(previous)} AND completed = 0
                ORDER BY upper_bound LIMIT 1'''))
            if pending:
                batch_id, watermark = pending
            else:
                batch_id = hashlib.sha256(get_current_context()['run_id'].encode()).hexdigest()
                if watermark is None:
                    return {'batch_id': batch_id, 'expected': 0}
                hook.run(log_sql(f'''INSERT INTO {STATE} (batch_id, lower_bound, upper_bound, completed)
                    VALUES ('{batch_id}', {literal_time(previous)}, {literal_time(watermark)}, 0)'''))
            lower, upper_time = literal_time(previous), literal_time(watermark)
            raw = f'''FROM staging.weather_raw
                WHERE record_inserted_at > {lower} AND record_inserted_at <= {upper_time}'''
            count, start = hook.get_first(log_sql(f'SELECT count(), toString(minOrNull(record_inserted_at)) {raw}'))
            if not count:
                raise AirflowException(f'No raw records found for reserved batch {batch_id}')
            count_keys = f'''SELECT count() FROM {KEYS} FINAL
                WHERE batch_id = '{batch_id}'
                  AND raw_record_inserted_at BETWEEN {literal_time(start)} AND {upper_time}'''
            expected = hook.get_first(log_sql(count_keys))[0] if pending else 0
            if expected != count:
                hook.run(log_sql(f'''INSERT INTO {KEYS}
                    (batch_id, _topic, _partition, _offset, raw_record_inserted_at)
                    SELECT '{batch_id}', _topic, _partition, _offset, record_inserted_at
                    {raw}'''))
                expected = hook.get_first(log_sql(count_keys))[0]
            if expected != count:
                raise AirflowException(f'Batch {batch_id}: raw={count}, keys={expected}')
            return {'batch_id': batch_id, 'expected': int(expected), 'start': start,
                    'end': watermark, 'previous': previous}

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            ti = kwargs["ti"]
            batch = ti.xcom_pull(task_ids="load_group.prepare_batch")
            if not batch['expected']:
                return 0

            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            hook.log_sql = False
            start = literal_time(batch['start'])
            end = literal_time(batch['end'])
            batch_id = batch['batch_id']
            saved = f'''FROM storage.weather_clean
                        WHERE etl_batch_id = '{batch_id}'
                          AND raw_record_inserted_at BETWEEN {start} AND {end}'''
            rows_before = hook.get_first(log_sql(f'SELECT count() {saved}'))[0]
            ti.xcom_push(key='already_saved', value=rows_before)

            insert_sql = f'''
                INSERT INTO storage.weather_clean
                    (date, city, temperature_2m_max, temperature_2m_min, temperature_2m_mean,
                       apparent_temperature_max, precipitation_sum, precipitation_hours,
                       relative_humidity_2m_mean, wind_speed_10m_max, wind_direction_10m_dominant,
                       shortwave_radiation_sum, et0_fao_evapotranspiration, weather_code,
                       _message_timestamp, _topic, _partition, _offset, raw_record_inserted_at, etl_batch_id)
                SELECT date, city, temperature_2m_max, temperature_2m_min, temperature_2m_mean,
                       apparent_temperature_max, precipitation_sum, precipitation_hours,
                       relative_humidity_2m_mean, wind_speed_10m_max, wind_direction_10m_dominant,
                       shortwave_radiation_sum, et0_fao_evapotranspiration, weather_code,
                       _message_timestamp, _topic, _partition, _offset, raw_record_inserted_at, '{batch_id}'
                FROM staging.weather_valid_view(
                    inserted_at_start = {start}, inserted_at_end = {end}
                ) AS incoming
                {skip_saved_rows(saved) if rows_before else ''}
            '''
            hook.run(log_sql(insert_sql))

            rows_after = hook.get_first(log_sql(f'SELECT count() {saved}'))[0]
            inserted_rows = rows_after - rows_before
            logging.info("inserted_rows: %s", inserted_rows)
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            ti = kwargs["ti"]
            batch = ti.xcom_pull(task_ids="load_group.prepare_batch")
            if not batch['expected']:
                return 0

            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            hook.log_sql = False
            start = literal_time(batch['start'])
            end = literal_time(batch['end'])
            batch_id = batch['batch_id']
            saved = f'''FROM staging.weather_errors
                        WHERE etl_batch_id = '{batch_id}'
                          AND raw_record_inserted_at BETWEEN {start} AND {end}'''
            rows_before = hook.get_first(log_sql(f'SELECT count() {saved}'))[0]
            ti.xcom_push(key='already_saved', value=rows_before)

            insert_sql = f'''
                INSERT INTO staging.weather_errors
                    (date, city, temperature_2m_max, temperature_2m_min, temperature_2m_mean,
                       apparent_temperature_max, precipitation_sum, precipitation_hours,
                       relative_humidity_2m_mean, wind_speed_10m_max, wind_direction_10m_dominant,
                       shortwave_radiation_sum, et0_fao_evapotranspiration, weather_code,
                       _message_timestamp, _topic, _partition, _offset, _error, _raw_message, raw_record_inserted_at, error_reason, etl_batch_id)
                SELECT date, city, temperature_2m_max, temperature_2m_min, temperature_2m_mean,
                       apparent_temperature_max, precipitation_sum, precipitation_hours,
                       relative_humidity_2m_mean, wind_speed_10m_max, wind_direction_10m_dominant,
                       shortwave_radiation_sum, et0_fao_evapotranspiration, weather_code,
                       _message_timestamp, _topic, _partition, _offset, _error, _raw_message, raw_record_inserted_at, error_reason, '{batch_id}'
                FROM staging.weather_errors_view(
                    inserted_at_start = {start}, inserted_at_end = {end}
                ) AS incoming
                {skip_saved_rows(saved) if rows_before else ''}
            '''
            hook.run(log_sql(insert_sql))

            rows_after = hook.get_first(log_sql(f'SELECT count() {saved}'))[0]
            inserted_errors = rows_after - rows_before
            logging.info("inserted_errors: %s", inserted_errors)
            return inserted_errors

        batch = prepare_batch(get_max_raw_inserted_at.output)
        valid = load_valid_data()
        errors = load_error_data()

        batch >> valid
        batch >> errors

        return {'max_raw_inserted_at': get_max_raw_inserted_at, 'batch': batch, 'valid': valid, 'errors': errors}

    @task(task_id="check_results")
    def get_check_results(inserted_rows: int, inserted_errors: int, batch: dict) -> dict:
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
        hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
        hook.log_sql = False
        bid = batch['batch_id']
        hook.run(log_sql(f'''INSERT INTO {STATE} (batch_id, lower_bound, upper_bound, completed)
            VALUES ('{bid}', {literal_time(batch['previous'])}, {literal_time(batch['end'])}, 1)'''))
        logging.info('Balance OK: %s', summary)
        return summary

    @task(task_id="notify")
    def do_notify(summary: dict):
        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.info("No new rows inserted.")
        else:
            logging.info("Load completed: %s", summary)

    load_result = load_group()
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"]
    check_task = get_check_results(load_result["valid"], load_result["errors"], load_result["batch"])
    notify_task = do_notify(check_task)
