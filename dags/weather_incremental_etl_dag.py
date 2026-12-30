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
STATE = 'staging.weather_etl_watermarks'
KEYS = 'staging.weather_batch_keys'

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

    return f"SELECT ready FROM staging.weather_raw_ready(positions={list(offsets.items())})"


def literal_time(value):
    dt = datetime.fromisoformat(str(value))
    return "'" + dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3] + "'"


def load_data(batch, saved_view, load_view, target):
    if not batch['expected']:
        return 0
    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
    hook.log_sql = False
    params = (f"batch='{batch['batch_id']}', since={literal_time(batch['start'])}, "
              f"until={literal_time(batch['end'])}")
    count_sql = f"SELECT count() FROM {saved_view}({params})"
    before = hook.get_first(log_sql(count_sql))[0]
    get_current_context()['ti'].xcom_push(key='already_saved', value=before)
    hook.run(log_sql(f'''INSERT INTO {target} (* EXCEPT(record_inserted_at))
        SELECT * FROM {load_view}({params}, recover={int(before > 0)})
        SETTINGS join_algorithm = 'partial_merge' '''))
    after = hook.get_first(log_sql(count_sql))[0]
    logging.info('В %s добавлено строк: %s', target, after - before)
    return after - before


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
            sql="SELECT watermark, previous_time FROM staging.weather_bounds",
            do_xcom_push=True,
        )

        @task(task_id="prepare_batch")
        def prepare_batch(upper_result):
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            hook.log_sql = False
            watermark, previous = upper_result[0]
            pending = hook.get_first(log_sql(
                f"SELECT * FROM staging.weather_pending_batch(previous={literal_time(previous)})"
            ))
            if pending:
                batch_id, watermark = pending
            else:
                batch_id = hashlib.sha256(get_current_context()['run_id'].encode()).hexdigest()
                if watermark is None:
                    return {'batch_id': batch_id, 'expected': 0}
                hook.run(log_sql(f'''INSERT INTO {STATE} (batch_id, lower_bound, upper_bound, completed)
                    VALUES ('{batch_id}', {literal_time(previous)}, {literal_time(watermark)}, 0)'''))
            lower, upper_time = literal_time(previous), literal_time(watermark)
            bounds = f"previous={lower}, until={upper_time}"
            count, start = hook.get_first(log_sql(f"SELECT * FROM staging.weather_batch_size({bounds})"))
            if not count:
                raise AirflowException(f'No raw records found for reserved batch {batch_id}')
            count_keys = (f"SELECT records FROM staging.weather_key_count("
                          f"batch='{batch_id}', since={literal_time(start)}, until={upper_time})")
            expected = hook.get_first(log_sql(count_keys))[0] if pending else 0
            if expected != count:
                hook.run(log_sql(f'''INSERT INTO {KEYS}
                    (batch_id, _topic, _partition, _offset, raw_record_inserted_at)
                    SELECT * FROM staging.weather_batch_source(batch='{batch_id}', {bounds})'''))
                expected = hook.get_first(log_sql(count_keys))[0]
            if expected != count:
                raise AirflowException(f'Batch {batch_id}: raw={count}, keys={expected}')
            return {'batch_id': batch_id, 'expected': int(expected), 'start': start,
                    'end': watermark, 'previous': previous}

        @task(task_id="load_valid_data")
        def load_valid_data(batch) -> int:
            return load_data(batch, 'staging.weather_saved_valid', 'staging.weather_load_valid', 'storage.weather_clean')

        @task(task_id="load_error_data")
        def load_error_data(batch) -> int:
            return load_data(batch, 'staging.weather_saved_errors', 'staging.weather_load_errors', 'staging.weather_errors')

        batch = prepare_batch(get_max_raw_inserted_at.output)
        valid = load_valid_data(batch)
        errors = load_error_data(batch)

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
