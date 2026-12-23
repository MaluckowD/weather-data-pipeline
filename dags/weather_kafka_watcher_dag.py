import pendulum
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.common.sql.sensors.sql import SqlSensor
from weather_common import DEFAULT_ARGS


KAFKA_CONN_ID = 'kafka_default'
TOPIC_NAME = 'weather_stream'
TARGET_DAG_ID = 'weather_incremental_etl_dag'


with DAG(
    dag_id="weather_kafka_watcher_dag",
    start_date=pendulum.datetime(2025, 1, 1, tz="Europe/Moscow"),
    schedule_interval="@continuous",
    max_active_runs=1,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["final_project", "kafka", "deferrable", "watcher"],
) as dag:
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id='wait_for_kafka_stream', kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME], apply_function='weather_callbacks.check_kafka_message',
        poll_timeout=2, poll_interval=2,
        xcom_push_key='kafka_signal',
        sla=None,
    )
    consume_microbatch = ConsumeFromTopicOperator(
        task_id='consume_microbatch', kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function_batch='weather_callbacks.record_batch_offsets',
        commit_cadence='end_of_operator', max_messages=10000,
        # Даём Kafka время передать партиции от сенсора после истечения сессии (8 с).
        max_batch_size=1000, poll_timeout=10,
    )
    wait_for_raw_data = SqlSensor(
        task_id='wait_for_raw_data',
        conn_id='click_test',
        sql="""
            {% set signal = ti.xcom_pull(task_ids='wait_for_kafka_stream', key='kafka_signal') %}
            {% set offsets = ti.xcom_pull(task_ids='consume_microbatch', key='batch_offsets') or {} %}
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
        """,
        mode='reschedule', poke_interval=5, timeout=120, sla=None,
    )
    trigger_etl_dag = TriggerDagRunOperator(
        task_id='trigger_incremental_etl_dag',
        trigger_dag_id=TARGET_DAG_ID,
        wait_for_completion=True, deferrable=True, poke_interval=5,
    )
    wait_for_kafka_stream >> consume_microbatch >> wait_for_raw_data >> trigger_etl_dag
