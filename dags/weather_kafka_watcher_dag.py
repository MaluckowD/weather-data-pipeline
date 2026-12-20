import pendulum
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from weather_common import DEFAULT_ARGS


class DeferrableAwaitMessageSensor(AwaitMessageSensor):
    def __init__(self, *, deferrable=True, **kwargs):
        if not deferrable:
            raise ValueError('AwaitMessageSensor is intrinsically deferrable')
        super().__init__(**kwargs)
        self.deferrable = True


with DAG(
    dag_id='weather_kafka_watcher_dag',
    start_date=pendulum.datetime(2025, 1, 1, tz='Europe/Moscow'),
    schedule='@continuous', max_active_runs=1, catchup=False,
    default_args=DEFAULT_ARGS, tags=['lab8', 'weather', 'kafka'],
) as dag:
    wait_for_signal = DeferrableAwaitMessageSensor(
        task_id='wait_for_kafka_stream', kafka_config_id='kafka_default',
        topics=['weather_stream'], apply_function='weather_callbacks.check_kafka_message',
        poll_timeout=2, poll_interval=2, deferrable=True,
        xcom_push_key='kafka_signal',
        sla=None,
    )
    consume = ConsumeFromTopicOperator(
        task_id='consume_microbatch', kafka_config_id='kafka_default',
        topics=['weather_stream'],
        apply_function='weather_callbacks.process_consumed_message',
        commit_cadence='end_of_operator', max_messages=10000,
        max_batch_size=1000, poll_timeout=60,
    )
    trigger = TriggerDagRunOperator(
        task_id='trigger_incremental_etl_dag',
        trigger_dag_id='weather_incremental_etl_dag',
        conf={
            'partition': "{{ ti.xcom_pull(task_ids='wait_for_kafka_stream', key='kafka_signal')['partition'] }}",
            'offset': "{{ ti.xcom_pull(task_ids='wait_for_kafka_stream', key='kafka_signal')['offset'] }}",
        },
        wait_for_completion=True, deferrable=True, poke_interval=5,
    )
    wait_for_signal >> consume >> trigger
