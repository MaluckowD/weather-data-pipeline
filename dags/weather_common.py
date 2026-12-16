import logging
from datetime import timedelta


def on_failure_alert(context):
    ti = context['task_instance']
    logging.error('[ALERT] DAG=%s task=%s run=%s окончательно завершился ошибкой',
                  ti.dag_id, ti.task_id, context['run_id'])


DEFAULT_ARGS = {
    'owner': 'airflow', 'retries': 1, 'retry_delay': timedelta(seconds=30),
    'sla': timedelta(minutes=15), 'on_failure_callback': on_failure_alert,
}
