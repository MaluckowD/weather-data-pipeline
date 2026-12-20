import logging
from airflow.operators.python import get_current_context


def check_kafka_message(message):
    logging.info("Signal: partition=%s offset=%s", message.partition(), message.offset())
    return {"partition": message.partition(), "offset": message.offset()}


def record_batch_offsets(messages):
    task = get_current_context()['ti']
    offsets = task.xcom_pull(task_ids=task.task_id, key='batch_offsets') or {}
    for message in messages:
        partition = str(message.partition())
        offsets[partition] = max(offsets.get(partition, -1), message.offset())
    task.xcom_push(key='batch_offsets', value=offsets)
    logging.info('Kafka offsets for this batch: %s', offsets)
