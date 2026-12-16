import logging


def check_kafka_message(message):
    logging.info("Signal: partition=%s offset=%s", message.partition(), message.offset())
    return {"partition": message.partition(), "offset": message.offset()}


def process_consumed_message(message):
    offset = message.offset()
    if offset < 3 or offset % 100 == 0:
        logging.info("Consumed partition=%s offset=%s; commit_cadence=end_of_operator",
                     message.partition(), offset)
