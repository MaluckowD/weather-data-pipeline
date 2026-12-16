import argparse
import csv
import json
import logging
import math
import os
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from weather_schema import COLUMNS


def make_payload(row, number, business_every=10, broken_every=25):
    if broken_every and number % broken_every == 0:
        return b'{"broken_json_payload": 12345', 'broken_json'
# В сыром слое поля строковые, поэтому числовые значения отправляются как текст.
    data = {key: row[key] if row[key] != '' else None for key in COLUMNS}
    kind = 'normal'
    if business_every and number % business_every == 0:
        faults = [('relative_humidity_2m_mean', '150'), ('precipitation_sum', '-10'),
                  ('wind_speed_10m_max', '-5'), ('city', 'UnknownCity'), ('date', '2025-99-99')]
# Исключаем номера битых JSON из цикла бизнес-ошибок.
        overlap = number // math.lcm(business_every, broken_every) if broken_every else 0
        key, value = faults[(number // business_every - overlap - 1) % len(faults)]
        data[key] = value
        kind = 'business_error'
    return json.dumps(data, ensure_ascii=False, allow_nan=False).encode('utf-8'), kind


def iter_rows(path):
    with open(path, encoding='utf-8-sig', newline='') as file:
        reader = csv.DictReader(file)
        if reader.fieldnames is None or set(reader.fieldnames) != set(COLUMNS) or len(reader.fieldnames) != len(COLUMNS):
            raise ValueError(f'Unexpected CSV header: {reader.fieldnames}; expected {COLUMNS}')
        for number, row in enumerate(reader, 1):
            if None in row or any(row.get(c) is None for c in COLUMNS):
                raise ValueError(f'Malformed CSV at row {number}')
            yield number, row


def main():
    from confluent_kafka import Producer
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--csv', type=Path, default=Path('data/weather_daily.csv'))
    parser.add_argument('--broker', default=os.getenv('KAFKA_BROKER', 'localhost:29092'))
    parser.add_argument('--topic', default='weather_stream')
    parser.add_argument('--limit', type=int, default=0, help='0 = all remaining rows')
    parser.add_argument('--skip', type=int, default=0, help='skip already sent source rows')
    parser.add_argument('--business-every', type=int, default=10)
    parser.add_argument('--broken-every', type=int, default=25)
    parser.add_argument('--rate', type=float, default=0, help='messages per second; 0 = unlimited')
    args = parser.parse_args()
    if min(args.limit, args.skip, args.business_every, args.broken_every, args.rate) < 0:
        parser.error('numeric options must be nonnegative')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    producer = Producer({'bootstrap.servers': args.broker, 'enable.idempotence': True,
                         'acks': 'all', 'linger.ms': 20, 'message.timeout.ms': 60000})
    metadata = producer.list_topics(args.topic, timeout=10).topics[args.topic]
    if metadata.error or set(metadata.partitions) != {0, 1, 2}:
        raise RuntimeError(f'Topic {args.topic} must exist and have exactly 3 partitions')
    sent = Counter()
    acknowledged = Counter()
    failures = []

    def delivery(err, message):
        if err:
            failures.append(str(err))
        else:
            acknowledged[message.partition()] += 1

    started = time.monotonic()
    try:
        for number, row in iter_rows(args.csv):
            if number <= args.skip:
                continue
            if args.limit and sum(sent.values()) >= args.limit:
                break
            payload, kind = make_payload(row, number, args.business_every, args.broken_every)
            while True:
                if failures:
                    raise RuntimeError(f'Kafka delivery failed: {failures[0]}')
                try:
                    producer.produce(args.topic, value=payload, partition=(number - 1) % 3,
                                     on_delivery=delivery)
                    break
                except BufferError:
                    producer.poll(0.2)
            producer.poll(0)
            sent[kind] += 1
            total = sum(sent.values())
            if total % 10000 == 0:
                logging.info('Sent %s rows', total)
            if args.rate:
                time.sleep(max(0, started + total / args.rate - time.monotonic()))
    finally:
        remaining = producer.flush(90)
        logging.info('Generated: %s; acknowledged per partition: %s; unflushed=%s; errors=%s',
                     dict(sent), dict(acknowledged), remaining, len(failures))
    if failures or remaining or sum(acknowledged.values()) != sum(sent.values()):
        raise RuntimeError('Not all messages were acknowledged; inspect log before restarting')


if __name__ == '__main__':
    main()
