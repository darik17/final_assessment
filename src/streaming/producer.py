"""Публикация тестовых показаний FD001 из PostgreSQL в Kafka."""

import argparse
import json
import os
import re
from time import monotonic
from uuid import uuid4

from confluent_kafka import KafkaException, Producer
import psycopg

from src.data.preparation import COLUMNS
from src.etl_pipeline import read_observations
from src.streaming.replay import observation_payload, prepare_observations
from src.utils.config import connect

DEFAULT_TOPIC = 'sensor-readings'
DELIVERY_TIMEOUT_SECONDS = 30


def read_fd001(engines=()):
    with connect() as connection:
        run = connection.execute(
            """SELECT run_id FROM meta.pipeline_runs
               WHERE dataset = 'FD001' AND completed_at IS NOT NULL
               ORDER BY completed_at DESC, run_id DESC LIMIT 1"""
        ).fetchone()
        if run is None:
            raise ValueError('В PostgreSQL нет завершённой загрузки FD001')
        raw = read_observations(connection, run[0], 'FD001', 'test')
    if raw.empty:
        raise ValueError('В загрузке FD001 отсутствуют тестовые показания')
    return prepare_observations(raw, engines)


def publish(producer, topic, observations, session_id):
    delivered = 0
    failures = []
    partitions = set()

    def on_delivery(error, message):
        nonlocal delivered
        if error is not None:
            failures.append(f'{message.key()!r}: {error}')
        else:
            delivered += 1
            partitions.add(message.partition())

    try:
        for values in observations[COLUMNS].itertuples(index=False, name=None):
            if failures:
                break
            payload = observation_payload(session_id, values)
            key = f'{session_id}:{payload["engine_id"]}'.encode()
            value = json.dumps(payload, allow_nan=False, separators=(',', ':')).encode()
            deadline = monotonic() + DELIVERY_TIMEOUT_SECONDS
            while not failures:
                try:
                    producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                    break
                except BufferError as error:
                    if monotonic() >= deadline:
                        raise RuntimeError('Очередь отправки Kafka не освободилась') from error
                    producer.poll(0.25)
            producer.poll(0)
    finally:
        pending = producer.flush(DELIVERY_TIMEOUT_SECONDS + 5)

    if failures or pending or delivered != len(observations):
        details = ', '.join(failures[:3]) or 'подтверждены не все записи'
        raise RuntimeError(f'Подтверждено {delivered} из {len(observations)}. {details}')
    return {'topic': topic, 'session_id': session_id, 'delivered': delivered,
            'partitions': sorted(partitions)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap', default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'))
    parser.add_argument('--topic', default=DEFAULT_TOPIC)
    parser.add_argument('--engine', type=int, action='append', default=[])
    parser.add_argument('--session-id', default='fd001-' + uuid4().hex)
    args = parser.parse_args()
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', args.session_id):
        parser.error('Недопустимый идентификатор сессии')

    try:
        observations = read_fd001(args.engine)
        producer = Producer({
            'bootstrap.servers': args.bootstrap,
            'enable.idempotence': True,
            'allow.auto.create.topics': False,
            'delivery.timeout.ms': DELIVERY_TIMEOUT_SECONDS * 1000,
            'queue.buffering.max.messages': 1000,
        })
        result = publish(producer, args.topic, observations, args.session_id)
    except (ValueError, RuntimeError, psycopg.Error, KafkaException) as error:
        parser.exit(1, f'{error}\n')

    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
