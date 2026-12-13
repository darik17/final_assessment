"""Чтение показаний Kafka и сохранение прогнозов через HTTP API."""

import argparse
import json
import os

from confluent_kafka import Consumer, KafkaException
import httpx

from src.streaming.producer import DEFAULT_TOPIC


def process_message(consumer, client, message):
    """Зафиксировать смещение после ответа API о сохранении прогноза."""
    location = f'{message.topic()}[{message.partition()}]@{message.offset()}'
    try:
        if message.error() is not None:
            raise KafkaException(message.error())
        payload = json.loads(message.value())
        if not isinstance(payload, dict):
            raise ValueError('Ожидался JSON-объект с показаниями')
        key = f'{payload["session_id"]}:{payload["engine_id"]}'.encode()
        if message.key() != key:
            raise ValueError('Ключ Kafka не соответствует сессии и двигателю')

        response = client.post('/predict', params={'require_persistence': 'true'}, json=payload)
        response.raise_for_status()
        result = response.json()
        for field in ('session_id', 'engine_id', 'cycle'):
            if result[field] != payload[field]:
                raise ValueError('Ответ API относится к другому циклу')
        if result['status'] not in ('ok', 'insufficient_history'):
            raise ValueError('Неизвестный статус прогноза')

        offsets = consumer.commit(message=message, asynchronous=False)
        if not offsets or any(partition.error is not None for partition in offsets):
            raise RuntimeError(f'Kafka не подтвердила смещение: {offsets}')
    except (TypeError, KeyError, ValueError, RuntimeError, httpx.HTTPError, KafkaException) as error:
        raise RuntimeError(f'Обработка остановлена на {location}. {error}') from error
    return result


def consume(consumer, client, topic, max_messages=None):
    consumer.subscribe([topic])
    counts = {'committed': 0, 'predictions': 0, 'insufficient_history': 0, 'warnings': 0}
    while max_messages is None or counts['committed'] < max_messages:
        message = consumer.poll(1.0)
        if message is None:
            continue
        result = process_message(consumer, client, message)
        counts['committed'] += 1
        if result['status'] == 'ok':
            counts['predictions'] += 1
            counts['warnings'] += int(result['warning'])
        else:
            counts['insufficient_history'] += 1
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap', default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'))
    parser.add_argument('--topic', default=DEFAULT_TOPIC)
    parser.add_argument('--group', default='sensor-predict-v1')
    parser.add_argument('--url', default=os.getenv('PREDICTION_API_URL', 'http://api:8000'))
    parser.add_argument('--max-messages', type=int, help='Завершить работу после указанного числа сообщений')
    args = parser.parse_args()
    if args.max_messages is not None and args.max_messages < 1:
        parser.error('--max-messages должен быть положительным числом')

    try:
        consumer = Consumer({
            'bootstrap.servers': args.bootstrap,
            'group.id': args.group,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'enable.auto.offset.store': False,
            'allow.auto.create.topics': False,
        })
        try:
            with httpx.Client(base_url=args.url, timeout=15.0) as client:
                client.get('/ready').raise_for_status()
                counts = consume(consumer, client, args.topic, args.max_messages)
        finally:
            consumer.close()
    except KeyboardInterrupt:
        parser.exit(130, 'Чтение Kafka остановлено\n')
    except (RuntimeError, ValueError, KafkaException, httpx.HTTPError) as error:
        parser.exit(1, f'{error}\n')

    print(json.dumps({'topic': args.topic, 'group': args.group, **counts}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
