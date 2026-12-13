"""Проверки ключа двигателя и подтверждения доставки Kafka."""

import json

import pandas as pd
import pytest

from src.data.preparation import COLUMNS, SIGNALS
from src.streaming.producer import publish


class ConfirmingProducer:
    def __init__(self, error=None):
        self.events = []
        self.pending = []
        self.error = error

    def produce(self, topic, *, key, value, on_delivery):
        self.events.append((topic, key, json.loads(value)))
        self.pending.append((key, on_delivery))

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        for key, callback in self.pending:
            callback(self.error, DeliveredMessage(key))
        return 0


class DeliveredMessage:
    def __init__(self, key):
        self._key = key

    def key(self):
        return self._key

    def partition(self):
        return 1


@pytest.fixture
def observations():
    return pd.DataFrame(
        [[engine_id, cycle, *([0.0] * len(SIGNALS))]
         for cycle in (1, 2) for engine_id in (1, 2)],
        columns=COLUMNS,
    )


def test_stable_keys_and_delivery_summary(observations):
    producer = ConfirmingProducer()
    result = publish(producer, 'sensor-readings', observations, 'demo')
    assert result['delivered'] == 4 and result['partitions'] == [1]
    assert [key for _, key, _ in producer.events] == [b'demo:1', b'demo:2'] * 2
    assert [event['cycle'] for _, _, event in producer.events] == [1, 1, 2, 2]
    assert set(producer.events[0][2]['readings']) == set(SIGNALS)


def test_failed_message_is_reported(observations):
    with pytest.raises(RuntimeError, match='Подтверждено 0 из 4'):
        publish(ConfirmingProducer(error='delivery failed'), 'sensor-readings', observations, 'demo')
