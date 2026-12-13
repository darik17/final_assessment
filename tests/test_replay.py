"""Проверки порядка циклов и обработки отказов при подаче показаний."""

import json

import httpx
import pandas as pd
import pytest

from src.data.preparation import COLUMNS, SIGNALS
from src.streaming.replay import read_observations, replay


@pytest.fixture
def input_file(tmp_path):
    path = tmp_path / 'test_FD001.txt'
    rows = [[engine, cycle, *([cycle / 10] * len(SIGNALS))]
            for engine, cycle in [(2, 2), (1, 2), (2, 1), (1, 1)]]
    pd.DataFrame(rows, columns=COLUMNS).to_csv(path, sep=' ', header=False, index=False)
    return path


def test_replay_preserves_cycle_order(input_file):
    received = []

    def respond(request):
        if request.url.path == '/ready':
            return httpx.Response(200, json={'status': 'ready'})
        payload = json.loads(request.content)
        assert payload['session_id'] == 'demo'
        assert set(payload['readings']) == set(SIGNALS)
        received.append((payload['cycle'], payload['engine_id']))
        return httpx.Response(200, json={'cycle': payload['cycle'],
                                        'status': 'insufficient_history',
                                        'risk': None, 'warning': None})

    with httpx.Client(base_url='http://api', transport=httpx.MockTransport(respond)) as client:
        result = replay(client, read_observations(input_file), 'demo')
    assert received == [(1, 1), (1, 2), (2, 1), (2, 2)]
    assert result['sent'] == result['insufficient_history'] == 4


def test_selection_and_http_error(input_file):
    with pytest.raises(ValueError, match='99'):
        read_observations(input_file, [99])
    observations = read_observations(input_file, [2])
    assert observations.engine_id.tolist() == [2, 2]

    def respond(request):
        return httpx.Response(503 if request.url.path == '/predict' else 200)

    with httpx.Client(base_url='http://api', transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(RuntimeError, match='Двигатель 2, цикл 1'):
            replay(client, observations, 'demo')
