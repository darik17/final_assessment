"""Проверка восстановления окна из PostgreSQL после перезапуска API."""

from concurrent.futures import ThreadPoolExecutor
import os
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest

from src.api import main
from src.data.preparation import SIGNALS, WINDOW


def test_postgres_history_survives_restart(monkeypatch, tmp_path):
    dsn = os.environ.get('TEST_PREDICTION_DATABASE_URL')
    if not dsn:
        pytest.skip('Задайте TEST_PREDICTION_DATABASE_URL для отдельной тестовой базы')

    session = uuid4().hex
    artifact = {'dataset': 'FD001', 'window': WINDOW, 'horizon': 30, 'threshold': 0.6}
    monkeypatch.setattr(main, 'load_candidate', lambda path: artifact)

    def predict(model, window):
        assert len(window) == WINDOW
        assert window[SIGNALS[0]].diff().dropna().eq(1).all()
        return {'risk': 0.7, 'alarm': True}

    monkeypatch.setattr(main, 'predict_window', predict)

    def cycle_payload(cycle):
        return {'session_id': session, 'engine_id': 1, 'cycle': cycle,
                'readings': {name: float(cycle) for name in SIGNALS}}

    model_path = tmp_path / 'fixture.joblib'
    with TestClient(main.create_app(model_path, history_dsn=dsn)) as client:
        for cycle in range(1, WINDOW):
            response = client.post('/predict', json=cycle_payload(cycle))
            assert response.status_code == 200
            assert response.json()['status'] == 'insufficient_history'

    with TestClient(main.create_app(model_path, history_dsn=dsn)) as client:
        assert client.get('/ready').status_code == 200
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(
                lambda _: client.post('/predict', json=cycle_payload(WINDOW)), range(2)
            ))
        assert [response.status_code for response in responses] == [200, 200]
        result = responses[0].json()
        assert result == responses[1].json()
        assert result['status'] == 'ok' and result['warning'] is True
        assert client.get(f'/predictions/{session}/1?limit=2').json()[0] == result
        old = client.post('/predict', json=cycle_payload(1))
        assert old.status_code == 200 and old.json()['risk'] is None
        change = cycle_payload(WINDOW)
        change['readings'][SIGNALS[0]] = -1.0
        assert client.post('/predict', json=change).status_code == 409
        gap = client.post('/predict', json=cycle_payload(WINDOW + 2))
        assert gap.status_code == 200 and gap.json()['risk'] is None

    with TestClient(main.create_app(model_path, history_dsn=dsn)) as client:
        resumed = client.post('/predict', json=cycle_payload(WINDOW + 3))
        assert resumed.status_code == 200 and resumed.json()['risk'] is None
        assert client.post('/predict', json=cycle_payload(WINDOW + 1)).status_code == 409
