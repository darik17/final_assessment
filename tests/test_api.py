"""Проверки приёма циклов, непрерывности окна и доступности прогноза."""

from fastapi.testclient import TestClient
import pytest

from src.api import main
from src.data.preparation import SIGNALS, WINDOW


def payload(cycle, *, session='replay', engine=1):
    return {'session_id': session, 'engine_id': engine, 'cycle': cycle,
            'readings': {name: 0.0 for name in SIGNALS}}


@pytest.fixture
def client(monkeypatch, tmp_path):
    artifact = {'dataset': 'FD001', 'window': WINDOW, 'horizon': 30, 'threshold': 0.6}
    monkeypatch.setattr(main, 'load_candidate', lambda path: artifact)

    def predict(model, window):
        assert model is artifact
        assert window.shape == (WINDOW, len(SIGNALS))
        return {'risk': 0.7, 'alarm': True}

    monkeypatch.setattr(main, 'predict_window', predict)
    with TestClient(main.create_app(tmp_path / 'fixture.joblib', history_dsn='')) as client:
        yield client


def test_window_history_and_repeated_cycles(client):
    for cycle in range(1, WINDOW + 1):
        response = client.post('/predict', json=payload(cycle))
        assert response.status_code == 200
        result = response.json()
        if cycle < WINDOW:
            assert result['status'] == 'insufficient_history'
            assert result['risk'] is None and result['warning'] is None
        else:
            assert result['status'] == 'ok'
            assert result['risk'] == 0.7 and result['warning'] is True

    assert client.post('/predict', json=payload(WINDOW)).json() == result
    conflicting = payload(WINDOW)
    conflicting['readings'][SIGNALS[0]] = 42
    assert client.post('/predict', json=conflicting).status_code == 409
    assert client.get('/predictions/replay/1?limit=1').json() == [result]
    assert client.get('/ready').status_code == 200
    assert client.get('/model').json()['threshold'] == 0.6


def test_gap_resets_window_and_sessions_are_isolated(client):
    for cycle in range(1, WINDOW + 1):
        client.post('/predict', json=payload(cycle))
    assert client.post('/predict', json=payload(WINDOW + 2)).json()['risk'] is None
    assert client.post('/predict', json=payload(WINDOW + 1)).status_code == 409
    assert client.post('/predict', json=payload(WINDOW + 1, session='other')).json()['risk'] is None
    assert client.post('/predict', json=payload(WINDOW + 1, engine=2)).json()['risk'] is None
    for cycle in range(WINDOW + 3, 2 * WINDOW + 2):
        result = client.post('/predict', json=payload(cycle)).json()
    assert result['status'] == 'ok'


def test_invalid_readings_do_not_change_history(client):
    bad = payload(1)
    bad['readings'].pop(SIGNALS[0])
    assert client.post('/predict', json=bad).status_code == 422
    bad['readings'][SIGNALS[0]] = '0.5'
    assert client.post('/predict', json=bad).status_code == 422
    assert client.get('/predictions/replay/1').json() == []


def test_missing_artifact(tmp_path):
    with TestClient(main.create_app(tmp_path / 'missing.joblib', history_dsn='')) as empty:
        assert empty.get('/health').status_code == 200
        assert empty.get('/ready').status_code == 503
        assert empty.post('/predict', json=payload(1)).status_code == 503


def test_required_journal_rejects_in_memory_write(client):
    response = client.post('/predict?require_persistence=true', json=payload(1))
    assert response.status_code == 503
    assert client.get('/predictions/replay/1').json() == []
