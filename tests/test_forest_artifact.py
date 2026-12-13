"""Проверка воспроизводимости прогнозов после сохранения модели."""

import pandas as pd
import pytest

from src.data.preparation import COLUMNS, SIGNALS, WINDOW
from src.models.forest_artifact import (
    load_candidate, predict_window, save_candidate, train_candidate,
)
from src.utils.config import ROOT


def test_saved_forest_matches_recorded_fd001_predictions(tmp_path):
    candidate = train_candidate()
    path = save_candidate(candidate, tmp_path / 'model' / 'forest.joblib')
    restored = load_candidate(path)
    assert restored['threshold'] == candidate['threshold']

    observations = pd.read_csv(ROOT / 'data/raw/test_FD001.txt', sep=r'\s+', names=COLUMNS)
    expected = pd.read_csv(ROOT / 'docs/experiments/final_test_predictions.csv', index_col='engine_id')
    for engine_id in (1, 18, 20, 91):
        window = observations.loc[observations.engine_id == engine_id, SIGNALS].tail(WINDOW)
        result = predict_window(restored, window)
        assert result == predict_window(candidate, window)
        assert result['risk'] == pytest.approx(expected.loc[engine_id, 'forest'], rel=0, abs=1e-12)
        assert result['alarm'] == bool(expected.loc[engine_id, 'forest_alarm'])


def test_incompatible_artifact_is_rejected(tmp_path):
    path = save_candidate({'format_version': -1}, tmp_path / 'unsupported.joblib')
    with pytest.raises(ValueError, match='Несовместимый формат'):
        load_candidate(path)


def test_incorrect_window_does_not_reach_model():
    window = pd.DataFrame(0.0, index=range(WINDOW), columns=SIGNALS)
    metadata = {'signals': SIGNALS, 'window': WINDOW}
    with pytest.raises(ValueError, match='порядке'):
        predict_window(metadata, window[SIGNALS[::-1]])
    with pytest.raises(ValueError, match='30 циклов'):
        predict_window(metadata, window.iloc[:-1])
