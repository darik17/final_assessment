"""Обучение, сохранение и загрузка модели Random Forest для FD001."""

import argparse
import hashlib
from pathlib import Path
import platform
from tempfile import NamedTemporaryFile

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import RandomForestClassifier

from src.data.preparation import (
    COLUMNS, HORIZON, SIGNALS, WINDOW, WINDOW_FEATURES,
    assign_splits, engineer_features, validate_and_deduplicate, window_statistics,
)
from src.utils.config import ROOT

FORMAT_VERSION = 1
DEFAULT_MODEL_PATH = ROOT / '.local/models/fd001_forest.joblib'


def train_candidate():
    """Воспроизвести выбранный при оценке вариант по обучающему FD001."""
    source = ROOT / 'data/raw/train_FD001.txt'
    raw = pd.read_csv(source, sep=r'\s+', header=None, names=COLUMNS)
    raw['source_split'] = 'train'
    raw, _ = validate_and_deduplicate(raw)
    if not np.isfinite(raw[SIGNALS].to_numpy(dtype=float)).all():
        raise ValueError('Ожидаются конечные значения показаний FD001')
    labelled, train_ids, _ = assign_splits(raw)
    enriched, _, _ = engineer_features(labelled)
    train = enriched.loc[enriched.ml_split == 'train']
    validation = pd.read_csv(ROOT / 'docs/experiments/tuned_validation.csv',
                             index_col='model', float_precision='round_trip')
    threshold = float(validation.loc['Random Forest + история', 'threshold'])
    model = RandomForestClassifier(
        n_estimators=200, max_depth=10, min_samples_leaf=5,
        class_weight='balanced', random_state=42, n_jobs=1,
    )
    model.fit(train[WINDOW_FEATURES].to_numpy(), train.target.to_numpy(dtype=int))
    return {
        'format_version': FORMAT_VERSION,
        'dataset': 'FD001',
        'model': model,
        'threshold': threshold,
        'window': WINDOW,
        'horizon': HORIZON,
        'signals': SIGNALS.copy(),
        'feature_names': WINDOW_FEATURES.copy(),
        'train_engine_ids': train_ids,
        'train_sha256': hashlib.sha256(source.read_bytes()).hexdigest(),
        'versions': {
            'python': platform.python_version(),
            'numpy': np.__version__,
            'pandas': pd.__version__,
            'scikit-learn': sklearn.__version__,
            'joblib': joblib.__version__,
        },
    }


def save_candidate(artifact, path=DEFAULT_MODEL_PATH):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temporary_path = Path(handle.name)
    try:
        joblib.dump(artifact, temporary_path, compress=3)
        temporary_path.replace(path)
    finally:
        temporary_path.unlink(missing_ok=True)
    return path


def load_candidate(path=DEFAULT_MODEL_PATH):
    """Загрузить доверенный файл и сверить версию формата и порядок признаков."""
    artifact = joblib.load(path)
    if (
        artifact.get('format_version') != FORMAT_VERSION
        or artifact.get('signals') != SIGNALS
        or artifact.get('feature_names') != WINDOW_FEATURES
        or artifact.get('window') != WINDOW
        or artifact.get('horizon') != HORIZON
    ):
        raise ValueError('Несовместимый формат артефакта или порядок признаков')
    return artifact


def predict_window(artifact, window):
    """Оценить риск по 30 циклам одного двигателя в порядке от раннего к позднему."""
    if list(window.columns) != artifact['signals']:
        raise ValueError('Передайте столбцы показаний в порядке, сохранённом в артефакте')
    values = window.to_numpy(dtype=float)
    if len(values) != artifact['window'] or not np.isfinite(values).all():
        raise ValueError('Требуются 30 циклов с конечными числовыми показаниями')
    features = window_statistics(values.T[None, :, :])
    risk = float(artifact['model'].predict_proba(features)[0, 1])
    return {'risk': risk, 'alarm': risk >= artifact['threshold']}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=DEFAULT_MODEL_PATH)
    args = parser.parse_args()
    saved = save_candidate(train_candidate(), args.output)
    print(f'Модель сохранена в {saved}')
