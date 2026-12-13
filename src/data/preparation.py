"""Очистка данных C-MAPSS и расчёт оконных признаков без использования будущих наблюдений."""

import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split

SIGNALS = [f'setting_{i}' for i in range(1, 4)] + [f'sensor_{i:02d}' for i in range(1, 22)]
COLUMNS = ['engine_id', 'cycle', *SIGNALS]
KEY = ['source_split', 'engine_id', 'cycle']
WINDOW = 30
HORIZON = 30
VERSION = 'preparation-v2'
WINDOW_FEATURES = [f'{signal}_{stat}' for signal in SIGNALS
                   for stat in ['last', 'mean30', 'std30', 'slope30']]


def window_statistics(windows):
    """Рассчитать признаки для массива окон формы (окна, каналы, циклы)."""
    index = np.arange(WINDOW, dtype=float)
    centered = index - index.mean()
    stats = np.stack([
        windows[:, :, -1], windows.mean(axis=2), windows.std(axis=2, ddof=0),
        (windows * centered).sum(axis=2) / np.dot(centered, centered),
    ], axis=2)
    return stats.reshape(-1, len(WINDOW_FEATURES))


def validate_and_deduplicate(frame):
    frame = frame.copy()
    frame[SIGNALS] = frame[SIGNALS].replace([np.inf, -np.inf], np.nan)
    for column in ['engine_id', 'cycle']:
        values = frame[column]
        if values.isna().any() or (values <= 0).any() or (values % 1 != 0).any():
            raise ValueError(f'Invalid identifier or cycle: {column}')
        frame[column] = values.astype('int64')
    before = len(frame)
    frame = frame.drop_duplicates([*KEY, *SIGNALS])
    if frame.duplicated(KEY).any():
        raise ValueError('Conflicting observations with identical split/engine/cycle')
    frame = frame.sort_values(KEY).reset_index(drop=True)
    for _, group in frame.groupby(['source_split', 'engine_id'], sort=False):
        if not np.array_equal(group.cycle.to_numpy(), np.arange(1, len(group) + 1)):
            raise ValueError('Incomplete trajectory: do not infer RUL across missing cycles')
    return frame, before - len(frame)


def assign_splits(frame):
    frame = frame.copy()
    engines = np.sort(frame.loc[frame.source_split == 'train', 'engine_id'].unique())
    train_ids, val_ids = train_test_split(engines, test_size=0.2, random_state=42)
    frame['ml_split'] = 'test'
    train_source = frame.source_split == 'train'
    frame.loc[train_source, 'ml_split'] = np.where(
        frame.loc[train_source, 'engine_id'].isin(train_ids), 'train', 'validation'
    )
    frame['rul'] = pd.Series(pd.NA, index=frame.index, dtype='Int64')
    failure = frame.loc[train_source].groupby('engine_id').cycle.transform('max')
    frame.loc[train_source, 'rul'] = failure - frame.loc[train_source, 'cycle']
    frame['target'] = (frame.rul <= HORIZON).astype('Int64')
    frame['is_eval_point'] = False
    rng = np.random.RandomState(42)
    cutoffs = {}
    for engine in sorted(val_ids):
        last = int(frame.loc[train_source & (frame.engine_id == engine), 'cycle'].max())
        if last > WINDOW:
            cutoff = int(rng.randint(WINDOW, last))
            cutoffs[str(int(engine))] = cutoff
            frame.loc[train_source & (frame.engine_id == engine) & (frame.cycle == cutoff), 'is_eval_point'] = True
    test = frame.source_split == 'test'
    last_test = frame.loc[test].groupby('engine_id').cycle.transform('max')
    frame.loc[test, 'is_eval_point'] = frame.loc[test, 'cycle'] == last_test
    return frame, sorted(map(int, train_ids)), cutoffs


def clean(frame):
    frame, removed = validate_and_deduplicate(frame)
    frame, train_ids, cutoffs = assign_splits(frame)
    train = frame.loc[frame.ml_split == 'train', SIGNALS]
    medians = train.median()
    if medians.isna().any():
        raise ValueError('An entire training signal is missing; cannot fit an imputer')
    imputed_train = train.fillna(medians)
    q1, q3 = imputed_train.quantile(0.25), imputed_train.quantile(0.75)
    iqr = q3 - q1
    lower = (q1 - 3 * iqr).where(iqr > 0)
    upper = (q3 + 3 * iqr).where(iqr > 0)
    missing = frame[SIGNALS].isna()
    values = frame[SIGNALS].fillna(medians)
    outliers = values.lt(lower) | values.gt(upper)
    frame[SIGNALS] = values.clip(lower=lower, upper=upper, axis=1)
    frame['imputed_count'] = missing.sum(axis=1)
    frame['outlier_count'] = outliers.sum(axis=1)
    parameters = {}
    for c in SIGNALS:
        parameters[c] = {
            'median': float(medians[c]),
            'lower': None if pd.isna(lower[c]) else float(lower[c]),
            'upper': None if pd.isna(upper[c]) else float(upper[c]),
        }
    report = {
        'duplicates_removed': removed,
        'imputed_values': int(missing.to_numpy().sum()),
        'outliers_clipped': int(outliers.to_numpy().sum()),
        'outliers_by_signal': outliers.sum().astype(int).to_dict(),
        'outliers_by_signal_train_source': outliers.loc[frame.source_split == 'train'].sum().astype(int).to_dict(),
        'train_engine_ids': train_ids,
        'validation_cutoffs': cutoffs,
        'cleaning_parameters': parameters,
    }
    return frame, report


def engineer_features(cleaned):
    parts = []
    names = WINDOW_FEATURES
    for _, group in cleaned.groupby(['source_split', 'engine_id'], sort=True):
        if len(group) < WINDOW:
            continue
        values = group[SIGNALS].to_numpy(dtype=float)
        windows = np.lib.stride_tricks.sliding_window_view(values, WINDOW, axis=0)
        stats = window_statistics(windows)
        metadata = group.iloc[WINDOW - 1:][[*KEY, 'ml_split', 'rul', 'target', 'is_eval_point']].reset_index(drop=True)
        parts.append(pd.concat([metadata, pd.DataFrame(stats, columns=names)], axis=1))
    if not parts:
        raise ValueError('No complete windows')
    enriched = pd.concat(parts, ignore_index=True)
    train_values = enriched.loc[enriched.ml_split == 'train', names]
    means = train_values.mean()
    stds = train_values.std(ddof=0)
    distinct = train_values.nunique()
    selected = [c for c in names if distinct[c] > 1 and stds[c] > 1e-12]
    if not selected:
        raise ValueError('No variable features on train')
    features = enriched[[*KEY, 'ml_split', 'rul', 'target', 'is_eval_point']].copy()
    features[selected] = (enriched[selected] - means[selected]) / stds[selected]
    assert np.isfinite(features[selected].to_numpy()).all()
    assert features.loc[features.ml_split == 'test', ['rul', 'target']].isna().all().all()
    catalog = [
        {'name': name, 'selected': name in selected, 'mean': float(means[name]), 'std': float(stds[name])}
        for name in names
    ]
    return enriched, features, catalog
