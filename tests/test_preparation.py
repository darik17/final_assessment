"""Проверки на утечку данных, ошибки формирования окон и нарушения последовательности циклов."""

import numpy as np
import pandas as pd
import pytest

from src.data.preparation import SIGNALS, clean, engineer_features


def test_validation_and_test_do_not_fit_cleaning_or_scaling(observations):
    base, report = clean(observations)
    modified = observations.copy()
    heldout = (modified.source_split == 'test') | (
        (modified.source_split == 'train') & ~modified.engine_id.isin(report['train_engine_ids'])
    )
    modified.loc[heldout,SIGNALS] = modified.loc[heldout,SIGNALS] + 1e6
    changed, second = clean(modified)
    assert report['cleaning_parameters'] == second['cleaning_parameters']
    _, first_features, first_catalog = engineer_features(base)
    _, second_features, second_catalog = engineer_features(changed)
    assert first_catalog == second_catalog
    pd.testing.assert_frame_equal(
        first_features.loc[first_features.ml_split == 'train'].reset_index(drop=True),
        second_features.loc[second_features.ml_split == 'train'].reset_index(drop=True),
    )
    assert second_features.loc[second_features.ml_split == 'test',['rul','target']].isna().all().all()


def test_rolling_features_do_not_read_future(observations):
    cleaned, _ = clean(observations)
    before, _, _ = engineer_features(cleaned)
    changed = cleaned.copy()
    changed.loc[(changed.source_split == 'train') & (changed.engine_id == 1) & (changed.cycle > 40), SIGNALS] += 100
    after, _, _ = engineer_features(changed)
    past = (before.source_split == 'train') & (before.engine_id == 1) & (before.cycle <= 40)
    pd.testing.assert_frame_equal(before.loc[past],after.loc[past])
    row = before.loc[(before.source_split == 'train') & (before.engine_id == 1) & (before.cycle == 30)].iloc[0]
    history = cleaned.loc[(cleaned.source_split == 'train') & (cleaned.engine_id == 1) & (cleaned.cycle <= 30),'sensor_02']
    assert row.sensor_02_mean30 == pytest.approx(history.mean())
    assert before.cycle.min() == 30


def test_missing_infinite_and_constant_channels(observations):
    observations.loc[0,'sensor_02'] = np.nan
    observations.loc[1,'sensor_03'] = np.inf
    cleaned, report = clean(observations)
    assert report['imputed_values'] == 2
    assert np.isfinite(cleaned[SIGNALS].to_numpy()).all()
    _, _, catalog = engineer_features(cleaned)
    assert not any(item['selected'] for item in catalog if item['name'].startswith('sensor_21_'))
    assert not any(item['selected'] for item in catalog if item['name'].startswith('sensor_01_'))


def test_exact_duplicates_removed_but_conflicts_rejected(observations):
    duplicated = pd.concat([observations, observations.iloc[[0]]],ignore_index=True)
    cleaned, report = clean(duplicated)
    assert len(cleaned) == len(observations)
    assert report['duplicates_removed'] == 1
    duplicated.loc[len(duplicated)-1,'sensor_02'] += 1
    with pytest.raises(ValueError,match='Conflicting'):
        clean(duplicated)


def test_missing_cycles_cannot_create_fake_rul(observations):
    broken = observations.drop(observations.index[10])
    with pytest.raises(ValueError,match='Incomplete trajectory'):
        clean(broken)
