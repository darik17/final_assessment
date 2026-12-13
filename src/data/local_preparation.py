"""Локальная подготовка и проверка FD001 без подключения к базе и без тестовых значений остаточного ресурса."""

import hashlib
import json
from pathlib import Path

import pandas as pd

from src.data.preparation import COLUMNS, VERSION, clean, engineer_features
from src.utils.config import ROOT


def prepare_local(data_dir=None, output_dir=None):
    data_dir = Path(data_dir) if data_dir else ROOT / 'data/raw'
    output_dir = Path(output_dir) if output_dir else ROOT / 'data/processed/local_review'
    frames, checksums = [], {}
    for source in ['train','test']:
        path = data_dir / f'{source}_FD001.txt'
        checksums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        frame = pd.read_csv(path, sep=r'\s+', header=None)
        if frame.shape[1] != len(COLUMNS):
            raise ValueError(f'Expected 26 columns: {path.name}')
        frame.columns = COLUMNS
        frame['source_split'] = source
        frames.append(frame)
    raw = pd.concat(frames, ignore_index=True)
    cleaned, report = clean(raw)
    enriched, features, catalog = engineer_features(cleaned)
    names = [item['name'] for item in catalog if item['selected']]
    fingerprint = hashlib.sha256(json.dumps(
        {'version':VERSION, 'files':checksums}, sort_keys=True,
    ).encode()).hexdigest()
    report.update(
        run_id=f'files-{fingerprint[:16]}', source='local_files', dataset='FD001', version=VERSION,
        raw_rows=len(raw), cleaned_rows=len(cleaned), enriched_rows=len(enriched),
        features_rows=len(features), engineered_features=len(catalog), selected_features=len(names),
        rows_by_ml_split=features.ml_split.value_counts().to_dict(),
        source_checksums=checksums, test_rul_accessed=False, postgres_accessed=False,
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, frame in [('cleaned',cleaned), ('enriched',enriched), ('features',features)]:
        frame.to_parquet(output_dir / f'FD001_{name}.parquet', index=False)
    manifest = {
        'run_id':report['run_id'],'source':'local_files','version':VERSION,
        'train_engine_ids':report['train_engine_ids'], 'validation_cutoffs':report['validation_cutoffs'],
        'feature_catalog':catalog, 'model_input_order':names, 'source_checksums':checksums,
    }
    for name, value in [('report',report),('manifest',manifest)]:
        (output_dir / f'FD001_{name}.json').write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
    return {'raw':raw, 'cleaned':cleaned, 'enriched':enriched, 'features':features,
            'catalog':catalog, 'report':report}
