"""Загрузка данных NASA в PostgreSQL, очистка, обогащение и расчёт признаков для обучения."""

import argparse
import hashlib
import json
from pathlib import Path
import uuid

import numpy as np
import pandas as pd
from psycopg import sql
from psycopg.types.json import Jsonb

from src.data.preparation import COLUMNS, KEY, SIGNALS, VERSION, clean, engineer_features
from src.utils.config import ROOT, connect

def dataframe(conn, query, params=()):
    cursor = conn.execute(query, params)
    return pd.DataFrame(cursor.fetchall(), columns=[c.name for c in cursor.description])


def copy_rows(conn, table, columns, rows):
    statement = sql.SQL('COPY {} ({}) FROM STDIN').format(
        sql.Identifier(*table.split('.')),
        sql.SQL(', ').join(map(sql.Identifier, columns)),
    )
    with conn.cursor().copy(statement) as writer:
        for row in rows:
            writer.write_row(tuple(None if value is pd.NA else value for value in row))


def ingest(conn, path, dataset, source_split):
    content = path.read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    lines = content.decode('ascii').splitlines()
    if not lines or any(not line.strip() for line in lines):
        raise ValueError(f'Empty file or blank row: {path.name}')
    existing = conn.execute(
        'SELECT file_id FROM raw.source_files WHERE source_name=%s AND sha256=%s',
        (path.name, digest),
    ).fetchone()
    if existing:
        return existing[0]
    file_id = conn.execute(
        '''INSERT INTO raw.source_files (source_name,dataset,source_split,sha256,row_count)
           VALUES (%s,%s,%s,%s,%s) RETURNING file_id''',
        (path.name, dataset, source_split, digest, len(lines)),
    ).fetchone()[0]
    if source_split == 'rul':
        def rul_rows():
            for i, line in enumerate(lines, 1):
                if len(line.split()) != 1:
                    raise ValueError(f'Invalid RUL row in {path.name}:{i}')
                yield file_id, i, int(line), line
        copy_rows(conn, 'raw.rul_final', ['file_id', 'engine_id', 'rul', 'raw_line'], rul_rows())
    else:
        def observation_rows():
            for i, line in enumerate(lines, 1):
                parts = line.split()
                if len(parts) != 26:
                    raise ValueError(f'Expected 26 values in {path.name}:{i}')
                values = [float(value) for value in parts]
                yield file_id, i, line, *[None if np.isnan(v) else v for v in values]
        copy_rows(conn, 'raw.observations', ['file_id', 'source_line', 'raw_line', *COLUMNS], observation_rows())
    return file_id


def read_observations(conn, run_id, dataset, source_split=None):
    statement = sql.SQL('''SELECT f.source_split, r.file_id, r.source_line, {}
        FROM raw.observations r JOIN raw.source_files f USING (file_id)
        JOIN meta.run_sources s USING (file_id)
        WHERE s.run_id = %s AND f.dataset = %s''').format(
        sql.SQL(', ').join(sql.Identifier('r', c) for c in COLUMNS)
    )
    params = [run_id, dataset]
    if source_split:
        statement += sql.SQL(' AND f.source_split = %s')
        params.append(source_split)
    statement += sql.SQL(' ORDER BY f.source_split, r.engine_id, r.cycle, r.source_line')
    return dataframe(conn, statement, params)


def run_pipeline(data_dir=None, output_dir=None, dataset='FD001'):
    data_dir = Path(data_dir) if data_dir else ROOT / 'data/raw'
    output_dir = Path(output_dir) if output_dir else ROOT / 'data/processed'
    files = sorted(data_dir.glob('*_FD00[1-4].txt'))
    if len(files) != 12:
        raise ValueError('Expected train/test/RUL files for FD001–FD004')
    checksums = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
    config = dict(version=VERSION, dataset=dataset, window=30, horizon=30, seed=42,
                  outlier_rule='train Q1-3IQR .. Q3+3IQR; zero IQR: no clipping', files=checksums)
    run_id = uuid.uuid5(uuid.NAMESPACE_URL, json.dumps(config, sort_keys=True))
    with connect() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('final_assessment_etl'))")
        conn.execute((ROOT / 'sql/schema.sql').read_text())
        conn.execute((ROOT / 'sql/layers.sql').read_text())
        conn.execute((ROOT / 'sql/feature_store.sql').read_text(encoding='utf-8'))
        conn.execute('''INSERT INTO meta.pipeline_runs (run_id,dataset,config)
                        VALUES (%s,%s,%s) ON CONFLICT (run_id) DO NOTHING''', (run_id, dataset, Jsonb(config)))
        for path in files:
            prefix, subset = path.stem.split('_')
            file_id = ingest(conn, path, subset, 'rul' if prefix == 'RUL' else prefix)
            conn.execute('INSERT INTO meta.run_sources VALUES (%s,%s) ON CONFLICT DO NOTHING', (run_id, file_id))
        raw = read_observations(conn, run_id, dataset)
        cleaned, report = clean(raw)
        enriched, features, catalog = engineer_features(cleaned)
        selected = [item['name'] for item in catalog if item['selected']]
        all_names = [item['name'] for item in catalog]
        for table in ['features.observations', 'enriched.observations', 'cleaned.observations',
                      'meta.feature_catalog', 'meta.cleaning_parameters', 'meta.engine_splits']:
            conn.execute(sql.SQL('DELETE FROM {} WHERE run_id=%s').format(sql.Identifier(*table.split('.'))), (run_id,))
        clean_columns = [*KEY, 'file_id', 'source_line', 'ml_split', 'rul', 'target', 'is_eval_point',
                         'imputed_count', 'outlier_count', *SIGNALS]
        copy_rows(conn, 'cleaned.observations', ['run_id', *clean_columns],
                  ((run_id, *row) for row in cleaned[clean_columns].itertuples(index=False, name=None)))
        copy_rows(conn, 'meta.cleaning_parameters', ['run_id','signal','median','lower_bound','upper_bound'],
                  ((run_id, name, p['median'], p['lower'], p['upper']) for name, p in report['cleaning_parameters'].items()))
        copy_rows(conn, 'meta.feature_catalog', ['run_id','ordinal','feature_name','selected','train_mean','train_std'],
                  ((run_id, i, item['name'], item['selected'], item['mean'], item['std']) for i, item in enumerate(catalog)))
        split_rows = []
        for (source, engine), group in cleaned.groupby(['source_split','engine_id']):
            points = group.loc[group.is_eval_point, 'cycle']
            split_rows.append((run_id, source, int(engine), group.ml_split.iloc[0], None if points.empty else int(points.iloc[0])))
        copy_rows(conn, 'meta.engine_splits', ['run_id','source_split','engine_id','ml_split','eval_cycle'], split_rows)
        meta_columns = [*KEY, 'ml_split', 'rul', 'target', 'is_eval_point']
        for table, frame, names in [('enriched.observations', enriched, all_names), ('features.observations', features, selected)]:
            def feature_rows():
                for values in frame[[*meta_columns, *names]].itertuples(index=False, name=None):
                    meta, vector = values[:len(meta_columns)], list(values[len(meta_columns):])
                    payload = Jsonb(dict(zip(names, vector)))
                    if table.startswith('enriched'):
                        yield run_id, *meta, 30, payload
                    else:
                        yield run_id, *meta, len(names), payload, vector
            extras = ['window_size','feature_values'] if table.startswith('enriched') else ['feature_count','feature_values','model_input']
            copy_rows(conn, table, ['run_id',*meta_columns,*extras], feature_rows())
        offline_rows = conn.execute('SELECT feature_store.backfill(%s)', (run_id,)).fetchone()[0]
        report.update(
            run_id=str(run_id), dataset=dataset, version=VERSION,
            raw_files=len(files), raw_rows=len(raw), cleaned_rows=len(cleaned),
            enriched_rows=len(enriched), features_rows=len(features),
            offline_feature_rows=offline_rows,
            engineered_features=len(catalog), selected_features=len(selected),
            removed_constant_features=[item['name'] for item in catalog if not item['selected']],
            rows_by_ml_split=features.ml_split.value_counts().to_dict(),
            test_labels_in_ml=0, source_checksums=checksums,
            postgres_version=conn.info.server_version,
        )
        conn.execute('UPDATE meta.pipeline_runs SET report=%s, completed_at=now() WHERE run_id=%s', (Jsonb(report), run_id))
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, frame in [('cleaned',cleaned), ('enriched',enriched), ('features',features)]:
        frame.to_parquet(output_dir / f'{dataset}_{name}.parquet', index=False)
    (output_dir / f'{dataset}_manifest.json').write_text(json.dumps({
        'run_id': str(run_id), 'config': config, 'cleaning': report['cleaning_parameters'],
        'train_engine_ids': report['train_engine_ids'], 'validation_cutoffs': report['validation_cutoffs'],
        'feature_catalog': catalog, 'model_input_order': selected,
    }, ensure_ascii=False, indent=2) + '\n')
    (output_dir / f'{dataset}_etl_report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path)
    parser.add_argument('--output-dir', type=Path)
    parser.add_argument('--dataset', choices=['FD001','FD002','FD003','FD004'], default='FD001')
    args = parser.parse_args()
    result = run_pipeline(args.data_dir, args.output_dir, args.dataset)
    print(json.dumps({k: result[k] for k in ['run_id','raw_files','cleaned_rows','features_rows',
                                          'offline_feature_rows','selected_features']}, indent=2))
