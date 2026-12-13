"""Проверка исторического заполнения offline Feature Store на FD001."""

import os

import psycopg
import pytest

from src.etl_pipeline import run_pipeline


def test_offline_feature_backfill_and_point_in_time_lookup(monkeypatch, tmp_path):
    dsn = os.environ.get('TEST_FEATURE_STORE_DATABASE_URL')
    if not dsn:
        pytest.skip('Задайте TEST_FEATURE_STORE_DATABASE_URL для отдельной тестовой базы')

    monkeypatch.setenv('DATABASE_URL', dsn)
    report = run_pipeline(output_dir=tmp_path)
    run_id = report['run_id']
    assert report['offline_feature_rows'] == report['enriched_rows'] == 27927

    with psycopg.connect(dsn) as connection:
        count = connection.execute(
            'SELECT count(*) FROM feature_store.offline_observations WHERE run_id = %s',
            (run_id,),
        ).fetchone()[0]
        assert count == 27927

        mismatches = connection.execute(
            """SELECT count(*)
               FROM feature_store.offline_observations f
               JOIN enriched.observations e USING (run_id, source_split, engine_id, cycle)
               CROSS JOIN LATERAL jsonb_each_text(
                   to_jsonb(f) - ARRAY['run_id','source_split','engine_id','cycle']
               ) AS feature
               WHERE f.run_id = %s
                 AND feature.value::double precision IS DISTINCT FROM
                     (e.feature_values->>feature.key)::double precision""",
            (run_id,),
        ).fetchone()[0]
        assert mismatches == 0

        def lookup(cycle):
            return connection.execute(
                "SELECT cycle FROM feature_store.at_cycle(%s, 'test', 1, %s)",
                (run_id, cycle),
            ).fetchone()

        assert lookup(29) is None
        assert lookup(30) == (30,)
        assert lookup(31) == (31,)
        assert lookup(1000) == (31,)

        connection.execute(
            """DELETE FROM feature_store.offline_observations
               WHERE run_id = %s AND engine_id = 1 AND cycle = 31""",
            (run_id,),
        )
        assert lookup(31) == (30,)
        assert connection.execute(
            'SELECT feature_store.backfill(%s, 31, 31)', (run_id,),
        ).fetchone() == (2,)
        assert lookup(31) == (31,)
        assert connection.execute(
            'SELECT feature_store.backfill(%s, 31, 31)', (run_id,),
        ).fetchone() == (0,)

        with pytest.raises(psycopg.errors.InvalidParameterValue), connection.transaction():
            connection.execute('SELECT feature_store.backfill(%s, 32, 31)', (run_id,))
