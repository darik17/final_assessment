"""Проверка локального анализа данных без доступа к БД и тестовым меткам."""


def test_local_review_does_not_connect_or_read_test_rul(observations, tmp_path, monkeypatch):
    import psycopg
    from pathlib import Path
    from src.data.preparation import COLUMNS
    from src.data.local_preparation import prepare_local
    import src.data.eda as eda

    def forbidden(*args, **kwargs):
        raise AssertionError('Local review must not connect to PostgreSQL')

    monkeypatch.setattr(psycopg, 'connect', forbidden)
    monkeypatch.setattr(eda, 'connect', forbidden)
    original_read = Path.read_bytes

    def read_without_rul(path):
        if path.name.startswith('RUL_'):
            raise AssertionError('Local review must not read test RUL')
        return original_read(path)

    monkeypatch.setattr(Path, 'read_bytes', read_without_rul)
    for source in ['train','test']:
        observations.loc[observations.source_split == source,COLUMNS].to_csv(
            tmp_path / f'{source}_FD001.txt', sep=' ', header=False, index=False,
        )
    prepared = prepare_local(tmp_path, tmp_path / 'processed')
    result = eda.build_eda(tmp_path / 'eda', source='files', prepared=prepared)
    assert result['summary']['source'] == 'files'
    assert prepared['report']['postgres_accessed'] is False
    assert prepared['features'].loc[prepared['features'].ml_split == 'test','target'].isna().all()
