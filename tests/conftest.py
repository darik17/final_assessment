"""Общие тестовые данные для проверки подготовки и анализа показаний."""

import pandas as pd
import pytest

from src.data.preparation import SIGNALS


@pytest.fixture
def observations():
    rows = []
    for source, engines in [('train',range(1,6)),('test',range(1,3))]:
        for engine in engines:
            for cycle in range(1,61):
                row = dict(source_split=source, engine_id=engine, cycle=cycle)
                row.update({name: engine + cycle * (i+1) / 100 for i,name in enumerate(SIGNALS)})
                row['sensor_21'] = 7.0
                row['sensor_01'] = 518.67
                rows.append(row)
    return pd.DataFrame(rows)
