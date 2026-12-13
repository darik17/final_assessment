"""Воспроизвести записи FD001 в API в порядке рабочих циклов."""

import argparse
import json
from pathlib import Path
import re
from time import sleep
from uuid import uuid4

import httpx
import numpy as np
import pandas as pd

from src.data.preparation import COLUMNS, SIGNALS, validate_and_deduplicate
from src.utils.config import ROOT

DEFAULT_INPUT = ROOT / 'data/raw/test_FD001.txt'


def read_observations(path, engines=()):
    frame = pd.read_csv(path, sep=r'\s+', header=None)
    if frame.shape[1] != len(COLUMNS):
        raise ValueError(f'В файле нужны {len(COLUMNS)} столбцов FD001')
    frame.columns = COLUMNS
    return prepare_observations(frame, engines)


def prepare_observations(frame, engines=()):
    if engines:
        missing = sorted(set(engines) - set(frame.engine_id))
        if missing:
            raise ValueError(f'Двигатели отсутствуют в файле: {missing}')
        frame = frame.loc[frame.engine_id.isin(engines)]
    if not np.isfinite(frame[SIGNALS].to_numpy(dtype=float)).all():
        raise ValueError('Все показания должны быть конечными числами')
    frame = frame.assign(source_split='test')
    frame, _ = validate_and_deduplicate(frame)
    return frame.sort_values(['cycle', 'engine_id'])


def observation_payload(session_id, values):
    engine_id, cycle, *signals = values
    return {
        'session_id': session_id,
        'engine_id': int(engine_id),
        'cycle': int(cycle),
        'readings': {name: float(value) for name, value in zip(SIGNALS, signals)},
    }


def replay(client, observations, session_id, delay=0.0):
    """Отправить подготовленные записи и собрать результаты по двигателям."""
    client.get('/ready').raise_for_status()
    counts = {'sent': 0, 'predictions': 0, 'insufficient_history': 0, 'warnings': 0}
    last = {}

    for values in observations[COLUMNS].itertuples(index=False, name=None):
        engine_id, cycle, *signals = values
        if delay and counts['sent']:
            sleep(delay)
        payload = observation_payload(session_id, values)
        try:
            response = client.post('/predict', json=payload)
            response.raise_for_status()
        except httpx.HTTPError as error:
            raise RuntimeError(f'Двигатель {engine_id}, цикл {cycle}. {error}') from error
        result = response.json()
        counts['sent'] += 1
        if result['status'] == 'ok':
            counts['predictions'] += 1
            counts['warnings'] += int(result['warning'])
        else:
            counts['insufficient_history'] += 1
        last[int(engine_id)] = {
            key: result[key] for key in ('cycle', 'status', 'risk', 'warning')
        }

    return {'session_id': session_id, 'engines': len(last), **counts, 'last': last}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8000', help='Адрес API')
    parser.add_argument('--input', type=Path, default=DEFAULT_INPUT, help='Файл показаний FD001')
    parser.add_argument('--engine', type=int, action='append', default=[],
                        help='Номер двигателя. Флаг можно указывать несколько раз.')
    parser.add_argument('--session-id', default='fd001-' + uuid4().hex)
    parser.add_argument('--delay', type=float, default=0.0, help='Пауза между запросами в секундах')
    args = parser.parse_args()
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', args.session_id):
        parser.error('Недопустимый идентификатор сессии')
    if not np.isfinite(args.delay) or args.delay < 0:
        parser.error('--delay должен быть конечным неотрицательным числом')
    try:
        observations = read_observations(args.input, args.engine)
        with httpx.Client(base_url=args.url, timeout=10.0) as client:
            result = replay(client, observations, args.session_id, args.delay)
    except (OSError, ValueError, RuntimeError, httpx.HTTPError) as error:
        parser.exit(1, f'{error}\n')

    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
