"""Приём показаний по циклам и прогнозирование риска отказа."""

from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import os
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query
import pandas as pd
from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, Strict, field_validator

from src.api.prediction_store import PredictionStore
from src.data.preparation import SIGNALS, WINDOW
from src.models.forest_artifact import DEFAULT_MODEL_PATH, load_candidate, predict_window

MODEL_VERSION = 'fd001-forest-v1'
BIGINT_MAX = 2**63 - 1
PositiveInteger = Annotated[int, Field(strict=True, gt=0, le=BIGINT_MAX)]
Reading = Annotated[FiniteFloat, Strict()]


class Observation(BaseModel):
    model_config = ConfigDict(extra='forbid')

    session_id: Annotated[str, Field(min_length=1, max_length=64, pattern=r'^[A-Za-z0-9_-]+$')]
    engine_id: PositiveInteger
    cycle: PositiveInteger
    readings: dict[str, Reading]

    @field_validator('readings')
    @classmethod
    def validate_signals(cls, readings):
        missing = sorted(set(SIGNALS) - readings.keys())
        extra = sorted(readings.keys() - set(SIGNALS))
        if missing or extra:
            raise ValueError(f'Отсутствуют каналы {missing}, лишние каналы {extra}')
        return readings


class Prediction(BaseModel):
    session_id: str
    engine_id: int
    cycle: int
    status: Literal['ok', 'insufficient_history']
    risk: float | None = None
    warning: bool | None = None
    model_version: str = MODEL_VERSION


@dataclass
class EngineHistory:
    lock: Lock = field(default_factory=Lock)
    window: deque = field(default_factory=lambda: deque(maxlen=WINDOW))
    completed: dict[int, tuple[tuple[float, ...], Prediction]] = field(default_factory=dict)
    last_cycle: int | None = None

    def restore(self, recent):
        if recent:
            self.last_cycle = recent[0][0]
            for offset, (cycle, readings) in enumerate(recent):
                if cycle != self.last_cycle - offset:
                    break
                self.window.appendleft(tuple(readings))

    @staticmethod
    def repeat(observation, previous, response):
        if tuple(previous) != tuple(observation.readings[name] for name in SIGNALS):
            raise HTTPException(409, 'Для этого цикла уже приняты другие показания')
        return response

    def process(self, observation, artifact):
        cycle = observation.cycle
        readings = tuple(observation.readings[name] for name in SIGNALS)
        with self.lock:
            if cycle in self.completed:
                previous, response = self.completed[cycle]
                return self.repeat(observation, previous, response)
            if self.last_cycle is not None and cycle < self.last_cycle:
                raise HTTPException(409, 'Цикл предшествует последнему принятому')

            if self.last_cycle is not None and cycle == self.last_cycle + 1:
                window = self.window.copy()
            else:
                window = deque(maxlen=WINDOW)
            window.append(readings)

            response = Prediction(
                session_id=observation.session_id, engine_id=observation.engine_id,
                cycle=cycle, status='insufficient_history',
            )
            if len(window) == WINDOW:
                result = predict_window(artifact, pd.DataFrame(window, columns=SIGNALS))
                response.status = 'ok'
                response.risk = result['risk']
                response.warning = result['alarm']

            self.window = window
            self.last_cycle = cycle
            self.completed[cycle] = (readings, response)
            return response


def create_app(model_path=None, history_dsn=None):
    @asynccontextmanager
    async def lifespan(app):
        path = model_path or os.environ.get('MODEL_PATH', DEFAULT_MODEL_PATH)
        try:
            app.state.artifact = load_candidate(Path(path))
        except FileNotFoundError:
            app.state.artifact = None
        dsn = history_dsn if history_dsn is not None else os.environ.get('PREDICTION_DATABASE_URL')
        app.state.store = PredictionStore(dsn) if dsn else None
        if app.state.store is not None:
            app.state.store.initialize()
        app.state.histories = {}
        app.state.histories_lock = Lock()
        yield

    app = FastAPI(title='Прогноз отказов FD001', lifespan=lifespan)

    def active_model():
        if app.state.artifact is None:
            raise HTTPException(503, 'Файл модели отсутствует')
        return app.state.artifact

    @app.get('/health')
    def health():
        return {'status': 'ok'}

    @app.get('/ready')
    def ready():
        active_model()
        if app.state.store is not None:
            app.state.store.check_ready()
        return {'status': 'ready'}

    @app.get('/model')
    def model():
        artifact = active_model()
        return {'version': MODEL_VERSION, 'dataset': artifact['dataset'],
                'window': artifact['window'], 'horizon': artifact['horizon'],
                'threshold': artifact['threshold']}

    @app.post('/predict', response_model=Prediction)
    def predict(observation: Observation, require_persistence: bool = False):
        artifact = active_model()
        if app.state.store is not None:
            return app.state.store.process(observation, EngineHistory(), artifact)
        if require_persistence:
            raise HTTPException(503, 'Для обработки требуется журнал PostgreSQL')
        key = (observation.session_id, observation.engine_id)
        with app.state.histories_lock:
            history = app.state.histories.get(key)
            if history is None:
                history = app.state.histories[key] = EngineHistory()
        return history.process(observation, artifact)

    @app.get('/predictions/{session_id}/{engine_id}', response_model=list[Prediction])
    def predictions(session_id: str, engine_id: Annotated[int, Field(gt=0, le=BIGINT_MAX)],
                    limit: Annotated[int, Query(ge=1, le=100)] = 20):
        if app.state.store is not None:
            return app.state.store.recent(session_id, engine_id, limit)
        with app.state.histories_lock:
            history = app.state.histories.get((session_id, engine_id))
        if history is None:
            return []
        with history.lock:
            recent = list(reversed(history.completed))[:limit]
            return [history.completed[cycle][1] for cycle in recent]

    return app


app = create_app()
