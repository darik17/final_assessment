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

from src.data.preparation import SIGNALS, WINDOW
from src.models.forest_artifact import DEFAULT_MODEL_PATH, load_candidate, predict_window

MODEL_VERSION = 'fd001-forest-v1'
PositiveInteger = Annotated[int, Field(strict=True, gt=0)]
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

    def process(self, observation, artifact):
        cycle = observation.cycle
        readings = tuple(observation.readings[name] for name in SIGNALS)
        with self.lock:
            if cycle in self.completed:
                previous, response = self.completed[cycle]
                if previous != readings:
                    raise HTTPException(409, 'Для этого цикла уже приняты другие показания')
                return response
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


def create_app(model_path=None):
    @asynccontextmanager
    async def lifespan(app):
        path = model_path or os.environ.get('MODEL_PATH', DEFAULT_MODEL_PATH)
        try:
            app.state.artifact = load_candidate(Path(path))
        except FileNotFoundError:
            app.state.artifact = None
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
        return {'status': 'ready'}

    @app.get('/model')
    def model():
        artifact = active_model()
        return {'version': MODEL_VERSION, 'dataset': artifact['dataset'],
                'window': artifact['window'], 'horizon': artifact['horizon'],
                'threshold': artifact['threshold']}

    @app.post('/predict', response_model=Prediction)
    def predict(observation: Observation):
        artifact = active_model()
        key = (observation.session_id, observation.engine_id)
        with app.state.histories_lock:
            history = app.state.histories.get(key)
            if history is None:
                history = app.state.histories[key] = EngineHistory()
        return history.process(observation, artifact)

    @app.get('/predictions/{session_id}/{engine_id}', response_model=list[Prediction])
    def predictions(session_id: str, engine_id: int,
                    limit: Annotated[int, Query(ge=1, le=100)] = 20):
        with app.state.histories_lock:
            history = app.state.histories.get((session_id, engine_id))
        if history is None:
            return []
        with history.lock:
            recent = list(reversed(history.completed))[:limit]
            return [history.completed[cycle][1] for cycle in recent]

    return app


app = create_app()
