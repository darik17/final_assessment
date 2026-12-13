"""Журнал показаний и прогнозов PostgreSQL."""

from contextlib import contextmanager

from fastapi import HTTPException
import psycopg
from psycopg.types.json import Jsonb

from src.data.preparation import WINDOW
from src.utils.config import ROOT


class PredictionStore:
    def __init__(self, dsn):
        self.dsn = dsn

    @contextmanager
    def connect(self):
        try:
            with psycopg.connect(self.dsn, connect_timeout=3) as connection:
                yield connection
        except (psycopg.OperationalError, psycopg.errors.UndefinedTable,
                psycopg.errors.InvalidSchemaName) as error:
            raise HTTPException(503, 'Журнал прогнозов недоступен') from error

    def initialize(self):
        with self.connect() as connection:
            connection.execute("SELECT pg_advisory_xact_lock(hashtextextended('serving.schema', 0))")
            connection.execute((ROOT / 'sql/predictions.sql').read_text(encoding='utf-8'))

    def check_ready(self):
        with self.connect() as connection:
            connection.execute('SELECT 1 FROM serving.predictions LIMIT 0')

    def process(self, observation, history, artifact):
        key = (observation.session_id, observation.engine_id)
        with self.connect() as connection:
            connection.execute(
                'SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))',
                (f'serving:{key[0]}:{key[1]}',),
            )
            previous = connection.execute(
                '''SELECT readings, response FROM serving.predictions
                   WHERE session_id = %s AND engine_id = %s AND cycle = %s''',
                (*key, observation.cycle),
            ).fetchone()
            if previous is not None:
                return history.repeat(observation, *previous)
            recent = connection.execute(
                '''SELECT cycle, readings FROM serving.predictions
                   WHERE session_id = %s AND engine_id = %s
                   ORDER BY cycle DESC LIMIT %s''',
                (*key, WINDOW - 1),
            ).fetchall()
            history.restore(recent)
            response = history.process(observation, artifact)
            readings, _ = history.completed[observation.cycle]
            connection.execute(
                '''INSERT INTO serving.predictions
                   (session_id, engine_id, cycle, readings, response)
                   VALUES (%s, %s, %s, %s, %s)''',
                (*key, observation.cycle, list(readings), Jsonb(response.model_dump())),
            )
        return response

    def recent(self, session_id, engine_id, limit):
        with self.connect() as connection:
            return [row[0] for row in connection.execute(
                '''SELECT response FROM serving.predictions
                   WHERE session_id = %s AND engine_id = %s
                   ORDER BY cycle DESC LIMIT %s''',
                (session_id, engine_id, limit),
            )]
