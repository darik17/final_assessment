"""Пути проекта и подключение к PostgreSQL без записи учётных данных в журнал."""

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]


def connect():
    import psycopg

    load_dotenv(ROOT / '.env', override=False)
    dsn = os.environ.get('DATABASE_URL')
    if not dsn:
        raise RuntimeError('Set DATABASE_URL in .env or run deployment/local_postgres.py start')
    return psycopg.connect(dsn, connect_timeout=10)
