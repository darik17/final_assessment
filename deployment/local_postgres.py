"""Запуск и остановка локального сервера PostgreSQL через отдельный Unix-сокет."""

import argparse
from pathlib import Path
import shutil
import subprocess

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / '.local'
PGDATA = STATE / 'postgres'
SOCKET = STATE / 'run'


def binary(name):
    installed = shutil.which(name)
    candidates = sorted(Path('/usr/lib/postgresql').glob(f'*/bin/{name}'))
    if installed:
        return installed
    if candidates:
        return str(candidates[-1])
    raise RuntimeError(f'PostgreSQL server utility {name} is not installed')


def main(action):
    if action == 'stop':
        subprocess.run([binary('pg_ctl'), '-D', str(PGDATA), 'stop', '-m', 'fast'], check=True)
        return
    SOCKET.mkdir(parents=True, exist_ok=True)
    SOCKET.chmod(0o700)
    if not (PGDATA / 'PG_VERSION').exists():
        subprocess.run([
            binary('initdb'), '-D', str(PGDATA), '--auth-local=trust', '--auth-host=reject',
            '--encoding=UTF8', '--locale=C', '--username=assessment_owner',
        ], check=True)
    status = subprocess.run([binary('pg_ctl'), '-D', str(PGDATA), 'status'], capture_output=True)
    if status.returncode:
        subprocess.run([
            binary('pg_ctl'), '-D', str(PGDATA), '-l', str(STATE / 'postgres.log'),
            '-o', f"-c listen_addresses='' -c unix_socket_directories='{SOCKET}'", 'start',
        ], check=True)
    params = dict(host=str(SOCKET), port=5432, user='assessment_owner')
    with psycopg.connect(dbname='postgres', autocommit=True, **params) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = 'final_assessment'").fetchone():
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier('final_assessment')))
    env = ROOT / '.env'
    if not env.exists():
        env.write_text(
            f'DATABASE_URL="host={SOCKET} port=5432 dbname=final_assessment user=assessment_owner"\n'
        )
        env.chmod(0o600)
    print('Local database final_assessment is ready. TCP is disabled. See .env for connection settings.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['start', 'stop'])
    main(parser.parse_args().action)
