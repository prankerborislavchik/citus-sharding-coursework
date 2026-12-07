from __future__ import annotations

from pathlib import Path
import os
import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[1]


class Database:
    def __init__(self, dsn: str | None = None):
        self.dsn = dsn or os.environ.get('CITUS_DATABASE_URL')

    def connect(self, *, preparation: bool = False):
        if self.dsn is not None:
            return psycopg.connect(self.dsn, row_factory=dict_row)
        path = ROOT / '.env'
        if not path.is_file():
            raise psycopg.OperationalError('Local database credentials are missing')
        if path.stat().st_mode & 0o077:
            raise psycopg.OperationalError('Local credentials must have mode 0600')
        values = {}
        for line in path.read_text().splitlines():
            if line and not line.startswith('#') and '=' in line:
                key, value = line.split('=', 1)
                values[key] = value
        password = values.get('POSTGRES_PASSWORD')
        if not password:
            raise psycopg.OperationalError('Local database credentials are incomplete')
        return psycopg.connect(host='127.0.0.1', port=int(values.get('POSTGRES_PORT', '56432')), dbname='citus_pilot',
                               user='postgres', password=password, connect_timeout=3,
                               application_name='coursework-citus-shop', row_factory=dict_row,
                               options='-c timezone=UTC -c statement_timeout=120000 -c lock_timeout=10000'
                               if preparation else '-c timezone=UTC -c statement_timeout=10000 -c lock_timeout=3000')
