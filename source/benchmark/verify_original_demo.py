#!/usr/bin/env python3
"""Read-only verification of the original coursework demo; no preparation or DDL.

The manifest format was reproduced offline against all seven baseline seed
tables and pilot.probe: SHA256(sorted(row_to_json(row)::text UTF-8 + LF)).
Each row has a trailing LF, including the last one. JSON preserves physical
column order, and timestamptz is rendered in Europe/Moscow (+03:00).

Requires psycopg 3. Run with the benchmark virtual environment's Python.
The only persistent output is stdout; redirect it to the desired report file.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sys
import time

import psycopg
from psycopg import sql


MANIFEST = Path(__file__).resolve().parent / 'evidence/original-demo-before.json'
CREDENTIALS = Path(
    '<HOME>/Documents/obsidian-vault.codex-citus-web/'
    'university/courses/database-technologies/offerings/2026-autumn/'
    'assignments/coursework/result/citus-shop/.env'
)
HOST = '127.0.0.1'
PORT = 56432
DATABASE = 'citus_pilot'
TIMEZONE = 'Europe/Moscow'
TABLE_NAMES = frozenset(
    f'{schema}.{table}'
    for schema in ('baseline', 'shop')
    for table in (
        'customers', 'order_items', 'order_statuses', 'orders',
        'product_categories', 'products', 'stores',
    )
) | {'pilot.persistence_probe', 'pilot.probe'}


class CheckError(Exception):
    """Messages in this exception are fixed strings, never connection details."""


def read_manifest(path: Path) -> tuple[dict, str]:
    content = path.read_bytes()
    manifest = json.loads(content)
    if manifest.get('database') != DATABASE:
        raise CheckError('Manifest database does not match the original demo.')
    tables = manifest.get('tables')
    if not isinstance(tables, dict) or set(tables) != TABLE_NAMES:
        raise CheckError('Manifest must contain exactly the 16 expected tables.')
    for expected in tables.values():
        if not isinstance(expected, dict):
            raise CheckError('Invalid manifest table record.')
        count, digest = expected.get('rows'), expected.get('sha256')
        if type(count) is not int or count < 0:
            raise CheckError('Invalid manifest row count.')
        if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
            raise CheckError('Invalid manifest SHA256.')
    return manifest, hashlib.sha256(content).hexdigest()


def password(credentials: Path) -> str:
    if not credentials.is_file():
        raise CheckError('Original demo credentials file is missing.')
    if credentials.stat().st_mode & 0o077:
        raise CheckError('Original demo credentials file must have mode 0600.')
    values = {}
    for line in credentials.read_text().splitlines():
        if line and not line.startswith('#') and '=' in line:
            key, value = line.split('=', 1)
            values[key] = value
    result = values.get('POSTGRES_PASSWORD')
    if not result:
        raise CheckError('Original demo credentials file is incomplete.')
    return result


def verify(manifest_path: Path, credentials: Path) -> dict:
    started = time.monotonic()
    manifest, manifest_sha256 = read_manifest(manifest_path)
    report = {
        'utc': datetime.now(timezone.utc).isoformat(),
        'purpose': 'Read-only preservation check of original demo after A6',
        'source': {'host': HOST, 'port': PORT, 'database': DATABASE},
        'manifest': str(manifest_path),
        'manifest_sha256': manifest_sha256,
        'algorithm': {
            'row_encoding': 'PostgreSQL row_to_json(t)::text as UTF-8',
            'column_order': 'physical table column order',
            'row_order': 'lexicographic UTF-8 bytes',
            'separator': 'LF after every row, including the final row',
            'hash': 'SHA256',
            'timezone': TIMEZONE,
        },
        'tables': {},
    }
    # The endpoint is deliberately fixed. Do not import benchmark/database.py:
    # its setup/password helpers may create files or prepare other databases.
    with psycopg.connect(
        host=HOST, port=PORT, dbname=DATABASE, user='postgres',
        password=password(credentials), connect_timeout=5, autocommit=True,
        prepare_threshold=None,
        application_name='coursework-a6-original-preservation-readonly',
        options=(
            '-c default_transaction_read_only=on '
            '-c timezone=Europe/Moscow '
            '-c statement_timeout=120000 -c lock_timeout=3000 '
            '-c idle_in_transaction_session_timeout=120000'
        ),
    ) as conn:
        if conn.info.host != HOST or conn.info.port != PORT or conn.info.dbname != DATABASE:
            raise CheckError('Connection endpoint does not match the original demo.')
        conn.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
        try:
            settings = conn.execute(
                "SELECT current_database(), current_setting('transaction_isolation'), "
                "current_setting('transaction_read_only'), current_setting('TimeZone')"
            ).fetchone()
            if settings != (DATABASE, 'repeatable read', 'on', TIMEZONE):
                raise CheckError('Required database/transaction/timezone settings were not applied.')
            report['transaction'] = {
                'isolation': settings[1], 'read_only': True,
                'timezone': settings[3], 'ended_with': 'ROLLBACK',
            }
            for name in sorted(TABLE_NAMES):
                schema, table = name.split('.', 1)
                statement = sql.SQL('SELECT row_to_json(t)::text FROM {}.{} AS t').format(
                    sql.Identifier(schema), sql.Identifier(table)
                )
                # Python sorting avoids locale or distributed merge-order differences.
                # Original tables contain at most 19,205 rows; no server-side sort
                # or temporary table is needed. Count and digest use the same rows.
                rows = sorted(
                    row[0].encode('utf-8')
                    for row in conn.execute(statement).fetchall()
                )
                digest = hashlib.sha256()
                for row in rows:
                    digest.update(row)
                    digest.update(b'\n')
                actual = {'rows': len(rows), 'sha256': digest.hexdigest()}
                expected = manifest['tables'][name]
                report['tables'][name] = {
                    'expected': {'rows': expected['rows'], 'sha256': expected['sha256']},
                    'actual': actual,
                    'rows_match': actual['rows'] == expected['rows'],
                    'sha256_match': actual['sha256'] == expected['sha256'],
                }
        finally:
            conn.execute('ROLLBACK')
    report['table_count'] = len(report['tables'])
    report['success'] = all(
        result['rows_match'] and result['sha256_match']
        for result in report['tables'].values()
    ) and report['table_count'] == 16
    report['duration_seconds'] = round(time.monotonic() - started, 3)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, default=MANIFEST)
    parser.add_argument('--source-env', type=Path, default=CREDENTIALS)
    args = parser.parse_args()
    try:
        report = verify(args.manifest, args.source_env)
    except Exception as exc:
        # Do not expose arbitrary exception text: psycopg errors can include
        # connection details. No password, DSN or row content is ever printed.
        failure = {'success': False, 'error_type': type(exc).__name__}
        if isinstance(exc, CheckError):
            failure['error'] = str(exc)
        if isinstance(exc, psycopg.Error) and exc.sqlstate:
            failure['sqlstate'] = exc.sqlstate
        print(json.dumps(failure, indent=2, ensure_ascii=False))
        return 2
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report['success'] else 1


if __name__ == '__main__':
    sys.exit(main())
