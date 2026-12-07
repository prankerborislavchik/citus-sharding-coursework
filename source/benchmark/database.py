"""Only the dedicated benchmark project can be prepared or reset."""
from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parent
SHOP = ROOT.parent / 'citus-shop'
sys.path.insert(0, str(SHOP))
from shop.migration import (TABLES, DISTRIBUTED, REFERENCES, apply_template,
                            catalog_rows, seed, fingerprint, invariant_counts)  # type: ignore

PORTS = {'postgres': 57433, 'citus': 57432}
SERVICES = {'postgres': ['bench-postgres'], 'citus': ['bench-coordinator', 'bench-worker-1', 'bench-worker-2']}
DATABASE = 'citus_benchmark'
IDENTITY = 'coursework-benchmark/v1'
RECENT = '''SELECT o.order_id,c.name AS customer_name,o.status,o.created_at,
    sum(i.unit_price*i.quantity) AS total,count(*) AS item_count
    FROM shop.orders o JOIN shop.customers c USING(store_id,customer_id)
    JOIN shop.order_items i USING(store_id,order_id) WHERE o.store_id=%s
    GROUP BY o.store_id,o.order_id,c.name ORDER BY o.created_at DESC,o.order_id LIMIT 10'''
AGGREGATE = '''SELECT s.store_id,s.name,count(a.order_id) AS order_count,coalesce(sum(a.total),0) AS revenue
    FROM shop.stores s LEFT JOIN (
        SELECT o.store_id,o.order_id,sum(i.unit_price*i.quantity) AS total
        FROM shop.orders o JOIN shop.order_items i USING(store_id,order_id)
        GROUP BY o.store_id,o.order_id
    ) a USING(store_id) GROUP BY s.store_id,s.name ORDER BY s.store_id'''

STORE_AGGREGATE = '''SELECT o.store_id,count(DISTINCT o.order_id) AS order_count,
    coalesce(sum(i.unit_price*i.quantity),0) AS revenue
    FROM shop.orders o JOIN shop.order_items i USING(store_id,order_id)
    WHERE o.store_id=%s GROUP BY o.store_id'''

def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str) + '\n')
    temporary.replace(path)


def password() -> str:
    path = ROOT / '.env'
    if not path.exists():
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, 'w') as stream:
            stream.write('BENCH_PASSWORD=' + secrets.token_hex(24) + '\n')
    if path.stat().st_mode & 0o077:
        raise RuntimeError('Benchmark .env must have permissions 0600')
    return path.read_text().strip().removeprefix('BENCH_PASSWORD=')


def compose(*args: str) -> str:
    password()
    result = subprocess.run(['docker', 'compose', '--project-name', 'coursework-citus-benchmark',
                             '--file', str(ROOT/'compose.yaml'), '--env-file', str(ROOT/'.env'), *args],
                            capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return result.stdout


def connect(backend: str) -> Any:
    # No arbitrary DSN option: demonstration ports and databases are unreachable here.
    return psycopg.connect(host='127.0.0.1', port=PORTS[backend], dbname=DATABASE,
        user='postgres', password=password(), row_factory=dict_row, autocommit=True,
        connect_timeout=10, application_name='coursework-benchmark',
        options='-c timezone=UTC -c statement_timeout=120000 -c lock_timeout=10000',
        prepare_threshold=None)


def guard(conn: Any, backend: str) -> None:
    if conn.info.dbname != DATABASE or conn.info.port != PORTS[backend]:
        raise RuntimeError('Refusing a non-benchmark database endpoint')
    row = conn.execute('SELECT identity,backend FROM benchmark_control.identity').fetchone()
    if row != {'identity': IDENTITY, 'backend': backend}:
        raise RuntimeError('Benchmark identity mismatch; refusing reset')


def up() -> None:
    compose('up', '-d', '--wait', '--wait-timeout', '120')
    for worker in SERVICES['citus'][1:]:
        compose('exec', '-T', worker, 'psql', '-U', 'postgres', '-d', DATABASE, '-v', 'ON_ERROR_STOP=1',
                '-c', 'CREATE EXTENSION IF NOT EXISTS citus')
    for backend in PORTS:
        with connect(backend) as conn:
            if backend == 'citus':
                conn.execute('CREATE EXTENSION IF NOT EXISTS citus')
                conn.execute("SELECT citus_set_coordinator_host('bench-coordinator',5432)")
                for worker in SERVICES['citus'][1:]:
                    if not conn.execute('SELECT 1 FROM pg_dist_node WHERE nodename=%s', (worker,)).fetchone():
                        conn.execute('SELECT citus_add_node(%s,5432)', (worker,))
            else:
                assert not conn.execute("SELECT 1 FROM pg_extension WHERE extname='citus'").fetchone()
            conn.execute('CREATE SCHEMA IF NOT EXISTS benchmark_control')
            conn.execute('CREATE TABLE IF NOT EXISTS benchmark_control.identity (singleton boolean PRIMARY KEY CHECK(singleton), identity text NOT NULL, backend text NOT NULL)')
            conn.execute('INSERT INTO benchmark_control.identity VALUES (true,%s,%s) ON CONFLICT DO NOTHING', (IDENTITY, backend))
            # Keep the external contract two fields, not the singleton implementation field.
            guard(conn, backend)


def settle_citus_transactions(timeout_seconds: float = 30.0) -> None:
    """Drain 2PC decisions before PID/counter reuse; called outside all timers.

    Callers must have joined and closed their writers. Recovery's return count
    alone is insufficient: stale decisions can be removed without a commit,
    and an unreachable worker can produce only a warning.
    """
    deadline = time.monotonic() + timeout_seconds
    expected_workers = {(name, 5432) for name in SERVICES['citus'][1:]}
    with connect('citus') as conn:
        guard(conn, 'citus')
        conn.execute("SET statement_timeout = '10s'")
        while True:
            conn.execute('SELECT recover_prepared_transactions()').fetchone()
            decisions = conn.execute('SELECT count(*) AS n FROM pg_dist_transaction').fetchone()['n']
            local = conn.execute('SELECT count(*) AS n FROM pg_prepared_xacts WHERE database=current_database()').fetchone()['n']
            workers = conn.execute("SELECT * FROM run_command_on_workers($$SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()$$)").fetchall()
            observed = {(row['nodename'], row['nodeport']) for row in workers}
            workers_empty = (len(workers) == 2 and observed == expected_workers and
                             all(row['success'] is True and str(row['result']).strip() == '0' for row in workers))
            if decisions == 0 and local == 0 and workers_empty:
                return
            if time.monotonic() >= deadline:
                raise RuntimeError('Citus 2PC recovery did not reach empty decisions/prepared transactions on all nodes; refusing backend switch')
            time.sleep(0.25)


def activate(backend: str) -> None:
    other = 'citus' if backend == 'postgres' else 'postgres'
    if other == 'citus':
        running = set(compose('ps', '--status', 'running', '--services').split())
        if running.intersection(SERVICES['citus']):
            # Complete partial startup before recovery rather than stopping a
            # worker while its coordinator cannot resolve prepared work.
            if not set(SERVICES['citus']).issubset(running):
                compose('up', '-d', '--wait', '--wait-timeout', '120', *SERVICES['citus'])
            settle_citus_transactions()
    compose('stop', *SERVICES[other])
    compose('up', '-d', '--wait', '--wait-timeout', '120', *SERVICES[backend])
    if backend == 'citus':
        settle_citus_transactions()


def settings(conn: Any) -> dict:
    names = ['server_version', 'shared_preload_libraries', 'shared_buffers', 'work_mem', 'max_connections',
             'max_parallel_workers', 'max_parallel_workers_per_gather', 'fsync', 'full_page_writes',
             'synchronous_commit', 'autovacuum', 'wal_level', 'max_wal_size', 'statement_timeout',
             'lock_timeout', 'jit', 'effective_cache_size']
    result = {name: conn.execute('SELECT current_setting(%s) AS value', (name,)).fetchone()['value'] for name in names}
    result['citus_installed'] = bool(conn.execute("SELECT 1 FROM pg_extension WHERE extname='citus'").fetchone())
    if result['citus_installed']:
        result['citus_version'] = conn.execute('SELECT citus_version() AS version').fetchone()['version']
        result['citus_adaptive_executor_pool_size'] = conn.execute("SHOW citus.max_adaptive_executor_pool_size").fetchone()
        result['shards'] = conn.execute("SELECT logicalrelid::text AS relation,count(*) AS shards FROM pg_dist_shard WHERE logicalrelid::text LIKE 'shop.%' GROUP BY logicalrelid ORDER BY logicalrelid::text").fetchall()
        for key,file in [('placements','placements.sql'),('workers','worker-settings.sql')]:
            records=conn.execute((ROOT/'sql'/file).read_text()).fetchall()
            if not records or any(not row['success'] or not row['result'] for row in records):
                raise RuntimeError('Incomplete physical resource evidence: '+key)
            for row in records:
                row['result']=json.loads(row['result'])
                if key=='placements' and any(row['result'].get(field) is None for field in ['relation_bytes','table_bytes','indexes_bytes','total_bytes']):
                    raise RuntimeError('Missing placement size')
            result[key]=records

    result['indexes'] = conn.execute("SELECT tablename,indexdef FROM pg_indexes WHERE schemaname='shop' ORDER BY tablename,indexname").fetchall()
    result['relations'] = conn.execute("SELECT relname,pg_relation_size(c.oid) AS heap_bytes,pg_indexes_size(c.oid) AS indexes_bytes,pg_total_relation_size(c.oid) AS local_bytes FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='shop' AND c.relkind='r' ORDER BY relname").fetchall()
    return result


def prepare(backend: str, orders: int, output: Path) -> dict:
    if orders not in (9600, 96000):
        raise ValueError('Only the two agreed scales are supported')
    with connect(backend) as conn:
        guard(conn, backend)
        with conn.transaction():
            conn.execute('DROP SCHEMA IF EXISTS shop CASCADE')
            conn.execute('DROP SCHEMA IF EXISTS baseline CASCADE')
            apply_template(conn, 'schema.sql', 'baseline')
            apply_template(conn, 'foreign_keys.sql', 'baseline')
            seed(conn, catalog_rows(SHOP/'data/catalog.json'), 32, 50, orders // 32)
            apply_template(conn, 'schema.sql', 'shop')
            apply_template(conn, 'foreign_keys.sql', 'shop')
            for table in TABLES:
                conn.execute(sql.SQL('INSERT INTO shop.{} SELECT * FROM baseline.{}').format(sql.Identifier(table), sql.Identifier(table)))
        expected = fingerprint(conn, 'baseline')
        if backend == 'citus':
            with conn.transaction():
                conn.execute('SET LOCAL citus.enable_local_execution=off')
                conn.execute("SET LOCAL citus.multi_shard_modify_mode='sequential'")
                foreign_keys = conn.execute("SELECT c.relname,co.conname FROM pg_constraint co JOIN pg_class c ON c.oid=co.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='shop' AND co.contype='f'").fetchall()
                for fk in foreign_keys:
                    conn.execute(sql.SQL('ALTER TABLE shop.{} DROP CONSTRAINT {}').format(sql.Identifier(fk['relname']), sql.Identifier(fk['conname'])))
                for table in REFERENCES:
                    conn.execute('SELECT create_reference_table(%s)', ('shop.' + table,))
                conn.execute('SET LOCAL citus.shard_count=16')
                for table in DISTRIBUTED:
                    conn.execute("SELECT create_distributed_table(%s,'store_id',colocate_with => %s)", ('shop.' + table, 'none' if table == 'stores' else 'shop.stores'))
                apply_template(conn, 'foreign_keys.sql', 'shop')
        actual = fingerprint(conn, 'shop')
        if actual != expected:
            raise RuntimeError('Data changed during preparation/distribution')
        invariants = invariant_counts(conn, 'shop')
        for table in TABLES:
            conn.execute(sql.SQL('ANALYZE shop.{}').format(sql.Identifier(table)))
        queries = {'recent': {store:conn.execute(RECENT, (store,)).fetchall() for store in range(1,33)},
                   'store_aggregate':conn.execute(STORE_AGGREGATE,(1,)).fetchall(),
                   'aggregate': conn.execute(AGGREGATE).fetchall()}
        result = {'backend': backend, 'orders': orders, 'validation': {'ok': True, 'invariants': invariants},
                  'fingerprint': {'tables': {k:v for k,v in actual.items() if k != 'revenue'}, 'revenue': actual['revenue']},
                  'query_results': queries, 'settings': settings(conn),
                  'catalog_sha256': hashlib.sha256((SHOP/'data/catalog.json').read_bytes()).hexdigest()}
        write_json(output/f'prepare-{backend}-{orders}.json', result)
        for name, query, params in [('recent', RECENT, (1,)), ('aggregate', AGGREGATE, ()), ('store-aggregate', STORE_AGGREGATE, (1,))]:
            if backend == 'citus': conn.execute('SET citus.explain_all_tasks=on')
            lines = conn.execute('EXPLAIN (ANALYZE, BUFFERS, VERBOSE, COSTS OFF) ' + query, params).fetchall()
            (output/f'plan-{backend}-{orders}-{name}.txt').write_text('\n'.join(next(iter(row.values())) for row in lines) + '\n')
        return result
