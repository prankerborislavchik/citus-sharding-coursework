from __future__ import annotations
from dataclasses import replace
from datetime import datetime, timezone
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import subprocess
from unittest.mock import patch
import threading
import unittest
from uuid import uuid4

import psycopg
from psycopg import sql

from observer.config import Settings
from observer.store import Store
from observer.collector import Collector


class CollectorIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.admin_dsn = os.environ.get('OBS_TEST_DSN') or Settings.load().dsn
        cls.database_name = f'collector_test_{uuid4().hex}'
        with psycopg.connect(cls.admin_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(cls.database_name)))
        cls.dsn = psycopg.conninfo.make_conninfo(cls.admin_dsn, dbname=cls.database_name)

    @classmethod
    def tearDownClass(cls):
        with psycopg.connect(cls.admin_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(cls.database_name)))

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        root = Path(self.temporary.name)
        pilot_env = root / '.env'
        pilot_env.write_text('POSTGRES_PASSWORD=not-a-real-secret\n')
        pilot_env.chmod(0o600)
        self.settings = Settings(dsn=self.dsn, spool_path=root / 'requests.jsonl', shop_url='http://127.0.0.1:1',
                                 citus_project=f'observation-test-{uuid4().hex}', citus_port=1, pilot_env=pilot_env)
        self.store = Store(self.settings)
        self.store.initialize()
        with self.store.connect() as conn:
            conn.execute('TRUNCATE observation.requests,observation.samples,observation.events,observation.intervals,observation.cursors,observation.queue_requests')

    def test_cycle_persists_failed_probes_and_unknown_resources_without_erasing_history(self):
        interval = self.store.save_interval('Retained history', datetime(2026,1,1,tzinfo=timezone.utc), datetime(2026,1,2,tzinfo=timezone.utc))
        result = Collector(self.store).once()
        self.assertTrue(result['persisted'])
        with self.store.connect() as conn:
            rows = conn.execute('SELECT target,metric,value,status FROM observation.samples WHERE cycle_id=%s', (result['cycle_id'],)).fetchall()
        measurements = {(row['target'], row['metric']): row for row in rows}
        self.assertEqual(measurements[('shop', 'http_up')]['value'], 0)
        self.assertEqual(measurements[('coordinator', 'sql_up')]['value'], 0)
        self.assertEqual(measurements[('observer', 'collector_up')]['value'], 1)
        for target in ('coordinator', 'worker-1', 'worker-2'):
            for metric in ('cpu_percent', 'memory_bytes', 'distributed_placements', 'reference_placements'):
                self.assertIsNone(measurements[(target, metric)]['value'])
                self.assertEqual(measurements[(target, metric)]['status'], 'unknown')
        self.assertEqual(self.store.intervals()[0]['id'], interval['id'])

    def test_stopped_container_fails_its_probe_without_zero_resource_samples(self):
        def docker_command(arguments, **kwargs):
            if arguments[1] == 'ps':
                return subprocess.CompletedProcess(arguments, 0, 'isolated-worker-1\tworker-1\texited\n', '')
            if arguments[1] == 'exec':
                raise subprocess.CalledProcessError(1, arguments)
            self.fail('Stopped containers must not be sent to docker stats')

        with patch('subprocess.run', side_effect=docker_command):
            result = Collector(self.store).once()
        with self.store.connect() as conn:
            rows = conn.execute("SELECT metric,value FROM observation.samples WHERE cycle_id=%s AND target='worker-1'", (result['cycle_id'],)).fetchall()
        values = {row['metric']: row['value'] for row in rows}
        self.assertEqual(values['sql_up'], 0)
        self.assertIsNone(values['cpu_percent'])
        self.assertIsNone(values['memory_bytes'])

    def test_http_state_transition_is_recorded_as_observation_not_manual_action(self):
        class HealthHandler(BaseHTTPRequestHandler):
            status = 200

            def do_GET(self):
                self.send_response(self.status)
                self.end_headers()
                self.wfile.write(b'{}')

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(('127.0.0.1', 0), HealthHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        store = Store(replace(self.settings, shop_url=f'http://127.0.0.1:{server.server_port}'))
        collector = Collector(store)
        self.assertTrue(collector.once()['persisted'])
        HealthHandler.status = 503
        self.assertTrue(collector.once()['persisted'])
        with store.connect() as conn:
            events = conn.execute("SELECT source,event_type,metadata FROM observation.events WHERE metadata->>'target'='shop'").fetchall()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]['source'], 'collector')
        self.assertEqual(events[0]['event_type'], 'node_probe_changed')
        self.assertEqual(events[0]['metadata']['previous'], 1)
        self.assertEqual(events[0]['metadata']['current'], 0)

    def test_unavailable_history_is_reported_without_exposing_credentials(self):
        unavailable = Store(replace(self.settings, dsn='host=127.0.0.1 port=1 connect_timeout=1 password=hidden-password'))
        with self.assertLogs('observer.collector', level='ERROR') as logs:
            result = Collector(unavailable).once()
        self.assertFalse(result['persisted'])
        self.assertNotIn('hidden-password', '\n'.join(logs.output))
        self.assertGreater(result['samples'], 0)

    def test_stopped_loop_does_not_collect_or_change_history(self):
        stop = threading.Event()
        stop.set()
        Collector(self.store).run(stop)
        self.assertEqual(self.store.status()['counts']['samples'], 0)


if __name__ == '__main__':
    unittest.main()
