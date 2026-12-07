from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import tempfile
from time import monotonic, sleep
import unittest
from uuid import uuid4

import psycopg
from psycopg import sql

from observer.config import Settings
from observer.ingest import ingest_journal
from observer.store import Store

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'citus-shop'))
from shop.observation import ObservationJournal
sys.path.pop(0)


class JournalIsolationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.admin_dsn = os.environ.get('OBS_TEST_DSN') or Settings.load().dsn
        cls.database_name = f'ingest_test_{uuid4().hex}'
        with psycopg.connect(cls.admin_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(cls.database_name)))
        cls.dsn = psycopg.conninfo.make_conninfo(cls.admin_dsn, dbname=cls.database_name)

    @classmethod
    def tearDownClass(cls):
        with psycopg.connect(cls.admin_dsn, autocommit=True) as conn:
            conn.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(cls.database_name)))

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / 'requests.jsonl'
        self.store = Store(Settings(dsn=self.dsn, spool_path=self.path, collector_enabled=False))
        self.store.initialize()
        with self.store.connect() as conn:
            conn.execute('TRUNCATE observation.requests,observation.events,observation.cursors')

    def record(self):
        now = datetime.now(timezone.utc).isoformat()
        return {'version': 1, 'kind': 'request', 'observation_id': str(uuid4()), 'started_at': now,
                'finished_at': now, 'duration_ms': 1, 'method': 'GET', 'route': '/api/stores',
                'status': 200, 'outcome': 'success', 'completed': True}

    def test_history_lock_cannot_block_the_api_journal_writer(self):
        journal = ObservationJournal(self.path)
        self.assertTrue(journal.append(self.record()))
        writer_blocked = False
        with self.store.connect() as blocker, ThreadPoolExecutor(max_workers=2) as executor:
            blocker.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (str(self.path.resolve()),))
            importer = executor.submit(ingest_journal, self.store)
            try:
                deadline = monotonic() + 5
                while monotonic() < deadline:
                    with self.store.connect() as probe:
                        waiting = probe.execute("SELECT count(*) AS n FROM pg_stat_activity WHERE datname=current_database() AND wait_event='advisory'").fetchone()['n']
                    if waiting:
                        break
                    sleep(0.02)
                else:
                    self.fail('Importer never reached the controlled database lock')
                writer = executor.submit(journal.append, self.record())
                try:
                    self.assertTrue(writer.result(timeout=1))
                except TimeoutError:
                    writer_blocked = True
            finally:
                blocker.rollback()
                importer.result(timeout=10)
            if writer_blocked:
                self.assertTrue(writer.result(timeout=5))
        self.assertFalse(writer_blocked, 'Waiting for history storage must not hold the API spool lock')
        ingest_journal(self.store)
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) AS n FROM observation.requests').fetchone()['n'], 2)

    def test_invalid_json_values_are_skipped_without_poisoning_following_records(self):
        event = {'kind': 'event', 'event_id': str(uuid4()), 'occurred_at': datetime.now(timezone.utc).isoformat(),
                 'source': 'manual-control', 'event_type': 'worker.changed', 'message': 'Recorded action', 'metadata': {'bad': float('nan')}}
        null_text = self.record()
        null_text['route'] = '/api/invalid\0text'
        overflow = json.dumps({**event, 'metadata': {'bad': 1}}).replace('"bad": 1', '"bad": 1e999')
        self.path.write_text(json.dumps(event)+'\n'+json.dumps(null_text)+'\n'+overflow+'\n'+json.dumps(self.record())+'\n')
        summary = ingest_journal(self.store)
        self.assertEqual(summary, {'read': 1, 'invalid': 3, 'pending_bytes': 0})
        self.assertEqual(ingest_journal(self.store), {'read': 0, 'invalid': 0, 'pending_bytes': 0})
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) AS n FROM observation.requests').fetchone()['n'], 1)
            self.assertEqual(conn.execute('SELECT count(*) AS n FROM observation.events').fetchone()['n'], 3)


if __name__ == '__main__':
    unittest.main()
