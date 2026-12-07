from __future__ import annotations
import os
import io
import json
import zipfile
from datetime import datetime, timedelta, timezone
import tempfile
import subprocess
import sys
from uuid import uuid4
import unittest
from pathlib import Path
import psycopg
from psycopg import sql
from fastapi.testclient import TestClient
from observer.api import create_app
from observer.config import Settings

ROOT = Path(__file__).resolve().parents[1]

class ObservationAPI(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Settings.load()
        cls.name = f'observation_test_{os.getpid()}'
        with psycopg.connect(cls.root.dsn, autocommit=True) as conn:
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(cls.name)))
        cls.dsn = psycopg.conninfo.make_conninfo(cls.root.dsn, dbname=cls.name)
        cls.temp = tempfile.TemporaryDirectory()
        cls.settings = Settings(dsn=cls.dsn, spool_path=Path(cls.temp.name)/'requests.jsonl', collector_enabled=False)
        cls.client = TestClient(create_app(cls.settings))
        cls.client.__enter__()

    @classmethod
    def tearDownClass(cls):
        cls.client.__exit__(None, None, None)
        cls.temp.cleanup()
        with psycopg.connect(cls.root.dsn, autocommit=True) as conn:
            conn.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(cls.name)))

    def setUp(self):
        self.settings.spool_path.unlink(missing_ok=True)
        with psycopg.connect(self.dsn) as conn:
            conn.execute("TRUNCATE observation.requests, observation.samples, observation.events, observation.intervals, observation.cursors,observation.queue_requests")

    def test_empty_history_is_explicit(self):
        response = self.client.get('/api/status')
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()['counts'], {'requests': 0, 'samples': 0, 'events': 0, 'queue_requests': 0})
        self.assertIsNone(response.json()['last_observed_at'])
        self.assertEqual(self.client.get('/api/intervals').json(), [])

    def test_saved_interval_survives_restart_and_exports_immutable_snapshot(self):
        end = datetime.now(timezone.utc)
        body = {'name': 'Ручная проверка', 'start_at': (end-timedelta(minutes=5)).isoformat(), 'end_at': end.isoformat()}
        response = self.client.post('/api/intervals', json=body)
        self.assertEqual(response.status_code, 201, response.text)
        saved = response.json()
        with TestClient(create_app(self.settings)) as restarted:
            listed = restarted.get('/api/intervals').json()
            self.assertEqual(listed[0]['id'], saved['id'])
            export = restarted.get(f"/api/intervals/{saved['id']}/export")
            self.assertEqual(export.status_code, 200, export.text if export.status_code != 200 else '')
        with zipfile.ZipFile(io.BytesIO(export.content)) as archive:
            manifest = json.loads(archive.read('manifest.json'))
            self.assertEqual(manifest['interval']['name'], 'Ручная проверка')
            self.assertEqual(manifest['counts'], {'requests': 0, 'samples': 0, 'events': 0, 'queue_requests': 0})
        again = self.client.get(f"/api/intervals/{saved['id']}/export")
        self.assertEqual(export.content, again.content)

    def test_journal_import_is_idempotent_and_waits_for_complete_lines(self):
        now = datetime.now(timezone.utc).isoformat()
        record = {'version': 1, 'kind': 'request', 'observation_id': str(uuid4()), 'started_at': now, 'finished_at': now, 'duration_ms': 12.5, 'method': 'GET', 'route': '/api/stores', 'status': 200, 'outcome': 'success', 'run_id': 'known-run', 'completed': True}
        self.settings.spool_path.write_text(json.dumps(record))
        env = {**os.environ, 'OBS_DSN': self.dsn, 'CITUS_OBSERVATION_LOG': str(self.settings.spool_path)}
        command = [sys.executable, str(ROOT/'manage.py'), 'collect-once', '--journal-only']
        first = subprocess.run(command, env=env, capture_output=True, text=True)
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(self.client.get('/api/status').json()['counts']['requests'], 0)
        with self.settings.spool_path.open('a') as stream:
            stream.write('\n')
        for _ in range(2):
            result = subprocess.run(command, env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.client.get('/api/status').json()['counts']['requests'], 1)
        saved = self.client.post('/api/intervals', json={'name':'Импорт', 'start_at': (datetime.now(timezone.utc)-timedelta(minutes=1)).isoformat(), 'end_at': datetime.now(timezone.utc).isoformat()}).json()
        exported = self.client.get(f"/api/intervals/{saved['id']}/export")
        with zipfile.ZipFile(io.BytesIO(exported.content)) as archive:
            lines = archive.read('requests.jsonl').decode().splitlines()
            self.assertEqual(len(lines), 1)
            self.assertEqual(json.loads(lines[0])['raw']['observation_id'], record['observation_id'])

    def test_manual_annotation_is_preserved_and_invalid_ranges_rejected(self):
        response = self.client.post('/api/events', json={'message': 'Вручную выбрал второй узел'})
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()['source'], 'manual')
        self.assertEqual(self.client.get('/api/status').json()['counts']['events'], 1)
        for start, end in [('2026-01-01T00:00:00','2026-01-01T00:01:00'),('2026-01-02T00:00:00Z','2026-01-01T00:00:00Z')]:
            invalid = self.client.post('/api/intervals', json={'name':'bad', 'start_at':start, 'end_at':end})
            self.assertEqual(invalid.status_code, 422, invalid.text)
        unknown = self.client.get(f'/api/intervals/{uuid4()}/export')
        self.assertEqual(unknown.status_code, 404)

    def test_first_export_imports_already_completed_requests(self):
        now = datetime.now(timezone.utc)
        record = {'version':1,'kind':'request','observation_id':str(uuid4()),'started_at':now.isoformat(),'finished_at':now.isoformat(),'duration_ms':1.5,'method':'GET','route':'/api/stores','status':200,'outcome':'success'}
        self.settings.spool_path.write_text(json.dumps(record)+'\n')
        saved = self.client.post('/api/intervals',json={'name':'Fresh completed request','start_at':(now-timedelta(seconds=1)).isoformat(),'end_at':datetime.now(timezone.utc).isoformat()}).json()
        self.settings.spool_path.write_text(json.dumps(record))
        pending=self.client.get(f"/api/intervals/{saved['id']}/export")
        self.assertEqual(pending.status_code,409)
        with self.settings.spool_path.open('a') as stream:
            stream.write('\n')
        exported=self.client.get(f"/api/intervals/{saved['id']}/export")
        self.assertEqual(exported.status_code,200)
        with zipfile.ZipFile(io.BytesIO(exported.content)) as archive:
            self.assertEqual(json.loads(archive.read('manifest.json'))['counts']['requests'],1)
            self.assertIn(record['observation_id'],archive.read('requests.jsonl').decode())
        self.settings.spool_path.write_text(json.dumps({**record,'observation_id':str(uuid4())})+'\n')
        self.assertEqual(self.client.get(f"/api/intervals/{saved['id']}/export").content,exported.content)
