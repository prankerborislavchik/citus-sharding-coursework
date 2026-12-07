from __future__ import annotations

import asyncio
from datetime import datetime
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from uuid import UUID

from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from fastapi.testclient import TestClient

from shop.observation import ObservationJournal, ObservationMiddleware

from shop.api import create_app
from shop.db import Database


class ObservationJournalTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / 'observations.jsonl'
        self.environment = patch.dict(os.environ, {'CITUS_OBSERVATION_LOG': str(self.path)})
        self.environment.start()
        self.addCleanup(self.environment.stop)
        # This test instance cannot connect to or mutate the user's shop.
        self.app = create_app(Database('host=127.0.0.1 port=1 connect_timeout=1 dbname=unused'))
        self.client = TestClient(self.app)
        self.addCleanup(self.client.close)

    def records(self):
        return [json.loads(line) for line in self.path.read_text().splitlines()]

    def test_successful_request_has_correlated_duration_and_safe_run_label(self):
        response = self.client.get('/api/openapi.json', headers={'X-Observation-Run': 'manual-load_1'})
        self.assertEqual(response.status_code, 200)
        observation_id = response.headers['X-Observation-ID']
        UUID(observation_id)
        [record] = self.records()
        self.assertEqual(record['observation_id'], observation_id)
        self.assertEqual(record['version'], 1)
        self.assertEqual(record['kind'], 'request')
        self.assertEqual(record['method'], 'GET')
        self.assertEqual(record['route'], '/api/openapi.json')
        self.assertEqual(record['status'], 200)
        self.assertEqual(record['outcome'], 'success')
        self.assertEqual(record['run_id'], 'manual-load_1')
        self.assertGreaterEqual(record['duration_ms'], 0)
        self.assertLessEqual(datetime.fromisoformat(record['started_at']), datetime.fromisoformat(record['finished_at']))
        self.assertEqual(datetime.fromisoformat(record['finished_at']).utcoffset().total_seconds(), 0)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)

    def test_validation_and_unavailable_database_are_distinct_observations(self):
        invalid = self.client.post('/api/stores/7/orders?token=secret-query', json={'password': 'secret-body'},
                                   headers={'Authorization': 'Bearer secret-header', 'X-Observation-Run': 'unsafe run secret'})
        unavailable = self.client.get('/api/stores/7/products')
        probe = self.client.get('/api/health')
        self.assertEqual([invalid.status_code, unavailable.status_code, probe.status_code], [422, 503, 503])
        validation, failure, health = self.records()
        self.assertEqual(validation['outcome'], 'client_error')
        self.assertEqual(validation['error_code'], 'invalid_request')
        self.assertEqual(validation['route'], '/api/stores/{sid}/orders')
        self.assertEqual(validation['path'], '/api/stores/7/orders')
        self.assertEqual(validation['store_id'], 7)
        self.assertNotIn('run_id', validation)
        self.assertEqual(failure['outcome'], 'server_error')
        self.assertEqual(failure['error_code'], 'database_unavailable')
        self.assertEqual(health['kind'], 'probe')
        self.assertNotIn('secret', self.path.read_text())

    def test_stream_duration_finishes_after_last_body_chunk(self):
        app = FastAPI()
        app.add_middleware(ObservationMiddleware, journal=ObservationJournal(self.path))

        @app.get('/api/stream')
        async def stream():
            async def chunks():
                yield b'first'
                await asyncio.sleep(0.025)
                self.assertFalse(self.path.exists(), 'A partial response must not be recorded as finished')
                yield b'last'
            return StreamingResponse(chunks())

        with TestClient(app) as client:
            response = client.get('/api/stream')
        self.assertEqual(response.content, b'firstlast')
        [record] = self.records()
        self.assertGreaterEqual(record['duration_ms'], 25)
        self.assertEqual(record['status'], 200)

    def test_spool_failure_is_logged_without_breaking_response(self):
        with patch.dict(os.environ, {'CITUS_OBSERVATION_LOG': str(self.path / 'missing-parent.jsonl')}):
            app = create_app()
        with self.assertLogs('shop.observation', level='ERROR') as logs, TestClient(app) as client:
            response = client.get('/api/openapi.json')
        self.assertEqual(response.status_code, 200)
        self.assertIn('append failed', logs.output[0])
        self.assertNotIn(str(self.path), logs.output[0])
        self.assertFalse(self.path.exists())

    def test_unknown_and_invalid_identifier_paths_do_not_leak_into_journal(self):
        self.client.get('/api/secret-personal-path?password=secret-query')
        self.client.get('/api/stores/secret-store/products')
        unknown, invalid = self.records()
        self.assertEqual(unknown['route'], '__unmatched__')
        self.assertNotIn('path', unknown)
        self.assertEqual(invalid['route'], '/api/stores/{sid}/products')
        self.assertNotIn('store_id', invalid)
        self.assertNotIn('path', invalid)
        self.assertNotIn('secret', self.path.read_text())

    def test_interrupted_stream_is_not_reported_as_success(self):
        app = FastAPI()
        app.add_middleware(ObservationMiddleware, journal=ObservationJournal(self.path))

        @app.get('/api/interrupted')
        async def interrupted():
            async def chunks():
                yield b'partial'
                raise RuntimeError('secret-internal-details')
            return StreamingResponse(chunks())

        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.get('/api/interrupted')
        self.assertEqual(response.status_code, 200)  # Headers were already sent.
        [record] = self.records()
        self.assertFalse(record['completed'])
        self.assertEqual(record['outcome'], 'server_error')
        self.assertEqual(record['error_code'], 'response_incomplete')
        self.assertNotIn('secret-internal-details', self.path.read_text())

    def test_control_events_have_stable_ids_and_bounded_structured_metadata(self):
        from shop.observation import emit_event
        event_id = emit_event(ObservationJournal(self.path), source='manual-control',
                              event_type='worker.stopped', message='Worker stopped by operator',
                              operation_id='op-42', metadata={'node': 'worker-2', 'result': 'stopped'})
        self.assertIsNotNone(event_id)
        UUID(event_id)
        [record] = self.records()
        self.assertEqual(record['version'], 1)
        self.assertEqual(record['kind'], 'event')
        self.assertEqual(record['event_id'], event_id)
        self.assertEqual(record['source'], 'manual-control')
        self.assertEqual(record['event_type'], 'worker.stopped')
        self.assertEqual(record['operation_id'], 'op-42')
        self.assertEqual(record['metadata'], {'node': 'worker-2', 'result': 'stopped'})
        self.assertEqual(datetime.fromisoformat(record['occurred_at']).utcoffset().total_seconds(), 0)
        with self.assertLogs('shop.observation', level='ERROR'):
            rejected = emit_event(ObservationJournal(self.path), source='manual-control',
                                  event_type='worker.stopped', message='ignored',
                                  metadata={'oversized': 'x' * 257})
        self.assertIsNone(rejected)
        self.assertEqual(len(self.records()), 1)

    def test_short_write_does_not_corrupt_prior_or_following_records(self):
        self.client.get('/api/openapi.json')
        original = self.path.read_bytes()
        write = os.write

        def short_write(fd, payload):
            return write(fd, payload[:12])

        with patch('os.write', side_effect=short_write), self.assertLogs('shop.observation', level='ERROR'):
            response = self.client.get('/api/openapi.json')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.path.read_bytes(), original)
        self.client.get('/api/openapi.json')
        self.assertEqual(len(self.records()), 2)

    def test_unhandled_error_response_has_completion_and_correlation(self):
        from shop.observation import ObservedFastAPI
        app = ObservedFastAPI()
        app.state.observation_journal = ObservationJournal(self.path)

        @app.get('/api/fail')
        async def fail():
            raise RuntimeError('secret-internal-details')

        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.get('/api/fail')
        self.assertEqual(response.status_code, 500)
        [record] = self.records()
        self.assertTrue(record['completed'])
        self.assertEqual(record['observation_id'], response.headers['X-Observation-ID'])
        self.assertEqual(record['outcome'], 'server_error')
        self.assertEqual(record['error_code'], 'http_500')
        self.assertNotIn('secret-internal-details', self.path.read_text())

    def test_fifo_spool_is_rejected_without_hanging_requests(self):
        os.mkfifo(self.path)
        with self.assertLogs('shop.observation', level='ERROR'):
            response = self.client.get('/api/openapi.json')
        self.assertEqual(response.status_code, 200)

    def test_symlink_spool_cannot_overwrite_another_file(self):
        target = Path(self.temporary.name) / 'private.txt'
        target.write_text('unchanged')
        self.path.symlink_to(target)
        with self.assertLogs('shop.observation', level='ERROR'):
            response = self.client.get('/api/openapi.json')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(target.read_text(), 'unchanged')


if __name__ == '__main__':
    unittest.main()
