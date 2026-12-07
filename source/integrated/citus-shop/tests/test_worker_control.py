"""HTTP tests with Docker replaced only at the external subprocess boundary."""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from fastapi.testclient import TestClient
from shop.api import create_app
from shop.worker_control import WorkerControl
from shop.db import Database


class DockerFixture:
    def __init__(self):
        self.running = True
        self.calls = []

    def __call__(self, argv, **kwargs):
        self.calls.append(argv)
        if argv[1] == 'ps':
            output = 'abc123\n' if 'label=com.docker.compose.service=worker-1' in argv else ''
        elif argv[1] == 'inspect':
            output = json.dumps({'id': 'abc123', 'state': 'running' if self.running else 'exited',
                'running': self.running, 'project': 'coursework-citus-integrated', 'service': 'worker-1',
                'mounts': [{'Type': 'volume', 'Name': 'coursework-citus-integrated-worker-1-data',
                            'Destination': '/var/lib/postgresql'}]})
        elif argv[1] == 'kill':
            self.running = False
            output = 'abc123'
        elif argv[1] == 'start':
            self.running = True
            output = 'abc123'
        elif argv[1] == 'exec':
            output = '1\n'
        else:
            raise AssertionError(argv)
        return subprocess.CompletedProcess(argv, 0, output, '')


class WorkerControlTests(unittest.TestCase):
    def test_control_requires_local_client_host_and_explicit_same_origin_action(self):
        docker = DockerFixture()
        with tempfile.TemporaryDirectory() as directory:
            control = WorkerControl(journal=Path(directory) / 'operations.jsonl', runner=docker)
            cases = [
                ('127.0.0.1', 'http://127.0.0.1:8000', {}),
                ('127.0.0.1', 'http://127.0.0.1:8000', {'Origin': 'https://outside.example'}),
                ('127.0.0.1', 'http://outside.example', {}),
                ('192.0.2.1', 'http://127.0.0.1:8000', {}),
                ('127.0.0.1', 'http://127.0.0.1:8000', {'Sec-Fetch-Site': 'cross-site'}),
            ]
            for index, (address, url, extra) in enumerate(cases):
                with self.subTest(index=index):
                    headers = {} if index == 0 else {'X-Coursework-Action': 'worker-control', **extra}
                    with TestClient(create_app(workers=control), base_url=url,
                                    client=(address, 50000)) as client:
                        response = client.post('/api/workers/worker-1/stop', json={}, headers=headers)
                        self.assertEqual(response.status_code, 403, response.text)
            self.assertEqual(docker.calls, [])

    def test_missing_unknown_and_unrelated_workers_are_never_created_or_stopped(self):
        docker = DockerFixture()
        with tempfile.TemporaryDirectory() as directory:
            control = WorkerControl(journal=Path(directory) / 'operations.jsonl', runner=docker)
            with TestClient(create_app(workers=control), base_url='http://localhost:8000',
                            client=('127.0.0.1', 50000)) as client:
                headers = {'X-Coursework-Action': 'worker-control', 'Origin': 'http://localhost:8000'}
                for worker, action, status in [('worker-3', 'start', 409), ('coordinator', 'stop', 404),
                                               ('worker-1', 'remove', 404)]:
                    response = client.post(f'/api/workers/{worker}/{action}', json={}, headers=headers)
                    self.assertEqual(response.status_code, status, response.text)
                body = client.post('/api/workers/worker-1/stop', json={'container': 'other'}, headers=headers)
                self.assertEqual(body.status_code, 422)
            self.assertFalse(any(c[1] in {'kill', 'start', 'create', 'rm'} for c in docker.calls))

    def test_worker_probe_distinguishes_process_state_sql_readiness_and_missing(self):
        docker = DockerFixture()
        def failing_sql(argv, **kwargs):
            if argv[1] == 'exec':
                return subprocess.CompletedProcess(argv, 1, '', 'SQL unavailable')
            return docker(argv, **kwargs)
        with TestClient(create_app(workers=WorkerControl(runner=failing_sql))) as client:
            response = client.get('/api/workers')
            self.assertEqual(response.status_code, 200)
            workers = {w['service']: w for w in response.json()['workers']}
            self.assertEqual(workers['worker-1']['state'], 'running')
            self.assertFalse(workers['worker-1']['sql_ready'])
            self.assertEqual(workers['worker-3']['state'], 'missing')

    def test_wrong_volume_is_rejected_before_mutation(self):
        docker = DockerFixture()
        def wrong_volume(argv, **kwargs):
            result = docker(argv, **kwargs)
            if argv[1] == 'inspect':
                info = json.loads(result.stdout)
                info['mounts'][0]['Name'] = 'unrelated-data'
                result.stdout = json.dumps(info)
            return result
        with tempfile.TemporaryDirectory() as directory:
            control = WorkerControl(journal=Path(directory) / 'operations.jsonl', runner=wrong_volume)
            with TestClient(create_app(workers=control), base_url='http://127.0.0.1:8000',
                            client=('127.0.0.1', 50000)) as client:
                response = client.post('/api/workers/worker-1/stop', json={},
                                       headers={'X-Coursework-Action': 'worker-control'})
                self.assertEqual(response.status_code, 409)
                self.assertEqual(response.json()['error']['code'], 'unsafe_worker')
            self.assertFalse(any(c[1] in {'kill', 'start'} for c in docker.calls))

    def test_addressed_stop_and_return_work_without_database_and_keep_an_audit(self):
        docker = DockerFixture()
        with tempfile.TemporaryDirectory() as directory:
            journal = Path(directory) / 'operations.jsonl'
            control = WorkerControl(journal=journal, runner=docker)
            unavailable = Database('host=127.0.0.1 port=1 dbname=x connect_timeout=1')
            with TestClient(create_app(unavailable, control), base_url='http://127.0.0.1:8000',
                            client=('127.0.0.1', 50000)) as client:
                headers = {'X-Coursework-Action': 'worker-control'}
                stopped = client.post('/api/workers/worker-1/stop', json={}, headers=headers)
                self.assertEqual(stopped.status_code, 200, stopped.text)
                self.assertEqual(stopped.json()['status'], 'completed')
                again = client.post('/api/workers/worker-1/stop', json={}, headers=headers)
                self.assertEqual(again.json()['status'], 'unchanged')
                returned = client.post('/api/workers/worker-1/start', json={}, headers=headers)
                self.assertEqual(returned.status_code, 200, returned.text)
                self.assertTrue(docker.running)
            mutations = [call for call in docker.calls if call[1] in {'kill', 'start'}]
            self.assertEqual(mutations, [['docker', 'kill', '--signal', 'SIGKILL', 'abc123'],
                                         ['docker', 'start', 'abc123']])
            records = [json.loads(line) for line in journal.read_text().splitlines()]
            self.assertEqual(sum(r['event'] == 'finished' for r in records), 3)


if __name__ == '__main__':
    unittest.main()
