"""Addressed local control of existing coursework workers, independent of SQL."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import time
from typing import Any, Callable
from uuid import uuid4

from .db import ROOT

PROJECT = 'coursework-citus-integrated'
WORKERS = ('worker-1', 'worker-2', 'worker-3')
INSPECT = ('{"id":{{json .Id}},"state":{{json .State.Status}},'
           '"running":{{json .State.Running}},'
           '"project":{{json (index .Config.Labels "com.docker.compose.project")}},'
           '"service":{{json (index .Config.Labels "com.docker.compose.service")}},'
           '"mounts":{{json .Mounts}}}')
Runner = Callable[..., subprocess.CompletedProcess[str]]


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


class ControlError(Exception):
    def __init__(self, code: str, message: str, status: int = 503):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


class WorkerControl:
    def __init__(self, *, journal: Path | None = None, runner: Runner = subprocess.run):
        self.journal = journal or ROOT / 'evidence' / 'worker-operations.jsonl'
        self.runner = runner

    def _run(self, *args: str, timeout: int = 15) -> str:
        try:
            result = self.runner(['docker', *args], capture_output=True, text=True,
                                 timeout=timeout, check=False)
        except subprocess.TimeoutExpired as exc:
            raise ControlError('control_timeout', 'Команда не завершилась вовремя. Обновите состояние узла перед повтором.', 504) from exc
        except OSError as exc:
            raise ControlError('docker_unavailable', 'Локальное управление Docker недоступно.') from exc
        if result.returncode:
            raise ControlError('docker_error', 'Docker не выполнил команду. Проверьте состояние узла.')
        return result.stdout.strip()

    def _container(self, service: str) -> dict[str, Any] | None:
        if service not in WORKERS:
            raise ControlError('unknown_worker', 'Этот узел не входит в учебный кластер.', 404)
        ids = self._run('ps', '--all', '--filter', f'label=com.docker.compose.project={PROJECT}',
                        '--filter', f'label=com.docker.compose.service={service}', '--format', '{{.ID}}').splitlines()
        if not ids:
            return None
        if len(ids) != 1:
            raise ControlError('ambiguous_worker', 'Для узла найдено несколько контейнеров.', 409)
        try:
            info: dict[str, Any] = json.loads(self._run('inspect', '--format', INSPECT, ids[0]))
            persistent = any(m.get('Type') == 'volume' and m.get('Name') == f'{PROJECT}-{service}-data'
                             and m.get('Destination') == '/var/lib/postgresql' for m in info['mounts'])
            if info['project'] != PROJECT or info['service'] != service or not persistent:
                raise ControlError('unsafe_worker', 'Метки контейнера или постоянный диск не соответствуют учебному узлу.', 409)
            if not isinstance(info['running'], bool) or not info['id']:
                raise ValueError('Invalid state')
            return info
        except (KeyError, TypeError, ValueError) as exc:
            raise ControlError('invalid_docker_state', 'Не удалось прочитать состояние контейнера.') from exc

    def _probe(self, service: str) -> dict[str, Any]:
        started = time.monotonic()
        result: dict[str, Any] = {'service': service, 'state': 'unknown', 'sql_ready': False,
                                  'observed_at': now(), 'message': ''}
        try:
            info = self._container(service)
            if info is None:
                result.update(state='missing', message='Контейнер отсутствует; запуск не создаёт новый узел.')
            else:
                result.update(state=info['state'], container_id=info['id'])
                if info['running']:
                    ready = self._run('exec', '-e', 'PGCONNECT_TIMEOUT=2', info['id'],
                                      'psql', '-X', '--no-password', '-h', '127.0.0.1', '-U', 'postgres',
                                      '-d', 'citus_pilot', '-Atc', 'SELECT 1', timeout=5) == '1'
                    result.update(sql_ready=ready, message='SQL отвечает.' if ready else 'SQL ещё не готов.')
                else:
                    result['message'] = 'Контейнер остановлен; постоянный диск сохранён.'
        except ControlError as exc:
            result.update(message=exc.message, error=exc.code)
        result.update(finished_at=now(), duration_ms=round((time.monotonic() - started) * 1000, 1))
        return result

    def workers(self) -> dict[str, Any]:
        with ThreadPoolExecutor(max_workers=len(WORKERS)) as pool:
            workers = list(pool.map(self._probe, WORKERS))
        return {'workers': workers, 'observed_at': now()}

    def _record(self, record: dict[str, Any]) -> None:
        descriptor = os.open(self.journal, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(descriptor, 'a') as stream:
            stream.write(json.dumps(record, ensure_ascii=False) + '\n')
            stream.flush()
            os.fsync(stream.fileno())
        if record.get('event') == 'finished':
            from .observation import ObservationJournal, emit_event
            emit_event(ObservationJournal(os.environ.get('CITUS_OBSERVATION_LOG')),
                       source='worker-control', event_type='worker_' + str(record['action']),
                       message=f"{record['service']}: {record['action']} — {record['status']}.",
                       operation_id=str(record['operation_id']),
                       metadata={'worker': record['service'], 'status': record['status']})

    def perform(self, service: str, action: str) -> dict[str, Any]:
        if service not in WORKERS or action not in {'start', 'stop'}:
            raise ControlError('unknown_worker_action', 'Узел или действие не поддерживается.', 404)
        self.journal.parent.mkdir(parents=True, exist_ok=True)
        with self.journal.with_suffix('.lock').open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ControlError('control_busy', 'Другая команда управления ещё выполняется.', 409) from exc
            started = time.monotonic()
            result: dict[str, Any] = {'operation_id': str(uuid4()), 'service': service,
                                      'action': action, 'started_at': now()}
            self._record({**result, 'event': 'started'})
            try:
                before = self._container(service)
                if before is None:
                    raise ControlError('worker_missing', 'Контейнер отсутствует. Возврат возможен только для прежнего контейнера и диска.', 409)
                if before['state'] not in {'running', 'exited', 'created'}:
                    raise ControlError('worker_transition', 'Узел меняет состояние. Обновите состояние перед повтором.', 409)
                running = action == 'start'
                if before['running'] == running:
                    result['status'] = 'unchanged'
                else:
                    if running:
                        self._run('start', before['id'], timeout=30)
                    else:
                        self._run('kill', '--signal', 'SIGKILL', before['id'], timeout=30)
                    after = self._container(service)
                    if after is None or after['id'] != before['id'] or after['running'] != running:
                        raise ControlError('state_unconfirmed', 'Итог команды не подтверждён. Обновите состояние узла.')
                    result['status'] = 'completed'
                result.update(container_id=before['id'], volume=f'{PROJECT}-{service}-data',
                              message='Контейнер запущен; готовность SQL проверяется отдельно.' if running
                              else 'Контейнер остановлен внезапно; постоянный диск сохранён.')
                return result
            except ControlError as exc:
                result.update(status='error', error=exc.code, message=exc.message)
                raise
            finally:
                result.update(finished_at=now(), duration_ms=round((time.monotonic() - started) * 1000, 1))
                self._record({**result, 'event': 'finished'})
