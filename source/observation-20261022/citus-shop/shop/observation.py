"""Small local observation spool, independent of the shop/history databases."""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import math
import fcntl
import json
import logging
import os
from pathlib import Path
import re
import stat
from time import perf_counter
from typing import Any
from uuid import UUID, uuid4

from fastapi import FastAPI
from starlette.routing import Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

logger = logging.getLogger(__name__)
_LABEL = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z')
_EVENT_LABEL = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z')


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='microseconds')


class ObservationJournal:
    """Append one bounded record per write; failures never fail a shop request."""

    def __init__(self, path: str | Path | None = None):
        self.path = Path(path) if path else None

    def append(self, record: dict[str, Any]) -> bool:
        if self.path is None:
            return False
        try:
            payload = (json.dumps(record, ensure_ascii=False, separators=(',', ':'), allow_nan=False) + '\n').encode('utf-8')
            if len(payload) > 16384:
                raise ValueError('Observation exceeds record size limit')
            fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise ValueError('Observation journal is not a regular file')
                os.fchmod(fd, 0o600)
                fcntl.flock(fd, fcntl.LOCK_EX)
                initial_size = os.lseek(fd, 0, os.SEEK_END)
                try:
                    if os.write(fd, payload) != len(payload):
                        raise OSError('Incomplete observation write')
                except OSError:
                    # Other cooperating writers hold this same advisory lock.
                    os.ftruncate(fd, initial_size)
                    raise
            finally:
                os.close(fd)
            return True
        except (OSError, TypeError, ValueError):
            # Deliberately omit exception details, paths and record contents.
            logger.error('Observation journal append failed; request processing continues')
            return False


def emit_event(journal: ObservationJournal, *, source: str, event_type: str, message: str,
               operation_id: str | None = None, metadata: Mapping[str, object] | None = None) -> str | None:
    """Publish a real control action; returns its UUID on persistence, else None.

    Callers supply non-sensitive domain facts, never request bodies, credentials,
    command output or exception messages. Invalid/oversized values are rejected.
    """
    def safe_text(value: object, limit: int) -> bool:
        return isinstance(value, str) and len(value) <= limit and all(char.isprintable() for char in value)

    def scalar(value: object) -> bool:
        return value is None or isinstance(value, bool) or (
            isinstance(value, int) and -(2 ** 63) <= value < 2 ** 63
        ) or (isinstance(value, float) and math.isfinite(value)) or safe_text(value, 256)

    valid = isinstance(source, str) and _EVENT_LABEL.fullmatch(source) is not None
    valid = valid and isinstance(event_type, str) and _EVENT_LABEL.fullmatch(event_type) is not None
    valid = valid and safe_text(message, 512)
    valid = valid and (operation_id is None or isinstance(operation_id, str) and _LABEL.fullmatch(operation_id) is not None)
    valid = valid and (metadata is None or len(metadata) <= 16 and all(
        isinstance(key, str) and _EVENT_LABEL.fullmatch(key) and scalar(value)
        for key, value in metadata.items()
    ))
    if not valid:
        logger.error('Observation event rejected: invalid or oversized fields')
        return None
    event_id = str(uuid4())
    record: dict[str, Any] = {
        'version': 1, 'kind': 'event', 'event_id': event_id, 'occurred_at': _utc_now(),
        'source': source, 'event_type': event_type, 'message': message,
    }
    if operation_id is not None:
        record['operation_id'] = operation_id
    if metadata is not None:
        record['metadata'] = dict(metadata)
    return event_id if journal.append(record) else None


class ObservationMiddleware:
    def __init__(self, app: ASGIApp, journal: ObservationJournal):
        self.app = app
        self.journal = journal

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get('path', '')
        if scope['type'] != 'http' or not path.startswith('/api/'):
            await self.app(scope, receive, send)
            return
        observation_id = str(uuid4())
        started_at = _utc_now()
        started = perf_counter()
        status = 500
        completed = False
        written = False
        run_id = None
        for key, value in scope.get('headers', []):
            if key.lower() == b'x-observation-run':
                candidate = value.decode('ascii', errors='replace')
                if _LABEL.fullmatch(candidate):
                    run_id = candidate
                break

        def finish() -> None:
            nonlocal written
            if written:
                return
            written = True
            route = getattr(scope.get('route'), 'path', None)
            if route is None:
                # Plain Starlette routes (OpenAPI/docs) do not set scope['route'].
                for candidate_route in getattr(scope.get('router'), 'routes', []):
                    if candidate_route.matches(scope)[0] != Match.NONE:
                        route = getattr(candidate_route, 'path', None)
                        break
            if not isinstance(route, str) or not route.startswith('/api/'):
                route = '__unmatched__'
            record: dict[str, Any] = {
                'version': 1,
                'kind': 'probe' if path == '/api/health' else 'request',
                'observation_id': observation_id,
                'started_at': started_at,
                'finished_at': _utc_now(),
                'duration_ms': round((perf_counter() - started) * 1000, 3),
                'method': scope['method'] if re.fullmatch(r'[A-Z]{1,16}', scope['method']) else 'OTHER',
                'route': route,
                'status': status,
                'completed': completed,
                'outcome': 'server_error' if not completed or status >= 500 else 'client_error' if status >= 400 else 'success',
            }
            parameters = scope.get('path_params', {})
            safe_parameters = all(
                re.fullmatch(r'[0-9]{1,19}', str(value)) or isinstance(value, UUID)
                or re.fullmatch(r'[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}', str(value))
                for value in parameters.values()
            )
            if route != '__unmatched__' and safe_parameters and len(path) <= 512:
                record['path'] = path
            sid = str(parameters.get('sid', ''))
            if sid.isascii() and sid.isdecimal() and len(sid) <= 10 and 1 <= int(sid) <= 2147483647:
                record['store_id'] = int(sid)
            if not completed:
                record['error_code'] = 'response_incomplete'
            elif status >= 400:
                code = scope.get('observation_error_code')
                record['error_code'] = code if isinstance(code, str) and _LABEL.fullmatch(code) else f'http_{status}'
            if run_id is not None:
                record['run_id'] = run_id
            self.journal.append(record)

        async def observed_send(message: Message) -> None:
            nonlocal status, completed
            if message['type'] == 'http.response.start':
                status = message['status']
                message = dict(message)
                message['headers'] = [
                    (key, value) for key, value in message.get('headers', [])
                    if key.lower() != b'x-observation-id'
                ] + [(b'x-observation-id', observation_id.encode('ascii'))]
            await send(message)
            if message['type'] == 'http.response.body' and not message.get('more_body', False):
                completed = True
                finish()

        try:
            await self.app(scope, receive, observed_send)
        finally:
            finish()


class ObservedFastAPI(FastAPI):
    """Observe outside the framework's error handler, including unexpected 500s."""

    def build_middleware_stack(self) -> ASGIApp:
        return ObservationMiddleware(super().build_middleware_stack(), self.state.observation_journal)
