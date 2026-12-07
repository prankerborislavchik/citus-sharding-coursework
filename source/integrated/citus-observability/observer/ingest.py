from __future__ import annotations
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, NAMESPACE_URL, uuid5
import fcntl
import json
import math
import os
import stat as stat_module
from pydantic import BaseModel, AwareDatetime, ConfigDict, Field
from psycopg.types.json import Jsonb
from .store import Store


class RequestRecord(BaseModel):
    model_config = ConfigDict(extra='ignore')
    version: Literal[1]
    kind: Literal['request', 'probe']
    observation_id: UUID
    started_at: AwareDatetime
    finished_at: AwareDatetime
    duration_ms: float = Field(ge=0, allow_inf_nan=False)
    method: str = Field(max_length=16)
    route: str = Field(max_length=300)
    store_id: int | None = Field(default=None, ge=1, le=2147483647)
    status: int = Field(ge=100, le=599)
    outcome: Literal['success', 'client_error', 'server_error']
    error_code: str | None = Field(default=None, max_length=120)
    run_id: str | None = Field(default=None, max_length=64)
    completed: bool = True


class EventRecord(BaseModel):
    model_config = ConfigDict(extra='ignore')
    version: Literal[1] = 1
    kind: Literal['event'] = 'event'
    event_id: UUID
    occurred_at: AwareDatetime
    source: str = Field(max_length=120)
    event_type: str = Field(max_length=120)
    message: str = Field(max_length=1000)
    operation_id: str | None = Field(default=None, max_length=120)
    metadata: dict[str, Any] = Field(default_factory=dict)


def _reject_constant(value: str) -> Any:
    raise ValueError('JSON must not contain non-finite numeric constants')


def _validate_json_values(raw: Any) -> None:
    # PostgreSQL text/JSONB reject NUL, lone surrogates and non-finite numbers.
    # Reject them before executing SQL, so a malformed line cannot abort a batch.
    pending = [raw]
    while pending:
        value = pending.pop()
        if isinstance(value, str):
            if '\0' in value:
                raise ValueError('NUL is not valid observation text')
            value.encode('utf-8')
        elif isinstance(value, float) and not math.isfinite(value):
            raise ValueError('Observation numbers must be finite')
        elif isinstance(value, dict):
            pending.extend(value.keys())
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)


def ingest_journal(store: Store) -> dict[str, int]:
    path = store.settings.spool_path
    if not path.exists():
        return {'read': 0, 'invalid': 0, 'pending_bytes': 0}
    count = invalid = 0
    key = str(path.resolve())
    with store.connect() as conn:
        # Serialize importers in the database BEFORE touching the API spool lock.
        # Slow/unavailable history storage must not block the shop's local writer.
        conn.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (key,))
        previous = conn.execute('SELECT inode,position FROM observation.cursors WHERE path=%s', (key,)).fetchone()
        batch: list[tuple[int, bytes]] = []
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat_module.S_ISREG(info.st_mode):
                raise ValueError('Observation spool must be a regular file')
            # Only the bounded in-memory snapshot holds this lock. There is no SQL
            # inside it, and the writer cannot expose a rolled-back partial line.
            fcntl.flock(stream.fileno(), fcntl.LOCK_SH)
            info = os.fstat(stream.fileno())
            position = previous['position'] if previous and previous['inode'] == info.st_ino and previous['position'] <= info.st_size else 0
            stream.seek(position)
            initial = position
            while position - initial < 4 * 1024 * 1024:
                line = stream.readline(262145)
                if not line or not line.endswith(b'\n'):
                    if len(line) > 262144:
                        raise ValueError('Journal line exceeds 256 KiB; fix journal before continuing')
                    break
                batch.append((position, line))
                position = stream.tell()
        # File lock and descriptor are released before validation and every INSERT.
        for offset, line in batch:
            try:
                raw = json.loads(line, parse_constant=_reject_constant)
                _validate_json_values(raw)
                if raw.get('kind') == 'event':
                    event = EventRecord.model_validate(raw)
                    conn.execute('INSERT INTO observation.events(event_id,occurred_at,source,event_type,message,operation_id,metadata) VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING', (event.event_id,event.occurred_at,event.source,event.event_type,event.message,event.operation_id,Jsonb(event.metadata)))
                else:
                    req = RequestRecord.model_validate(raw)
                    # Store only the explicitly allowed contract, never arbitrary raw payloads.
                    safe = req.model_dump(mode='json')
                    conn.execute('INSERT INTO observation.requests(observation_id,started_at,finished_at,duration_ms,method,route,store_id,status,outcome,error_code,run_id,kind,raw) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(observation_id) DO NOTHING', (req.observation_id,req.started_at,req.finished_at,req.duration_ms,req.method,req.route,req.store_id,req.status,req.outcome,req.error_code,req.run_id,req.kind,Jsonb(safe)))
                count += 1
            except (ValueError, TypeError, AttributeError, RecursionError):
                invalid += 1
                event_id = uuid5(NAMESPACE_URL, f'{key}:{info.st_ino}:{offset}')
                conn.execute('INSERT INTO observation.events(event_id,occurred_at,source,event_type,message,metadata) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING', (event_id,datetime.now(timezone.utc),'collector','invalid_journal_record','Некорректная строка журнала пропущена; содержимое не записано.',Jsonb({'offset': offset})))
        conn.execute('INSERT INTO observation.cursors(path,inode,position) VALUES(%s,%s,%s) ON CONFLICT(path) DO UPDATE SET inode=excluded.inode,position=excluded.position,updated_at=now()', (key,info.st_ino,position))
    # Pending bytes describe the snapshotted file; newly appended bytes are read next cycle.
    return {'read': count, 'invalid': invalid, 'pending_bytes': max(0,info.st_size-position)}
