"""Replay durable coordinator facts into independent history, without shop writes.

The small teaching lab is scanned completely (bounded, never silently truncated).
No high-watermark can miss a receipt updated late or an operation resumed after
an observer restart. PostgreSQL keys make replay safe after history outages.
"""
from __future__ import annotations
from datetime import datetime
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from psycopg.types.json import Jsonb

LIMIT = 50000
PENDING = frozenset({'queued', 'retrying', 'reconciling'})
QUEUE_COLUMNS = ('request_id', 'store_id', 'status', 'accepted_at', 'expires_at',
                 'first_attempt_at', 'decided_at', 'resolved_at', 'updated_at',
                 'attempts', 'order_id', 'reason_code')


def queue_snapshot(conn) -> tuple[list[dict[str, Any]], datetime]:
    """Local coordinator tables only: a stopped worker cannot block this read."""
    # One statement gives timestamps and receipts from one database snapshot.
    rows = conn.execute('SELECT '+','.join(QUEUE_COLUMNS)+',statement_timestamp() AS observed_at '
                        'FROM shop_queue.requests ORDER BY accepted_at,request_id LIMIT 50001').fetchall()
    if len(rows) > LIMIT:
        raise ValueError('Queue source exceeds supported observation bound')
    observed_at = rows[0]['observed_at'] if rows else conn.execute('SELECT clock_timestamp() AS t').fetchone()['t']
    return [{key: row[key] for key in QUEUE_COLUMNS} for row in rows], observed_at


def operation_snapshot(conn) -> list[dict[str, Any]]:
    rows = conn.execute('SELECT id,action,node,created_at,events FROM control.cluster_operations '
                        'ORDER BY created_at,id LIMIT 50001').fetchall()
    if len(rows) > LIMIT:
        raise ValueError('Operation source exceeds supported observation bound')
    return rows


def queue_metrics(rows: list[dict[str, Any]], observed_at: datetime) -> tuple[int, float | None]:
    pending = [row for row in rows if row['status'] in PENDING]
    oldest = max(0.0, (observed_at-min(row['accepted_at'] for row in pending)).total_seconds()) if pending else None
    return len(pending), oldest


def operation_events(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    result = []
    for row in rows:
        operation_id = str(row['id'])
        entries = [{'time': row['created_at'], 'message': 'Заявка на операцию принята координатором.'}, *row['events']]
        for index, entry in enumerate(entries):
            occurred = entry['time']
            if isinstance(occurred, str):
                occurred = datetime.fromisoformat(occurred)
            if occurred.tzinfo is None:
                raise ValueError('Control event must have an aware timestamp')
            result.append({'event_id': uuid5(NAMESPACE_URL, f'citus-control:{operation_id}:{index}'),
                           'occurred_at': occurred, 'source': 'node-control',
                           'event_type': 'operation_accepted' if index==0 else 'operation_progress',
                           'message': entry['message'], 'operation_id': operation_id,
                           'metadata': {'action': row['action'], 'target': row['node'], 'event_index': index}})
    return result


def persist(conn, rows: list[dict[str, Any]] | None, observed_at: datetime | None,
            events: list[dict[str, Any]]) -> None:
    """Caller commits the whole history batch. Unavailable source never deletes."""
    if rows is not None:
        columns = (*QUEUE_COLUMNS, 'last_observed_at')
        assignments = ','.join(f'{key}=excluded.{key}' for key in columns if key!='request_id')
        for row in rows:
            conn.execute('INSERT INTO observation.queue_requests('+','.join(columns)+') VALUES('
                         + ','.join(['%s']*len(columns))+') ON CONFLICT(request_id) DO UPDATE SET '+assignments
                         + ' WHERE excluded.updated_at>=observation.queue_requests.updated_at',
                         tuple(row[key] for key in QUEUE_COLUMNS)+(observed_at,))
    for event in events:
        conn.execute('INSERT INTO observation.events(event_id,occurred_at,source,event_type,message,operation_id,metadata) '
                     'VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING',
                     (event['event_id'],event['occurred_at'],event['source'],event['event_type'],
                      event['message'],event['operation_id'],Jsonb(event['metadata'])))
