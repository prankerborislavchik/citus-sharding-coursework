"""Bounded independent probes; unknown resources remain NULL in history."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import math
import re
import subprocess
import threading
from time import monotonic
from typing import Any
from uuid import uuid4

import httpx
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import domain
from .config import private_values
from .ingest import ingest_journal
from .store import Store

logger = logging.getLogger(__name__)
_NODE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z')
_TOPOLOGY = '''
SELECT n.nodeid,n.nodename,n.nodeport,n.groupid,n.isactive,n.noderole,
 count(p.placementid) FILTER (WHERE d.partmethod <> 'n' AND left(ns.nspname,3) <> 'pg_'
   AND ns.nspname <> 'information_schema') AS distributed_placements,
 count(p.placementid) FILTER (WHERE d.partmethod = 'n' AND left(ns.nspname,3) <> 'pg_'
   AND ns.nspname <> 'information_schema') AS reference_placements
FROM pg_dist_node n
LEFT JOIN pg_dist_placement p ON p.groupid=n.groupid
LEFT JOIN pg_dist_shard s USING(shardid)
LEFT JOIN pg_dist_partition d ON d.logicalrelid=s.logicalrelid
LEFT JOIN pg_class c ON c.oid=s.logicalrelid
LEFT JOIN pg_namespace ns ON ns.oid=c.relnamespace
GROUP BY n.nodeid,n.nodename,n.nodeport,n.groupid,n.isactive,n.noderole ORDER BY n.nodeid
'''


def _command(arguments: list[str], timeout: float = 4) -> str:
    result = subprocess.run(arguments, capture_output=True, text=True, timeout=timeout, check=True)
    return result.stdout


def _memory_bytes(text: str) -> float | None:
    match = re.fullmatch(r'\s*([0-9]+(?:\.[0-9]+)?)\s*(B|kB|KB|MB|GB|TB|KiB|MiB|GiB|TiB)\s*', text.split('/')[0])
    if match is None:
        return None
    powers = {'B': 1, 'kB': 1000, 'KB': 1000, 'MB': 1000**2, 'GB': 1000**3, 'TB': 1000**4,
              'KiB': 1024, 'MiB': 1024**2, 'GiB': 1024**3, 'TiB': 1024**4}
    result = float(match[1]) * powers[match[2]]
    return float(round(result)) if math.isfinite(result) else None


class Collector:
    def __init__(self, store: Store):
        self.store = store
        self.settings = store.settings

    def once(self) -> dict[str, Any]:
        cycle_id = uuid4()
        samples: list[dict[str, Any]] = []
        events: list[dict[str, Any]] = []

        def sample(target: str, metric: str, value: float | int | None, unit: str,
                   status: str, **details: Any) -> None:
            samples.append({'observed_at': datetime.now(timezone.utc), 'target': target, 'metric': metric,
                            'value': value, 'unit': unit, 'status': status, 'details': details, 'cycle_id': cycle_id})

        try:
            with self.store.connect() as conn:
                rows = conn.execute('SELECT DISTINCT ON(target,metric) target,metric,value,status,details FROM observation.samples ORDER BY target,metric,observed_at DESC,id DESC').fetchall()
            previous = {(row['target'], row['metric']): row for row in rows}
        except (psycopg.Error, OSError):
            logger.error('Observation history read failed; independent probes continue')
            previous = {}

        targets = {'coordinator', 'worker-1', 'worker-2'}
        targets.update(target for target, metric in previous if metric == 'sql_up' and _NODE.fullmatch(target))
        containers: dict[str, dict[str, str]] = {}
        inventory_ok = False
        try:
            inventory = _command(['docker', 'ps', '-a', '--filter', f'label=com.docker.compose.project={self.settings.citus_project}',
                                  '--format', '{{.Names}}\t{{.Label "com.docker.compose.service"}}\t{{.State}}'])
            for line in inventory.splitlines():
                name, service, state = line.split('\t')
                if _NODE.fullmatch(name) and _NODE.fullmatch(service):
                    containers[service] = {'name': name, 'state': state}
                    targets.add(service)
            inventory_ok = True
        except (OSError, subprocess.SubprocessError, ValueError):
            logger.warning('Container inventory unavailable; node resource values remain unknown')

        try:
            with httpx.Client(timeout=httpx.Timeout(2), follow_redirects=False, trust_env=False) as client:
                response = client.get(self.settings.shop_url.rstrip('/') + '/api/health')
            up = int(response.status_code == 200)
            sample('shop', 'http_up', up, 'bool', 'ok' if up else 'failed', source='http-health', http_status=response.status_code)
        except (httpx.HTTPError, ValueError):
            sample('shop', 'http_up', 0, 'bool', 'failed', source='http-health', reason='request_failed')

        queue_rows: list[dict[str, Any]] | None = None
        queue_at: datetime | None = None
        control_events: list[dict[str, Any]] = []
        queue_available = control_available = False
        topology: dict[str, dict[str, Any]] = {}
        try:
            password = private_values(self.settings.pilot_env)['POSTGRES_PASSWORD']
        except (OSError, KeyError, ValueError):
            sample('coordinator', 'sql_up', None, 'bool', 'unknown', source='tcp-select-1', reason='credentials_unavailable')
        else:
            try:
                with psycopg.connect(host='127.0.0.1', port=self.settings.citus_port, dbname='citus_pilot', user='postgres',
                                     password=password, connect_timeout=2, row_factory=dict_row,
                                     options='-c statement_timeout=2000 -c default_transaction_read_only=on') as conn:
                    conn.execute('SELECT 1').fetchone()
                    sample('coordinator', 'sql_up', 1, 'bool', 'ok', source='tcp-select-1')
                    # Savepoints isolate independent local sources from topology failures.
                    try:
                        with conn.transaction():
                            queue_rows, queue_at = domain.queue_snapshot(conn)
                        queue_available = True
                    except (psycopg.Error, ValueError):
                        logger.warning('Queue source unavailable; no queue values are invented')
                    try:
                        with conn.transaction():
                            control_events = domain.operation_events(domain.operation_snapshot(conn))
                        control_available = True
                    except (psycopg.Error, ValueError, KeyError, TypeError):
                        logger.warning('Control operation source unavailable; previous history retained')
                    try:
                        rows = conn.execute(_TOPOLOGY).fetchall()
                        for row in rows:
                            target = 'coordinator' if row['groupid'] == 0 else row['nodename']
                            if not _NODE.fullmatch(target):
                                target = f"node-{row['nodeid']}"
                            topology[target] = row
                            targets.add(target)
                    except psycopg.Error:
                        logger.warning('Coordinator topology unavailable; placement values remain unknown')
            except psycopg.Error:
                sample('coordinator', 'sql_up', 0, 'bool', 'failed', source='tcp-select-1', reason='connection_or_query_failed')

        sample('queue', 'source_up', int(queue_available), 'bool', 'ok' if queue_available else 'failed', source='coordinator-local-queue')
        sample('node-control', 'source_up', int(control_available), 'bool', 'ok' if control_available else 'failed', source='coordinator-local-control')
        pending, oldest = domain.queue_metrics(queue_rows, queue_at) if queue_rows is not None and queue_at is not None else (None, None)
        sample('queue', 'pending', pending, 'requests', 'ok' if queue_available else 'unknown', source='coordinator-local-queue')
        sample('queue', 'oldest_pending_seconds', oldest, 'seconds', 'ok' if oldest is not None else 'unknown', source='coordinator-local-queue')

        for target in sorted(targets - {'coordinator'}):
            container = containers.get(target)
            if container is None:
                sample(target, 'sql_up', None, 'bool', 'unknown', source='container-local-select-1',
                       reason='container_missing' if inventory_ok else 'inventory_unavailable')
                continue
            try:
                result = _command(['docker', 'exec', '-e', 'PGCONNECT_TIMEOUT=2', container['name'],
                                   'psql', '-h', '127.0.0.1', '-U', 'postgres', '-d', 'citus_pilot',
                                   '-v', 'ON_ERROR_STOP=1', '-Atqc', 'SELECT 1'])
                up = int(result.strip() == '1')
                sample(target, 'sql_up', up, 'bool', 'ok' if up else 'failed', source='container-local-select-1')
            except (OSError, subprocess.SubprocessError):
                sample(target, 'sql_up', 0, 'bool', 'failed', source='container-local-select-1', reason='query_failed')

        stats: dict[str, dict[str, str]] = {}
        running = [container['name'] for container in containers.values() if container['state'] == 'running']
        if running:
            try:
                raw_stats = _command(['docker', 'stats', '--no-stream', '--format', '{{json .}}', *running], timeout=5)
                for line in raw_stats.splitlines():
                    record = json.loads(line)
                    stats[record['Name']] = {'cpu': record['CPUPerc'], 'memory': record['MemUsage']}
            except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
                stats = {}
                logger.warning('Container resource readings unavailable; values remain unknown')
        for target in sorted(targets):
            container = containers.get(target)
            data = stats.get(container['name']) if container and container['state'] == 'running' else None
            cpu = memory = None
            if data:
                try:
                    cpu = float(data['cpu'].rstrip('%'))
                    if not math.isfinite(cpu) or cpu < 0:
                        cpu = None
                    memory = _memory_bytes(data['memory'])
                except ValueError:
                    pass
            details = {'source': 'docker-stats', 'container_state': container['state'] if container else 'unknown'}
            if data:
                details.update({'cpu_text': data['cpu'], 'memory_text': data['memory']})
            sample(target, 'cpu_percent', cpu, 'percent', 'ok' if cpu is not None else 'unknown', **details)
            sample(target, 'memory_bytes', memory, 'bytes', 'ok' if memory is not None else 'unknown', **details)
            for metric in ('distributed_placements', 'reference_placements'):
                topology_row = topology.get(target)
                value = topology_row[metric] if topology_row is not None else None
                registry = {key: topology_row[key] for key in ('nodeid', 'nodename', 'nodeport', 'groupid', 'isactive', 'noderole')} if topology_row else {}
                sample(target, metric, value, 'placements', 'ok' if value is not None else 'unknown',
                       source='coordinator-citus-catalog', namespaces='non-system', **registry)

        ingest_ok = False
        try:
            ingest = ingest_journal(self.store)
            ingest_ok = ingest['invalid'] == 0
            sample('observer', 'ingest_up', int(ingest_ok), 'bool', 'ok' if ingest_ok else 'failed', source='local-jsonl')
            sample('observer', 'ingest_pending_bytes', ingest['pending_bytes'], 'bytes', 'ok', source='local-jsonl')
        except (psycopg.Error, OSError, ValueError):
            logger.error('Observation journal import failed; collection continues')
            sample('observer', 'ingest_up', 0, 'bool', 'failed', source='local-jsonl', reason='import_failed')
            sample('observer', 'ingest_pending_bytes', None, 'bytes', 'unknown', source='local-jsonl')

        sample('observer', 'collector_up', 1, 'bool', 'ok', source='collector-cycle')
        for row in samples:
            metric = row['metric']
            before = previous.get((row['target'], metric))
            if before is None or metric not in ('sql_up', 'http_up', 'distributed_placements', 'reference_placements'):
                continue
            changed = (before['value'], before['status']) != (row['value'], row['status'])
            if metric.endswith('_placements') and before['details'] != row['details']:
                changed = True
            if changed:
                events.append({'event_id': uuid4(), 'occurred_at': row['observed_at'], 'source': 'collector',
                               'event_type': 'topology_changed' if metric.endswith('_placements') else 'node_probe_changed',
                               'message': f"Наблюдение {row['target']}: изменился {metric}; причина не установлена.",
                               'metadata': {'target': row['target'], 'metric': metric, 'previous': before['value'], 'current': row['value'],
                                            'previous_status': before['status'], 'status': row['status']}})
        persisted = False
        try:
            with self.store.connect() as conn:
                domain.persist(conn, queue_rows if queue_available else None, queue_at, control_events)
                for row in samples:
                    conn.execute('INSERT INTO observation.samples(observed_at,target,metric,value,unit,status,details,cycle_id) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)',
                                 (row['observed_at'], row['target'], row['metric'], row['value'], row['unit'], row['status'], Jsonb(row['details']), cycle_id))
                for event in events:
                    conn.execute('INSERT INTO observation.events(event_id,occurred_at,source,event_type,message,metadata) VALUES(%s,%s,%s,%s,%s,%s)',
                                 (event['event_id'], event['occurred_at'], event['source'], event['event_type'], event['message'], Jsonb(event['metadata'])))
            persisted = True
        except (psycopg.Error, OSError):
            logger.error('Observation history write failed; next cycle will retry')
        return {'cycle_id': str(cycle_id), 'samples': len(samples), 'events': len(events)+len(control_events), 'queue_available': queue_available, 'persisted': persisted, 'ingest_ok': ingest_ok}

    def run(self, stop: threading.Event) -> None:
        if not self.settings.collector_enabled:
            return
        while not stop.is_set():
            start = monotonic()
            try:
                self.once()
            except Exception:
                logger.error('Observation cycle failed; next cycle will retry')
            stop.wait(max(0, self.settings.interval_seconds - (monotonic() - start)))
