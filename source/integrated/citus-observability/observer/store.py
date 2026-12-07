from __future__ import annotations
from pathlib import Path
from datetime import datetime, timezone
from uuid import UUID, uuid4
import io
import json
import hashlib
import zipfile
from typing import Any
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from .config import Settings


class ExportPendingError(ValueError):
    pass


class Store:
    def __init__(self, settings: Settings):
        self.settings = settings

    def connect(self):
        return psycopg.connect(self.settings.dsn, row_factory=dict_row)

    def initialize(self) -> None:
        with self.connect() as conn:
            conn.execute(Path(__file__).with_name('schema.sql').read_text())

    def status(self) -> dict[str, Any]:
        with self.connect() as conn:
            counts = {table: conn.execute(f'SELECT count(*) AS n FROM observation.{table}').fetchone()['n'] for table in ('requests', 'samples', 'events', 'queue_requests')}
            latest = conn.execute('SELECT DISTINCT ON(target,metric) target,metric,value,unit,status,observed_at FROM observation.samples ORDER BY target,metric,observed_at DESC,id DESC').fetchall()
            last = conn.execute("SELECT max(observed_at) AS t FROM observation.samples WHERE metric='collector_up'").fetchone()['t']
        queue_sample = next((row for row in latest if row['target']=='queue' and row['metric']=='source_up'), None)
        fresh = queue_sample is not None and (datetime.now(timezone.utc)-queue_sample['observed_at']).total_seconds() <= max(20, self.settings.interval_seconds*3)
        return {'last_observed_at': last, 'counts': counts, 'latest': latest,
                'queue_available': bool(queue_sample is not None and fresh and queue_sample['value']==1),
                'grafana_url': self.settings.grafana_url, 'shop_url': self.settings.shop_url}

    def intervals(self) -> list[dict[str, Any]]:
        with self.connect() as conn:
            return [self.interval_links(row) for row in conn.execute('SELECT id,name,start_at,end_at,created_at FROM observation.intervals ORDER BY created_at DESC').fetchall()]

    def interval_links(self, row: dict[str, Any]) -> dict[str, Any]:
        row['grafana_url'] = f"{self.settings.grafana_url}/d/citus-observation?from={int(row['start_at'].timestamp()*1000)}&to={int(row['end_at'].timestamp()*1000)}"
        return row

    def save_interval(self, name: str, start: datetime, end: datetime) -> dict[str, Any]:
        with self.connect() as conn:
            row = conn.execute('INSERT INTO observation.intervals(id,name,start_at,end_at) VALUES(%s,%s,%s,%s) RETURNING id,name,start_at,end_at,created_at', (uuid4(), name, start, end)).fetchone()
        return self.interval_links(row)

    def export_interval(self, interval_id: UUID) -> bytes | None:
        with self.connect() as conn:
            saved = conn.execute('SELECT archive FROM observation.intervals WHERE id=%s', (interval_id,)).fetchone()
        if saved is None:
            return None
        if saved['archive'] is not None:
            return bytes(saved['archive'])
        # Flush already completed requests before freezing this first export.
        from .ingest import ingest_journal
        try:
            imported = ingest_journal(self)
        except (OSError, ValueError) as exc:
            raise ExportPendingError('Журнал пока не готов к экспорту. Повторите после восстановления импорта.') from exc
        if imported['pending_bytes']:
            raise ExportPendingError('В журнале ещё есть неимпортированные записи. Повторите экспорт после следующего цикла.')
        # A concurrent first export may commit after our snapshot was taken.
        # Retry once to read its already frozen archive from a fresh snapshot.
        try:
            return self._export_interval(interval_id, imported)
        except psycopg.errors.SerializationFailure:
            return self._export_interval(interval_id, imported)

    def _export_interval(self, interval_id: UUID, imported: dict[str, int]) -> bytes | None:
        with self.connect() as conn:
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            row = conn.execute('SELECT * FROM observation.intervals WHERE id=%s FOR UPDATE', (interval_id,)).fetchone()
            if row is None:
                return None
            if row['archive'] is not None:
                return bytes(row['archive'])
            data = {}
            for table, column in [('requests', 'started_at'), ('samples', 'observed_at'), ('events', 'occurred_at'), ('queue_requests', 'accepted_at')]:
                if table=='queue_requests':
                    # Include accepted receipts AND results resolved within the interval.
                    records = conn.execute('SELECT * FROM observation.queue_requests WHERE (accepted_at>=%s AND accepted_at<%s) OR (resolved_at>=%s AND resolved_at<%s) ORDER BY accepted_at,request_id LIMIT 50001', (row['start_at'],row['end_at'],row['start_at'],row['end_at'])).fetchall()
                else:
                    records = conn.execute(f'SELECT * FROM observation.{table} WHERE {column}>=%s AND {column}<%s ORDER BY {column} LIMIT 50001', (row['start_at'], row['end_at'])).fetchall()
                if len(records) > 50000:
                    raise ValueError('Слишком большой интервал: выберите более короткий отрезок. Экспорт не обрезан.')
                data[table] = records
            meta = {key: row[key] for key in ('id','name','start_at','end_at','created_at')}
            manifest = {'format_version': 1, 'journal_import_before_snapshot': imported, 'interval': meta, 'exported_at': conn.execute('SELECT now() AS t').fetchone()['t'], 'range': '[start_at, end_at)', 'request_time': 'started_at', 'queue_time': 'accepted_at OR resolved_at in interval; current source projection as last observed before export', 'counts': {key: len(records) for key, records in data.items()}, 'snapshot': 'Immutable first export of observations already ingested. Late arrivals are not added to this archive.'}
            buffer = io.BytesIO()
            with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as archive:
                archive.writestr('manifest.json', json.dumps(manifest, ensure_ascii=False, indent=2, default=str))
                for table, records in data.items():
                    archive.writestr(f'{table}.jsonl', ''.join(json.dumps(record, ensure_ascii=False, default=str)+'\n' for record in records))
                root = Path(__file__).resolve().parents[1]
                for source, destination in [('grafana/dashboards/citus-observation.json','dashboard.json'), ('metric-definitions.md','metric-definitions.md')]:
                    path = root / source
                    archive.write(path, destination)
                archive.writestr('README.txt', 'Saved observations; this archive does not replay operations. Actual browser screenshots are collected separately for the coursework report.\n')
            result = buffer.getvalue()
            conn.execute('UPDATE observation.intervals SET archive=%s,archive_sha256=%s WHERE id=%s', (result, hashlib.sha256(result).hexdigest(), interval_id))
        return result

    def annotate(self, message: str, occurred_at: datetime) -> dict[str, Any]:
        with self.connect() as conn:
            return conn.execute('INSERT INTO observation.events(event_id,occurred_at,source,event_type,message,metadata) VALUES(%s,%s,%s,%s,%s,%s) RETURNING *', (uuid4(), occurred_at, 'manual', 'manual_annotation', message, Jsonb({'provenance':'user-entered note, not automatic evidence of an operation'}))).fetchone()
