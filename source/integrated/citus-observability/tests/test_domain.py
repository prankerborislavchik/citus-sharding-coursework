"""Unit contracts run offline; persistence checks use an explicitly supplied test DB."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from unittest.mock import patch, Mock
from uuid import uuid4
import os
import subprocess
import psycopg
from psycopg import sql
from observer import domain
from observer.collector import Collector
from observer.config import Settings
from observer.store import Store

NOW = datetime(2026,10,23,12,tzinfo=timezone.utc)


def receipt(**changes):
    return {'request_id':uuid4(), 'store_id':1, 'status':'queued', 'accepted_at':NOW,
            'expires_at':NOW+timedelta(minutes=2), 'first_attempt_at':None, 'decided_at':None,
            'resolved_at':None, 'updated_at':NOW, 'attempts':0, 'order_id':None,
            'reason_code':None, **changes}


def operation():
    return {'id':uuid4(),'action':'add','node':'worker-3','created_at':NOW,
            'events':[{'time':(NOW+timedelta(seconds=1)).isoformat(),'message':'Узел подключён.'}]}


class DomainTests(TestCase):
    def test_pending_is_measured_and_empty_queue_has_no_invented_age(self):
        rows=[receipt(),receipt(status='reconciling'),receipt(status='completed')]
        self.assertEqual(domain.queue_metrics(rows,NOW+timedelta(seconds=9)),(2,9))
        self.assertEqual(domain.queue_metrics([],NOW),(0,None))

    def test_node_event_identity_survives_restart_and_additional_progress(self):
        row=operation()
        first=domain.operation_events([row]);again=domain.operation_events([row])
        self.assertEqual(first,again)
        self.assertEqual(first[1]['occurred_at'],NOW+timedelta(seconds=1))
        row['events'].append({'time':(NOW+timedelta(seconds=3)).isoformat(),'message':'Итоговое размещение сохранено.'})
        later=domain.operation_events([row])
        self.assertEqual(later[:2],first)
        self.assertNotIn(later[2]['event_id'],{event['event_id'] for event in first})
        self.assertEqual(later[1]['operation_id'],str(row['id']))

    def test_source_bound_is_explicit_instead_of_truncating(self):
        conn=Mock()
        conn.execute.return_value.fetchall.return_value=[{}]*50001
        with self.assertRaises(ValueError):domain.queue_snapshot(conn)
        with self.assertRaises(ValueError):domain.operation_snapshot(conn)

    def test_unavailable_source_does_not_write_zero_queue_or_erase_history(self):
        class History:
            def __init__(self,settings):self.settings=settings;self.samples=[]
            @contextmanager
            def connect(self):yield self
            def execute(self,query,parameters=()):
                if query.startswith('INSERT INTO observation.samples'):self.samples.append(parameters)
                if 'DELETE' in query or 'TRUNCATE' in query:raise AssertionError('History must be retained')
                return self
            def fetchall(self):return []
        with TemporaryDirectory() as temporary:
            history=History(Settings(dsn='unused',spool_path=Path(temporary)/'missing'))
            with patch('observer.collector.private_values',return_value={'POSTGRES_PASSWORD':'secret'}), \
                 patch('observer.collector.psycopg.connect',side_effect=psycopg.OperationalError('secret')), \
                 patch('observer.collector._command',side_effect=OSError()), \
                 patch('observer.collector.httpx.Client') as client:
                client.return_value.__enter__.return_value.get.return_value.status_code=503
                with self.assertLogs('observer.collector',level='WARNING') as logs:
                    result=Collector(history).once()
            self.assertTrue(result['persisted'])
            self.assertFalse(result['queue_available'])
            metrics={(row[1],row[2]):row[3] for row in history.samples}
            self.assertIsNone(metrics[('queue','pending')])
            self.assertIsNone(metrics[('queue','oldest_pending_seconds')])
            self.assertEqual(metrics[('queue','source_up')],0)
            self.assertNotIn('secret','\n'.join(logs.output))


@skipUnless(os.environ.get('OBS_TEST_DSN'),'Set OBS_TEST_DSN to run real isolated-history checks')
class DomainPersistenceTests(TestCase):
    def setUp(self):
        self.admin=os.environ['OBS_TEST_DSN'];self.name='bridge_test_'+uuid4().hex
        with psycopg.connect(self.admin,autocommit=True) as conn:
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        self.settings=Settings(dsn=psycopg.conninfo.make_conninfo(self.admin,dbname=self.name),collector_enabled=False)
        self.store=Store(self.settings);self.store.initialize()

    def tearDown(self):
        with psycopg.connect(self.admin,autocommit=True) as conn:
            conn.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(self.name)))

    def test_replay_after_restart_deduplicates_and_late_result_updates_receipt(self):
        row=receipt();events=domain.operation_events([operation()])
        with self.store.connect() as conn:domain.persist(conn,[row],NOW,events)
        restarted=Store(self.settings)
        with restarted.connect() as conn:domain.persist(conn,[row],NOW,events)
        resolved={**row,'status':'completed','order_id':row['request_id'],'attempts':1,
                  'first_attempt_at':NOW+timedelta(seconds=1),'decided_at':NOW+timedelta(seconds=2),
                  'resolved_at':NOW+timedelta(seconds=3),'updated_at':NOW+timedelta(seconds=3)}
        # No source data while unavailable; preserved queue survives. Recovery
        # replays the durable source, including an outcome finalized while down.
        with restarted.connect() as conn:domain.persist(conn,None,None,[])
        with restarted.connect() as conn:domain.persist(conn,[resolved],NOW+timedelta(seconds=4),events)
        # A concurrent older collector must not regress a completed receipt.
        with restarted.connect() as conn:domain.persist(conn,[row],NOW,events)
        with restarted.connect() as conn:
            rows=conn.execute('SELECT * FROM observation.queue_requests').fetchall()
            event_count=conn.execute('SELECT count(*) AS n FROM observation.events').fetchone()['n']
        self.assertEqual(len(rows),1);self.assertEqual(rows[0]['status'],'completed')
        self.assertEqual(rows[0]['resolved_at'],resolved['resolved_at'])
        self.assertEqual(event_count,len(events))

    def test_history_write_rollback_is_replayed_without_lost_events(self):
        row=receipt();events=domain.operation_events([operation()])
        with self.assertRaises(RuntimeError):
            with self.store.connect() as conn:
                domain.persist(conn,[row],NOW,events)
                raise RuntimeError('Simulated history outage before commit')
        with self.store.connect() as conn:domain.persist(conn,[row],NOW,events)
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) AS n FROM observation.queue_requests').fetchone()['n'],1)
            self.assertEqual(conn.execute('SELECT count(*) AS n FROM observation.events').fetchone()['n'],len(events))
