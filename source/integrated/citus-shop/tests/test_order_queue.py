"""Real coordinator/worker tests; deliberately restricted to the Integrated lab clone port.

Run with the web background worker stopped. Tests remove only their UUIDs and
restore the one catalog value temporarily changed by the snapshot test.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
import os
import threading
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import psycopg
from psycopg.conninfo import make_conninfo, conninfo_to_dict

from shop.db import Database, ROOT
from shop import order_queue as queue, queue_api, service


def isolated_database():
    explicit = os.environ.get('CITUS_QUEUE_TEST_DSN')
    if explicit:
        options = conninfo_to_dict(explicit)
    else:
        path = ROOT / '.env'
        if not path.is_file() or path.stat().st_mode & 0o077:
            raise RuntimeError('Integrated lab .env with mode 0600 is required')
        values = dict(line.split('=',1) for line in path.read_text().splitlines() if line and not line.startswith('#') and '=' in line)
        options = {'host':'127.0.0.1','port':values.get('POSTGRES_PORT',''),
                   'user':'postgres','dbname':'citus_pilot','password':values['POSTGRES_PASSWORD']}
    if options.get('port')!='61432' or options.get('host') not in ('127.0.0.1','localhost'):
        raise RuntimeError('Queue integration tests require the isolated localhost:61432 clone')
    options['options'] = '-c timezone=UTC -c statement_timeout=7000 -c lock_timeout=1500'
    options['application_name'] = 'coursework-a4-queue-tests'
    return Database(make_conninfo(**options))


class QueueIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = isolated_database()
        queue.install(cls.db)
        with cls.db.connect() as conn:
            cls.sid = conn.execute('SELECT min(store_id) AS sid FROM shop.stores').fetchone()['sid']
            cls.customer = conn.execute('SELECT min(customer_id) AS cid FROM shop.customers WHERE store_id=%s',(cls.sid,)).fetchone()['cid']
            cls.products = conn.execute('SELECT product_id,title,unit_price FROM shop.products WHERE store_id=%s ORDER BY product_id LIMIT 2',(cls.sid,)).fetchall()

    def setUp(self):
        self.ids = []

    def tearDown(self):
        with self.db.connect() as conn:
            for rid in self.ids:
                conn.execute('DELETE FROM shop.order_items WHERE store_id=%s AND order_id=%s',(self.sid,rid))
                conn.execute('DELETE FROM shop.orders WHERE store_id=%s AND order_id=%s',(self.sid,rid))
                conn.execute('DELETE FROM shop.request_outcomes WHERE store_id=%s AND request_id=%s',(self.sid,rid))
        with self.db.connect() as conn:
            for rid in self.ids:
                conn.execute('DELETE FROM shop_queue.requests WHERE request_id=%s',(rid,))

    def body(self,key=None):
        return {'idempotency_key':str(key or uuid4()),'customer_id':self.customer,
                'items':[{'product_id':p['product_id'],'quantity':2} for p in self.products],
                'expected_total':service.money(sum((p['unit_price']*2 for p in self.products),Decimal('0')))}

    def accept(self,body=None):
        body = body or self.body()
        rid = body['idempotency_key']
        if rid not in self.ids:
            self.ids.append(rid)
        result = queue.accept(self.db,self.sid,rid,body['customer_id'],body['items'],body['expected_total'])
        return result

    def row(self,receipt):
        return queue._read(self.db,self.sid,receipt['request_id'])

    def decide(self,receipt,intent='process'):
        row = self.row(receipt)
        return queue._project(self.db,row,queue._decide(self.db,row,intent))

    def counts(self,receipt):
        with self.db.connect() as conn:
            order = conn.execute('SELECT count(*) AS n FROM shop.orders WHERE store_id=%s AND order_id=%s',(self.sid,receipt['request_id'])).fetchone()['n']
            lines = conn.execute('SELECT count(*) AS n FROM shop.order_items WHERE store_id=%s AND order_id=%s',(self.sid,receipt['request_id'])).fetchone()['n']
        return order,lines

    def expire(self,receipt):
        # Change only this test receipt's clock; retain the positive TTL invariant.
        with self.db.connect() as conn:
            conn.execute("UPDATE shop_queue.requests SET accepted_at=clock_timestamp()-interval '121 seconds',expires_at=clock_timestamp()-interval '1 second' WHERE request_id=%s",(receipt['request_id'],))

    def test_idempotency_replays_receipt_and_rejects_changed_intent(self):
        body = self.body()
        first = self.accept(body)
        replay = self.accept(body)
        self.assertEqual(first['request_id'],replay['request_id'])
        self.assertEqual(first['expires_at'],replay['expires_at'])
        body['items'][0]['quantity']+=1
        with self.assertRaises(service.ShopError) as raised:
            self.accept(body)
        self.assertEqual(raised.exception.code,'idempotency_conflict')

    def test_concurrent_intake_creates_one_durable_receipt(self):
        body = self.body()
        self.ids.append(body['idempotency_key'])
        with ThreadPoolExecutor(max_workers=4) as pool:
            receipts = list(pool.map(lambda _:queue.accept(self.db,self.sid,body['idempotency_key'],body['customer_id'],body['items'],body['expected_total']),range(4)))
        self.assertEqual(len({r['request_id'] for r in receipts}),1)
        self.assertEqual(len({r['accepted_at'] for r in receipts}),1)

    def test_changed_price_requires_confirmation_before_acceptance(self):
        body = self.body()
        body['expected_total']='0.01'
        with self.assertRaises(queue.PriceChanged) as raised:
            self.accept(body)
        self.assertNotEqual(raised.exception.quote['total'],'0.01')
        with self.db.connect() as conn:
            self.assertIsNone(conn.execute('SELECT 1 FROM shop_queue.requests WHERE request_id=%s',(body['idempotency_key'],)).fetchone())
        body['expected_total']=raised.exception.quote['total']
        self.assertEqual(self.accept(body)['status'],'queued')

    def test_accepted_name_and_price_are_fixed(self):
        receipt = self.accept()
        product = self.products[0]
        try:
            with self.db.connect() as conn:
                conn.execute('UPDATE shop.products SET title=%s,unit_price=unit_price+7 WHERE store_id=%s AND product_id=%s',('Changed after intake',self.sid,product['product_id']))
            self.assertEqual(self.decide(receipt)['status'],'completed')
            with self.db.connect() as conn:
                saved = conn.execute('SELECT title,unit_price FROM shop.order_items WHERE store_id=%s AND order_id=%s AND product_id=%s',(self.sid,receipt['request_id'],product['product_id'])).fetchone()
            self.assertEqual(saved['title'],product['title'])
            self.assertEqual(saved['unit_price'],product['unit_price'])
        finally:
            with self.db.connect() as conn:
                conn.execute('UPDATE shop.products SET title=%s,unit_price=%s WHERE store_id=%s AND product_id=%s',(product['title'],product['unit_price'],self.sid,product['product_id']))

    def test_expiry_and_cancellation_are_terminal_fences(self):
        for kind in ('expiry','cancel'):
            with self.subTest(kind=kind):
                receipt=self.accept()
                if kind=='expiry':
                    self.expire(receipt)
                    result=queue.get_request(self.db,self.sid,receipt['request_id'])
                    expected='expired'
                else:
                    result=queue.cancel(self.db,self.sid,receipt['request_id'])
                    expected='cancelled'
                self.assertEqual(result['status'],expected)
                self.assertTrue(result['terminal'])
                for _ in range(2):
                    self.assertEqual(self.decide(receipt)['status'],expected)
                self.assertEqual(self.counts(receipt),(0,0))

    def test_restart_reuses_saved_deadline_and_snapshot(self):
        with patch.dict(os.environ,{'ORDER_REQUEST_TTL_SECONDS':'91'}):
            receipt=self.accept()
        with patch.dict(os.environ,{'ORDER_REQUEST_TTL_SECONDS':'300'}):
            fresh_db=Database(self.db.dsn)
            result=queue.get_request(fresh_db,self.sid,receipt['request_id'])
        self.assertEqual(result['expires_at'],receipt['expires_at'])
        self.assertEqual(result['items'],receipt['items'])
        row=self.row(receipt)
        self.assertEqual(row['expires_at']-row['accepted_at'],timedelta(seconds=91))

    def test_lost_commit_reply_reconciles_real_order_without_duplicate(self):
        receipt=self.accept()
        real_commit=queue._commit_outcome
        def commit_then_lose_reply(conn):
            real_commit(conn)
            raise psycopg.OperationalError('injected lost commit acknowledgement')
        with patch('shop.order_queue._commit_outcome',commit_then_lose_reply):
            result=queue.process_once(self.db)
        self.assertEqual(result['request_id'],receipt['request_id'])
        self.assertEqual(result['status'],'completed')
        self.assertEqual(self.decide(receipt)['status'],'completed')
        self.assertEqual(self.counts(receipt),(1,len(receipt['items'])))
        self.assertEqual(queue.cancel(self.db,self.sid,receipt['request_id'])['status'],'completed')

    def test_crash_after_remote_commit_before_local_projection_is_recovered(self):
        receipt=self.accept()
        queue._decide(self.db,self.row(receipt))
        self.assertEqual(self.row(receipt)['status'],'queued')
        recovered=queue.get_request(Database(self.db.dsn),self.sid,receipt['request_id'])
        self.assertEqual(recovered['status'],'completed')
        self.assertEqual(self.counts(receipt),(1,len(receipt['items'])))

    def test_mid_order_failure_rolls_back_guard_header_and_lines(self):
        receipt=self.accept()
        real_line=service.insert_order_line
        def line_then_disconnect(conn,values):
            real_line(conn,values)
            raise psycopg.OperationalError('injected connection loss before commit')
        with patch('shop.service.insert_order_line',line_then_disconnect):
            result=queue.process_once(self.db)
        self.assertFalse(result['terminal'])
        self.assertEqual(self.counts(receipt),(0,0))
        with self.db.connect() as conn:
            self.assertIsNone(queue._outcome(conn,self.row(receipt)))
        self.assertEqual(self.decide(receipt)['status'],'completed')
        self.assertEqual(self.counts(receipt),(1,len(receipt['items'])))

    def test_unknown_transaction_blocks_cancel_until_committed_outcome(self):
        receipt=self.accept()
        entered,release=threading.Event(),threading.Event()
        original_write=queue._write_order
        def delayed_write(conn,row):
            original_write(conn,row)
            entered.set()
            if not release.wait(5):
                raise RuntimeError('test release timed out')
        with ThreadPoolExecutor(max_workers=2) as pool:
            with patch('shop.order_queue._write_order',delayed_write):
                worker=pool.submit(self.decide,receipt)
                self.assertTrue(entered.wait(3))
                cancellation=pool.submit(queue.cancel,self.db,self.sid,receipt['request_id'])
                time.sleep(.15)
                self.assertFalse(cancellation.done(),'cancel bypassed an uncommitted guard')
                release.set()
                self.assertEqual(worker.result(timeout=5)['status'],'completed')
                self.assertEqual(cancellation.result(timeout=5)['status'],'completed')
        self.assertEqual(self.counts(receipt),(1,len(receipt['items'])))

    def test_cancel_intent_wins_before_order_attempt(self):
        receipt=self.accept()
        with self.db.connect() as conn:
            conn.execute('UPDATE shop_queue.requests SET cancel_requested=true WHERE request_id=%s',(receipt['request_id'],))
        self.assertEqual(self.decide(receipt)['status'],'cancelled')
        self.assertEqual(self.counts(receipt),(0,0))

    def test_concurrent_processors_create_exactly_one_order(self):
        receipt=self.accept()
        with ThreadPoolExecutor(max_workers=4) as pool:
            results=list(pool.map(lambda _:self.decide(receipt),range(4)))
        self.assertEqual({r['status'] for r in results},{'completed'})
        self.assertEqual(self.counts(receipt),(1,len(receipt['items'])))

    def test_known_foreign_key_failure_is_rejected_without_retry(self):
        customer=1000000000+uuid4().int%1000000000
        try:
            with self.db.connect() as conn:
                conn.execute('INSERT INTO shop.customers(store_id,customer_id,name) VALUES(%s,%s,%s)',(self.sid,customer,'Queue rejection test'))
            body=self.body()
            body['customer_id']=customer
            receipt=self.accept(body)
            with self.db.connect() as conn:
                conn.execute('DELETE FROM shop.customers WHERE store_id=%s AND customer_id=%s',(self.sid,customer))
            result=self.decide(receipt)
            self.assertEqual(result['status'],'rejected')
            self.assertEqual(result['reason_code'],'order_rejected')
            self.assertEqual(self.counts(receipt),(0,0))
            self.assertEqual(self.decide(receipt)['status'],'rejected')
        finally:
            with self.db.connect() as conn:
                conn.execute('DELETE FROM shop.customers WHERE store_id=%s AND customer_id=%s',(self.sid,customer))

    def test_expiry_waits_for_predeadline_transaction_and_returns_its_order(self):
        receipt=self.accept()
        entered,release=threading.Event(),threading.Event()
        original_write=queue._write_order
        def delayed_write(conn,row):
            original_write(conn,row)
            entered.set()
            if not release.wait(5):
                raise RuntimeError('test release timed out')
        with ThreadPoolExecutor(max_workers=2) as pool:
            with patch('shop.order_queue._write_order',delayed_write):
                worker=pool.submit(self.decide,receipt)
                self.assertTrue(entered.wait(3))
                self.expire(receipt)
                expiration=pool.submit(queue.get_request,self.db,self.sid,receipt['request_id'])
                time.sleep(.15)
                self.assertFalse(expiration.done(),'expiry bypassed an uncommitted guard')
                release.set()
                self.assertEqual(worker.result(timeout=5)['status'],'completed')
                self.assertEqual(expiration.result(timeout=5)['status'],'completed')
        self.assertEqual(self.counts(receipt),(1,len(receipt['items'])))

    def test_unknown_guard_lock_timeout_never_confirms_false_cancellation(self):
        receipt=self.accept()
        row=self.row(receipt)
        with self.db.connect() as held:
            held.execute('''INSERT INTO shop.request_outcomes(store_id,request_id,fingerprint,state)
                VALUES(%s,%s,%s,'pending')''',(self.sid,row['request_id'],row['fingerprint']))
            with ThreadPoolExecutor(max_workers=1) as pool:
                result=pool.submit(queue.cancel,self.db,self.sid,receipt['request_id']).result(timeout=5)
            self.assertFalse(result['terminal'])
            self.assertTrue(result['cancel_requested'])
            self.assertEqual(result['status'],'reconciling')
            held.rollback()
        self.assertEqual(queue.get_request(self.db,self.sid,receipt['request_id'])['status'],'cancelled')
        self.assertEqual(self.counts(receipt),(0,0))

    def test_blocked_old_requests_do_not_starve_a_new_request(self):
        blocked=[self.accept(),self.accept()]
        available=self.accept()
        with self.db.connect() as held:
            for receipt in blocked:
                row=self.row(receipt)
                held.execute('''INSERT INTO shop.request_outcomes(store_id,request_id,fingerprint,state)
                    VALUES(%s,%s,%s,'pending')''',(self.sid,row['request_id'],row['fingerprint']))
            first=queue.process_once(self.db)
            second=queue.process_once(self.db)
            third=queue.process_once(self.db)
            self.assertEqual({first['request_id'],second['request_id']},{r['request_id'] for r in blocked})
            self.assertFalse(first['terminal'])
            self.assertFalse(second['terminal'])
            self.assertEqual(third['request_id'],available['request_id'])
            self.assertEqual(third['status'],'completed')
            held.rollback()

    def test_http_contract_and_validation(self):
        app=FastAPI()
        from fastapi.responses import JSONResponse
        @app.exception_handler(service.ShopError)
        async def shop_error(request,exc):
            return JSONResponse(status_code=exc.status,content={'error':{'code':exc.code,'message':exc.message}})
        queue_api.mount(app,self.db)
        body=self.body()
        self.ids.append(body['idempotency_key'])
        path=f'/api/stores/{self.sid}/requests'
        with TestClient(app) as client:
            bad={**body,'expected_total':'0.01'}
            changed=client.post(path,json=bad)
            self.assertEqual(changed.status_code,409)
            self.assertIn('quote',changed.json())
            response=client.post(path,json=body)
            self.assertEqual(response.status_code,202,response.text)
            receipt=response.json()
            self.assertEqual(receipt['status'],'queued')
            self.assertTrue(any(r['request_id']==receipt['request_id'] for r in client.get(path).json()['requests']))
            self.assertEqual(client.get(path+'/'+receipt['request_id']).status_code,200)
            cancelled=client.post(path+'/'+receipt['request_id']+'/cancel')
            self.assertEqual(cancelled.status_code,200)
            self.assertEqual(cancelled.json()['status'],'cancelled')
            body['items'][0]['quantity']=0
            self.assertEqual(client.post(path,json=body).status_code,422)


if __name__=='__main__':
    unittest.main()
