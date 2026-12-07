from __future__ import annotations

from decimal import Decimal
import unittest
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient
import psycopg

from shop.api import create_app
from shop.db import Database
from shop import service
from shop.migration import ordinary_baseline, prepare, seed, catalog_rows
from shop.db import ROOT


class ShopIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = Database()
        cls.client = TestClient(create_app(cls.db))
        response = cls.client.get('/api/stores')
        if response.status_code != 200:
            raise RuntimeError('Prepare the local shop before running integration tests.')
        cls.stores = response.json()['stores']
        cls.sid = cls.stores[0]['store_id']
        cls.customer = cls.client.get(f'/api/stores/{cls.sid}/customers').json()['customers'][0]['customer_id']
        cls.products = cls.client.get(f'/api/stores/{cls.sid}/products').json()['products']

    @classmethod
    def tearDownClass(cls):
        cls.client.close()

    def setUp(self):
        self.created = []

    def tearDown(self):
        with self.db.connect() as conn:
            for sid, oid in self.created:
                conn.execute('DELETE FROM shop.order_items WHERE store_id=%s AND order_id=%s', (sid, oid))
                conn.execute('DELETE FROM shop.orders WHERE store_id=%s AND order_id=%s', (sid, oid))

    def body(self):
        return {'customer_id': self.customer, 'items': [{'product_id': self.products[0]['product_id'], 'quantity': 2}, {'product_id': self.products[1]['product_id'], 'quantity': 3}]}

    def create(self, body=None):
        response = self.client.post(f'/api/stores/{self.sid}/orders', json=body or self.body())
        self.assertEqual(response.status_code, 201, response.text)
        order = response.json()
        self.created.append((self.sid, order['order_id']))
        return order

    def order_count(self):
        with self.db.connect() as conn:
            return conn.execute('SELECT count(*) AS n FROM shop.orders WHERE store_id=%s', (self.sid,)).fetchone()['n']

    def assert_error(self, response, status, code=None):
        self.assertEqual(response.status_code, status, response.text)
        error = response.json()['error']
        self.assertTrue(error['message'])
        if code:
            self.assertEqual(error['code'], code)

    def test_health_catalog_search_and_pagination(self):
        self.assertEqual(self.client.get('/api/health').json(), {'status': 'ok', 'scope': 'coordinator'})
        base = f'/api/stores/{self.sid}/products'
        first = self.client.get(base, params={'limit': 2}).json()
        second = self.client.get(base, params={'limit': 2, 'offset': 2}).json()
        self.assertEqual(len(first['products']), 2)
        self.assertGreater(first['total'], 4)
        self.assertFalse({p['product_id'] for p in first['products']} & {p['product_id'] for p in second['products']})
        product = first['products'][0]
        filtered = self.client.get(base, params={'q': product['title'], 'category': product['category']}).json()
        self.assertIn(product['product_id'], [p['product_id'] for p in filtered['products']])
        self.assertTrue(all(p['category'] == product['category'] for p in filtered['products']))
        self.assertRegex(product['price'], r'^\d+\.\d{2}$')
        self.assertIn(product['category'], first['categories'])

    def test_create_read_and_list_use_actual_database(self):
        order = self.create()
        expected = Decimal(self.products[0]['price']) * 2 + Decimal(self.products[1]['price']) * 3
        self.assertEqual(Decimal(order['total']), expected)
        self.assertEqual(len(order['items']), 2)
        self.assertEqual(order['store_id'], self.sid)
        read = self.client.get(f'/api/stores/{self.sid}/orders/{order["order_id"]}')
        self.assertEqual(read.json(), order)
        recent = self.client.get(f'/api/stores/{self.sid}/orders').json()['orders']
        self.assertIn(order['order_id'], [row['order_id'] for row in recent])
        with self.db.connect() as conn:
            actual = conn.execute('SELECT sum(unit_price*quantity) AS total FROM shop.order_items WHERE store_id=%s AND order_id=%s', (self.sid, order['order_id'])).fetchone()['total']
        self.assertEqual(actual, expected)

    def test_order_read_is_isolated_by_store(self):
        if len(self.stores) < 2:
            self.skipTest('Two stores required for tenant isolation.')
        order = self.create()
        other = self.stores[1]['store_id']
        self.assert_error(self.client.get(f'/api/stores/{other}/orders/{order["order_id"]}'), 404, 'order_not_found')
        self.assert_error(self.client.get(f'/api/stores/{self.sid}/orders/{uuid4()}'), 404, 'order_not_found')

    def test_unknown_store_customer_product_leave_no_order(self):
        before = self.order_count()
        self.assert_error(self.client.post('/api/stores/2147483647/orders', json=self.body()), 404, 'store_not_found')
        body = self.body(); body['customer_id'] = 9223372036854775807
        self.assert_error(self.client.post(f'/api/stores/{self.sid}/orders', json=body), 404, 'customer_not_found')
        body = self.body(); body['items'][1]['product_id'] = 9223372036854775807
        self.assert_error(self.client.post(f'/api/stores/{self.sid}/orders', json=body), 404, 'product_not_found')
        self.assertEqual(self.order_count(), before)

    def test_customer_and_product_existing_only_in_other_store_are_rejected(self):
        if len(self.stores) < 2:
            self.skipTest('Two stores required for tenant isolation.')
        other, temporary_id = self.stores[1]['store_id'], 8000000000000000 + uuid4().int % 1000000000000
        category = self.products[0]['category']
        try:
            with self.db.connect() as conn:
                conn.execute('INSERT INTO shop.customers(store_id,customer_id,name) VALUES (%s,%s,%s)', (other, temporary_id, 'Проверка изоляции'))
                conn.execute('INSERT INTO shop.products(store_id,product_id,title,category,unit_price,description) VALUES (%s,%s,%s,%s,%s,%s)', (other, temporary_id, 'Изолированный товар', category, Decimal('1.00'), 'test'))
            body = self.body(); body['customer_id'] = temporary_id
            self.assert_error(self.client.post(f'/api/stores/{self.sid}/orders', json=body), 404, 'customer_not_found')
            body = self.body(); body['items'][0]['product_id'] = temporary_id
            self.assert_error(self.client.post(f'/api/stores/{self.sid}/orders', json=body), 404, 'product_not_found')
            with self.assertRaises(psycopg.errors.ForeignKeyViolation):
                with self.db.connect() as conn:
                    conn.execute("INSERT INTO shop.orders(store_id,order_id,customer_id,status,created_at) VALUES (%s,%s,%s,'new',now())", (self.sid, uuid4(), temporary_id))
        finally:
            with self.db.connect() as conn:
                conn.execute('DELETE FROM shop.products WHERE store_id=%s AND product_id=%s', (other, temporary_id))
                conn.execute('DELETE FROM shop.customers WHERE store_id=%s AND customer_id=%s', (other, temporary_id))

    def test_validation_empty_duplicates_ranges_types_and_untrusted_price(self):
        before = self.order_count()
        invalid = []
        body = self.body(); body['items'] = []; invalid.append(body)
        body = self.body(); body['items'] = [body['items'][0]] * 2; invalid.append(body)
        for quantity in (0, -1, 1001, 1.5, True, '2'):
            body = self.body(); body['items'][0]['quantity'] = quantity; invalid.append(body)
        body = self.body(); body['items'] = [body['items'][0]] * 101; invalid.append(body)
        body = self.body(); body['items'][0]['price'] = '0.01'; invalid.append(body)
        body = self.body(); body['customer_id'] = 2 ** 64; invalid.append(body)
        body = self.body(); body['items'][0]['product_id'] = 2 ** 64; invalid.append(body)
        for body in invalid:
            with self.subTest(body=body):
                self.assert_error(self.client.post(f'/api/stores/{self.sid}/orders', json=body), 422, 'invalid_request')
        for path in ('/api/stores/2147483648/products', '/api/analytics?store_id=2147483648', f'/api/stores/{self.sid}/products?limit=0', f'/api/stores/{self.sid}/products?offset=-1', f'/api/stores/{self.sid}/orders/not-a-uuid'):
            self.assert_error(self.client.get(path), 422, 'invalid_request')
        self.assertEqual(self.order_count(), before)

    def test_quantity_upper_boundary(self):
        body = self.body(); body['items'] = [body['items'][0]]; body['items'][0]['quantity'] = 1000
        order = self.create(body)
        self.assertEqual(Decimal(order['total']), Decimal(self.products[0]['price']) * 1000)

    def test_server_price_and_title_snapshots_survive_catalog_change(self):
        order = self.create()
        pid = self.products[0]['product_id']
        with self.db.connect() as conn:
            original = conn.execute('SELECT title,unit_price FROM shop.products WHERE store_id=%s AND product_id=%s', (self.sid, pid)).fetchone()
        try:
            with self.db.connect() as conn:
                conn.execute('UPDATE shop.products SET unit_price=%s,title=%s WHERE store_id=%s AND product_id=%s', (original['unit_price'] + 1, 'Изменённое название для проверки', self.sid, pid))
            old = self.client.get(f'/api/stores/{self.sid}/orders/{order["order_id"]}').json()
            self.assertEqual(old, order)
            new = self.create()
            self.assertEqual(new['items'][0]['unit_price'], service.money(original['unit_price'] + 1))
            self.assertEqual(new['items'][0]['title'], 'Изменённое название для проверки')
        finally:
            with self.db.connect() as conn:
                conn.execute('UPDATE shop.products SET unit_price=%s,title=%s WHERE store_id=%s AND product_id=%s', (original['unit_price'], original['title'], self.sid, pid))

    def test_database_constraint_failure_after_first_line_rolls_back_all(self):
        before, real_insert, calls = self.order_count(), service.insert_order_line, []
        def fail_second_line(conn, values):
            calls.append(values)
            if len(calls) == 2:
                values = (*values[:5], 0, values[6])  # Real CHECK violation on worker.
            real_insert(conn, values)
        with patch('shop.service.insert_order_line', side_effect=fail_second_line):
            response = self.client.post(f'/api/stores/{self.sid}/orders', json=self.body())
        self.assert_error(response, 400, 'constraint_violation')
        self.assertEqual(len(calls), 2)
        self.assertEqual(self.order_count(), before)
        with self.db.connect() as conn:
            row = conn.execute('SELECT count(*) AS n FROM shop.order_items WHERE store_id=%s AND order_id=%s', (self.sid, calls[0][1])).fetchone()
        self.assertEqual(row['n'], 0)

    def test_store_and_global_analytics_match_independent_sql(self):
        for sid in (None, self.sid):
            response = self.client.get('/api/analytics', params={} if sid is None else {'store_id': sid})
            self.assertEqual(response.status_code, 200, response.text)
            result = response.json()
            where, parameters = ('', []) if sid is None else (' WHERE store_id=%s', [sid])
            with self.db.connect() as conn:
                orders = conn.execute('SELECT count(*) AS n FROM shop.orders' + where, parameters).fetchone()['n']
                customers = conn.execute('SELECT count(*) AS n FROM shop.customers' + where, parameters).fetchone()['n']
                revenue = conn.execute('SELECT sum(quantity*unit_price) AS n FROM shop.order_items' + where, parameters).fetchone()['n']
            self.assertEqual(result['order_count'], orders)
            self.assertEqual(result['customer_count'], customers)
            self.assertEqual(Decimal(result['revenue']), revenue)
            self.assertEqual(sum(row['order_count'] for row in result['stores']), orders)
            self.assertEqual(sum(Decimal(row['revenue']) for row in result['stores']), revenue)
            self.assertEqual(result['average_order'], service.money(revenue / orders))
            self.assertEqual(result['scope'], 'all' if sid is None else 'store')

    def test_topology_colocation_reference_tables_and_ordinary_baseline(self):
        response = self.client.get('/api/topology')
        self.assertEqual(response.status_code, 200, response.text)
        result = response.json()
        workers = [n for n in result['nodes'] if n['role'] == 'worker']
        self.assertTrue(2 <= len(workers) <= 3)
        self.assertTrue({n['host'] for n in workers} <= {'worker-1','worker-2','worker-3'})
        self.assertTrue(all(n['active'] and n['shard_count'] >= 0 for n in workers))
        self.assertGreater(sum(n['shard_count'] for n in workers),0)
        distributed = [t for t in result['tables'] if t['type'] == 'distributed']
        self.assertEqual({t['name'] for t in distributed}, {'shop.stores','shop.customers','shop.products','shop.orders','shop.order_items','shop.request_outcomes'})
        self.assertEqual({t['shard_count'] for t in distributed}, {16})
        self.assertEqual(len({t['colocation_id'] for t in distributed}), 1)
        self.assertEqual({t['distribution_column'] for t in distributed}, {'store_id'})
        self.assertEqual(len([t for t in result['tables'] if t['type'] == 'reference']), 2)
        with self.db.connect() as conn:
            self.assertTrue(ordinary_baseline(conn))

    def test_database_unavailable_returns_503_without_stopping_any_container(self):
        unavailable = Database('host=127.0.0.1 port=1 dbname=citus_pilot user=postgres connect_timeout=1')
        with TestClient(create_app(unavailable)) as client:
            self.assert_error(client.get('/api/health'), 503, 'database_unavailable')
            self.assert_error(client.post(f'/api/stores/{self.sid}/orders', json=self.body()), 503, 'database_unavailable')

    def test_reset_refuses_external_dependency_without_touching_data(self):
        schema = 'shop_reset_guard_' + uuid4().hex[:12]
        try:
            with self.db.connect() as conn:
                conn.execute(f'CREATE SCHEMA {schema}')
                conn.execute(f'CREATE VIEW {schema}.kept AS SELECT store_id FROM baseline.stores')
            with self.assertRaisesRegex(RuntimeError, 'внешние зависимости'):
                prepare(reset=True)
            with self.db.connect() as conn:
                self.assertGreater(conn.execute(f'SELECT count(*) AS n FROM {schema}.kept').fetchone()['n'], 0)
        finally:
            with self.db.connect() as conn:
                conn.execute(f'DROP VIEW IF EXISTS {schema}.kept')
                conn.execute(f'DROP SCHEMA IF EXISTS {schema}')

    def test_reset_refuses_unknown_schema_ownership(self):
        try:
            with self.db.connect() as conn:
                conn.execute("COMMENT ON SCHEMA baseline IS 'foreign-schema-for-guard-test'")
            with self.assertRaisesRegex(RuntimeError, 'не помечены'):
                prepare(reset=True)
        finally:
            with self.db.connect() as conn:
                conn.execute("COMMENT ON SCHEMA baseline IS 'coursework-citus-shop/v1'")

    def test_seed_avoids_duplicate_products_for_catalogs_of_11_and_22(self):
        catalog = catalog_rows(ROOT / 'data' / 'catalog.json')
        for size in (11,22):
            captured = {}
            def collect(conn, table, rows):
                captured[table] = list(rows)
            with patch('shop.migration.copy_rows', side_effect=collect):
                seed(None,catalog[:size],stores=1,customers=3,orders=6)
            products = {}
            for row in captured['order_items']:
                key = (row[0],row[1])
                products.setdefault(key,[]).append(row[3])
            self.assertEqual(len(products),6)
            self.assertTrue(all(len(ids)==len(set(ids)) for ids in products.values()))
