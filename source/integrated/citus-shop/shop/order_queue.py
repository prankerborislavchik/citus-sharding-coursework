"""Durable intake on the coordinator; immutable decisions beside each store's orders.

The local queue is a projection, not an atomic companion of a remote COMMIT.
Every order, cancellation and expiry competes for the same distributed unique
key. A retry INSERT waits for an earlier, possibly unknown transaction before
the next READ COMMITTED statement inspects its decision.
"""
from __future__ import annotations

from decimal import Decimal
import hashlib
import json
import os
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from . import service

TERMINAL = frozenset({'completed', 'cancelled', 'expired', 'rejected'})
DEFAULT_TTL_SECONDS = 120


class PriceChanged(service.ShopError):
    def __init__(self, quote):
        super().__init__('price_changed', 'Сумма изменилась. Подтвердите новую сумму перед отправкой заявки.', 409)
        self.quote = quote


def install(db):
    """Add queue tables without preparing/resetting the existing shop or pilot."""
    with db.connect(preparation=True) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(74004, 1)")
        conn.execute('CREATE SCHEMA IF NOT EXISTS shop_queue')
        conn.execute('''CREATE TABLE IF NOT EXISTS shop_queue.requests (
            request_id uuid PRIMARY KEY, store_id integer NOT NULL,
            customer_id bigint NOT NULL, fingerprint text NOT NULL,
            items jsonb NOT NULL, total numeric(18,2) NOT NULL CHECK (total>0),
            accepted_at timestamptz NOT NULL, expires_at timestamptz NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            status text NOT NULL DEFAULT 'queued'
                CHECK(status IN ('queued','retrying','reconciling','completed','cancelled','expired','rejected')),
            order_id uuid, reason_code text, reason_message text,
            attempts integer NOT NULL DEFAULT 0,
            cancel_requested boolean NOT NULL DEFAULT false,
            next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            CHECK(expires_at>accepted_at))''')
        # Nullable for old receipts: never invent timestamps during migration.
        conn.execute('ALTER TABLE shop_queue.requests ADD COLUMN IF NOT EXISTS first_attempt_at timestamptz')
        conn.execute('ALTER TABLE shop_queue.requests ADD COLUMN IF NOT EXISTS decided_at timestamptz')
        conn.execute('ALTER TABLE shop_queue.requests ADD COLUMN IF NOT EXISTS resolved_at timestamptz')
        conn.execute('''CREATE INDEX IF NOT EXISTS requests_pending_idx
            ON shop_queue.requests(next_attempt_at,accepted_at)
            WHERE status IN ('queued','retrying','reconciling')''')
        conn.execute('''CREATE TABLE IF NOT EXISTS shop.request_outcomes (
            store_id integer NOT NULL, request_id uuid NOT NULL,
            fingerprint text NOT NULL, state text NOT NULL
                CHECK(state IN ('pending','completed','cancelled','expired','rejected')),
            order_id uuid, reason_code text, reason_message text,
            decided_at timestamptz,
            PRIMARY KEY(store_id,request_id),
            CHECK((state='completed')=(order_id IS NOT NULL)))''')
    # Citus must see the committed ordinary source before distributing it.
    with db.connect(preparation=True) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(74004, 1)")
        managed = conn.execute("SELECT 1 FROM pg_dist_partition WHERE logicalrelid='shop.request_outcomes'::regclass").fetchone()
        if not managed:
            conn.execute("SELECT create_distributed_table('shop.request_outcomes','store_id',colocate_with=>'shop.stores')")


def _canonical(store_id, customer_id, items, expected_total):
    normalized = sorted(({'product_id': item['product_id'], 'quantity': item['quantity']} for item in items), key=lambda item: item['product_id'])
    payload = {'store_id': store_id, 'customer_id': customer_id, 'items': normalized,
               'expected_total': service.money(expected_total)}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()).hexdigest(), normalized


def _snapshot(conn, store_id, customer_id, items):
    service.require_store(conn, store_id)
    if not conn.execute('SELECT 1 FROM shop.customers WHERE store_id=%s AND customer_id=%s', (store_id, customer_id)).fetchone():
        raise service.ShopError('customer_not_found', 'Покупатель не найден в выбранном магазине.', 404)
    ids = [item['product_id'] for item in items]
    if not items or len(items)>100 or len(ids)!=len(set(ids)) or any(type(item['quantity']) is not int or not 1<=item['quantity']<=1000 for item in items):
        raise service.ShopError('invalid_items', 'Укажите от 1 до 100 разных товаров и количество от 1 до 1000.')
    products = {row['product_id']: row for row in conn.execute('''SELECT product_id,title,unit_price
        FROM shop.products WHERE store_id=%s AND product_id=ANY(%s)
        ORDER BY product_id FOR SHARE''', (store_id, ids))}
    if len(products)!=len(ids):
        raise service.ShopError('product_not_found', 'Один из товаров не найден в выбранном магазине.', 404)
    lines = [{'product_id': item['product_id'], 'title': products[item['product_id']]['title'],
              'quantity': item['quantity'], 'unit_price': service.money(products[item['product_id']]['unit_price']),
              'line_total': service.money(products[item['product_id']]['unit_price']*item['quantity'])} for item in items]
    return {'items': lines, 'total': service.money(sum((Decimal(line['line_total']) for line in lines), Decimal('0')))}


def _ttl_seconds():
    value = int(os.environ.get('ORDER_REQUEST_TTL_SECONDS', DEFAULT_TTL_SECONDS))
    if not 1<=value<=86400:
        raise ValueError('ORDER_REQUEST_TTL_SECONDS must be between 1 and 86400')
    return value


def accept(db, store_id, key, customer_id, items, expected_total):
    request_id = UUID(str(key))
    fingerprint, normalized = _canonical(store_id, customer_id, items, expected_total)
    with db.connect() as conn:
        # Serialize intake with the same idempotency key without depending on a
        # distributed catalog being available when returning an existing receipt.
        conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,74004))', (str(request_id),))
        existing = conn.execute('SELECT * FROM shop_queue.requests WHERE request_id=%s', (request_id,)).fetchone()
        if existing:
            if existing['fingerprint']!=fingerprint:
                raise service.ShopError('idempotency_conflict', 'Этот ключ уже относится к другому составу заявки или другой подтверждённой сумме.', 409)
            return public(existing)
        quote = _snapshot(conn, store_id, customer_id, normalized)
        if Decimal(quote['total']) != Decimal(expected_total):
            raise PriceChanged(quote)
        row = conn.execute('''INSERT INTO shop_queue.requests
            (request_id,store_id,customer_id,fingerprint,items,total,accepted_at,expires_at)
            SELECT %s,%s,%s,%s,%s,%s,t,t+(%s*interval '1 second')
            FROM (SELECT clock_timestamp() AS t) clock RETURNING *''',
            (request_id, store_id, customer_id, fingerprint, Jsonb(quote['items']), quote['total'], _ttl_seconds())).fetchone()
    # No acknowledgement before the coordinator transaction actually commits.
    return public(row)


def public(row):
    state = row['status']
    return {'request_id': str(row['request_id']), 'store_id': row['store_id'],
            'customer_id': row['customer_id'], 'status': state,
            'accepted_at': row['accepted_at'].isoformat(), 'expires_at': row['expires_at'].isoformat(),
            'updated_at': row['updated_at'].isoformat(), 'items': row['items'],
            **{key: row.get(key).isoformat() if row.get(key) else None
               for key in ('first_attempt_at','decided_at','resolved_at')},
            'total': service.money(row['total']),
            'order_id': str(row['order_id']) if row['order_id'] else None,
            'attempts': row['attempts'], 'cancel_requested': row['cancel_requested'],
            'terminal': state in TERMINAL, 'needs_reconciliation': state=='reconciling',
            'reason': {'code':row['reason_code'], 'message':row['reason_message']} if row['reason_code'] else None}


def _read(db, store_id, request_id):
    with db.connect() as conn:
        row = conn.execute('SELECT * FROM shop_queue.requests WHERE store_id=%s AND request_id=%s', (store_id, request_id)).fetchone()
    if row is None:
        raise service.ShopError('request_not_found', 'Заявка не найдена в выбранном магазине.', 404)
    return row


def _outcome(conn, row):
    return conn.execute('SELECT * FROM shop.request_outcomes WHERE store_id=%s AND request_id=%s',
                        (row['store_id'], row['request_id'])).fetchone()


def _project(db, row, outcome):
    if outcome['state'] not in TERMINAL:
        return _read(db, row['store_id'], row['request_id'])
    with db.connect() as conn:
        result = conn.execute('''UPDATE shop_queue.requests SET status=%s,order_id=%s,
            reason_code=%s,reason_message=%s,updated_at=clock_timestamp(),
            decided_at=%s,resolved_at=coalesce(resolved_at,clock_timestamp())
            WHERE request_id=%s RETURNING *''', (outcome['state'], outcome['order_id'],
            outcome['reason_code'], outcome['reason_message'], outcome['decided_at'], row['request_id'])).fetchone()
    return result


def _uncertain(db, row, code='result_unknown', message='Уточняем результат. Отсутствие ответа ещё не означает отказ.'):
    with db.connect() as conn:
        result = conn.execute('''UPDATE shop_queue.requests SET status='reconciling',
            reason_code=%s,reason_message=%s,updated_at=clock_timestamp(),
            next_attempt_at=clock_timestamp()+least(10,power(2,least(attempts,4)))*interval '1 second'
            WHERE request_id=%s AND status NOT IN ('completed','cancelled','expired','rejected') RETURNING *''',
            (code,message,row['request_id'])).fetchone()
    return result or _read(db,row['store_id'],row['request_id'])


def _set_outcome(conn,row,state,code=None,message=None):
    decided_at = conn.execute('SELECT clock_timestamp() AS now').fetchone()['now']
    return conn.execute('''UPDATE shop.request_outcomes SET state=%s,order_id=%s,
        reason_code=%s,reason_message=%s,decided_at=%s
        WHERE store_id=%s AND request_id=%s RETURNING *''',
        (state,row['request_id'] if state=='completed' else None,code,message,decided_at,row['store_id'],row['request_id'])).fetchone()


def _write_order(conn,row):
    """Only accepted snapshot values are used; catalog prices are never refreshed."""
    conn.execute('''INSERT INTO shop.orders(store_id,order_id,customer_id,status,created_at)
        VALUES(%s,%s,%s,'new',clock_timestamp())''', (row['store_id'],row['request_id'],row['customer_id']))
    for line_no,item in enumerate(row['items'],1):
        service.insert_order_line(conn,(row['store_id'],row['request_id'],line_no,item['product_id'],
                                       item['title'],item['quantity'],Decimal(item['unit_price'])))


def _commit_outcome(conn):
    # A seam for an integration test that really commits, then loses its reply.
    conn.commit()


def _decide(db,row,intent='process'):
    """Acquire the distributed fence before ANY terminal decision or order write."""
    with db.connect() as conn:
        conn.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        conn.execute("SET LOCAL statement_timeout='3000ms'")
        conn.execute("SET LOCAL lock_timeout='1000ms'")
        # Separate statements are essential: ON CONFLICT can see a concurrent
        # unique conflict that the same statement's MVCC snapshot cannot read.
        conn.execute('''INSERT INTO shop.request_outcomes(store_id,request_id,fingerprint,state)
            VALUES(%s,%s,%s,'pending') ON CONFLICT(store_id,request_id) DO NOTHING''',
            (row['store_id'],row['request_id'],row['fingerprint']))
        guard = conn.execute('''SELECT * FROM shop.request_outcomes
            WHERE store_id=%s AND request_id=%s FOR UPDATE''', (row['store_id'],row['request_id'])).fetchone()
        if guard['fingerprint']!=row['fingerprint']:
            raise RuntimeError('Request outcome fingerprint mismatch')
        if guard['state'] in TERMINAL:
            return guard
        # Intake/cancellation live on the coordinator, deliberately in a separate
        # connection. No local write participates in this distributed transaction.
        latest = _read(db,row['store_id'],row['request_id'])
        now = conn.execute('SELECT clock_timestamp() AS now').fetchone()['now']
        if intent=='cancel' or latest['cancel_requested']:
            outcome = _set_outcome(conn,row,'cancelled','cancelled','Заявка отменена. Заказ не создан.')
        elif now>=row['expires_at']:
            outcome = _set_outcome(conn,row,'expired','expired','Срок ожидания истёк. Заказ не создан.')
        elif intent=='expire':
            # Clock comparison belongs to PostgreSQL, not the browser clock.
            raise RuntimeError('Expiry was requested before its stored deadline')
        else:
            try:
                with conn.transaction():
                    _write_order(conn,row)
            except psycopg.IntegrityError:
                outcome = _set_outcome(conn,row,'rejected','order_rejected',
                    'Заказ отклонён: покупатель или товар больше не соответствует ограничениям магазина.')
            else:
                outcome = _set_outcome(conn,row,'completed')
        _commit_outcome(conn)
        return outcome


def _reconcile(db,row,*,decide_expiry=True):
    if row['status'] in TERMINAL:
        return row
    try:
        # Finding a terminal record is proof; finding no record is NOT proof of
        # rollback. Only _decide's unique-key fence allows a negative decision.
        with db.connect() as conn:
            outcome = _outcome(conn,row)
            now = conn.execute('SELECT clock_timestamp() AS now').fetchone()['now']
        if outcome and outcome['state'] in TERMINAL:
            return _project(db,row,outcome)
        if row['cancel_requested'] or (decide_expiry and now>=row['expires_at']):
            outcome = _decide(db,row,'cancel' if row['cancel_requested'] else 'expire')
            return _project(db,row,outcome)
        return row
    except psycopg.Error:
        return _uncertain(db,row)


def get_request(db,store_id,request_id):
    return public(_reconcile(db,_read(db,store_id,request_id)))


def list_requests(db,store_id,limit=20):
    with db.connect() as conn:
        rows = conn.execute('''SELECT * FROM shop_queue.requests WHERE store_id=%s
            ORDER BY accepted_at DESC LIMIT %s''',(store_id,limit)).fetchall()
    # A stopped worker must not turn N receipts into N sequential network
    # timeouts. The background worker / single-receipt GET reconciles outcomes.
    return {'requests':[public(row) for row in rows]}


def cancel(db,store_id,request_id):
    row = _read(db,store_id,request_id)
    if row['status'] in TERMINAL:
        return public(row)
    with db.connect() as conn:
        row = conn.execute('''UPDATE shop_queue.requests SET cancel_requested=true,
            updated_at=clock_timestamp(),next_attempt_at=clock_timestamp()
            WHERE store_id=%s AND request_id=%s RETURNING *''',(store_id,request_id)).fetchone()
    try:
        outcome = _decide(db,row,'cancel')
        return public(_project(db,row,outcome))
    except psycopg.Error:
        return public(_uncertain(db,row,'cancellation_pending',
            'Отмена запрошена. Уточняем результат ранее начатого оформления.'))


def process_once(db):
    """Process at most one due receipt; return its public state, or None if idle.

    The short local claim is only scheduling. An overlapping attempt after a
    crash/lease expiry remains safe because the shard fence decides the result.
    """
    with db.connect() as conn:
        row = conn.execute('''SELECT * FROM shop_queue.requests
            WHERE status IN ('queued','retrying','reconciling') AND next_attempt_at<=clock_timestamp()
            ORDER BY next_attempt_at,accepted_at FOR UPDATE SKIP LOCKED LIMIT 1''').fetchone()
        if not row:
            return None
        row = conn.execute('''UPDATE shop_queue.requests SET attempts=attempts+1,
            first_attempt_at=coalesce(first_attempt_at,clock_timestamp()),
            next_attempt_at=clock_timestamp()+interval '15 seconds',updated_at=clock_timestamp()
            WHERE request_id=%s RETURNING *''',(row['request_id'],)).fetchone()
    try:
        outcome = _decide(db,row)
        return public(_project(db,row,outcome))
    except psycopg.Error:
        # Do not create a final error locally, even after a known rollback: a
        # previous attempt with the same key may still be resolving remotely.
        return public(_reconcile(db,_uncertain(db,row),decide_expiry=False))
