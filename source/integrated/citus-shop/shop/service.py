from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4


class ShopError(Exception):
    def __init__(self, code: str, message: str, status: int = 400):
        self.code, self.message, self.status = code, message, status
        super().__init__(message)


def money(value) -> str:
    return format(Decimal(value or 0), '.2f')


def require_store(conn, store_id: int) -> None:
    if not conn.execute('SELECT 1 FROM shop.stores WHERE store_id=%s', (store_id,)).fetchone():
        raise ShopError('store_not_found', 'Магазин не найден.', 404)


def list_stores(conn):
    return {'stores': conn.execute('SELECT store_id,name FROM shop.stores ORDER BY store_id').fetchall()}


def get_store(conn, store_id: int):
    store = conn.execute('SELECT store_id,name FROM shop.stores WHERE store_id=%s', (store_id,)).fetchone()
    if not store:
        raise ShopError('store_not_found', 'Магазин не найден.', 404)
    return store


def list_customers(conn, store_id):
    require_store(conn, store_id)
    return {'customers': conn.execute('SELECT customer_id,name FROM shop.customers WHERE store_id=%s ORDER BY customer_id', (store_id,)).fetchall()}


def list_products(conn, store_id, q='', category=None, limit=24, offset=0):
    require_store(conn, store_id)
    where, params = 'store_id=%s', [store_id]
    if q:
        where += ' AND (title ILIKE %s OR description ILIKE %s)'
        params.extend(['%' + q + '%'] * 2)
    if category:
        where += ' AND category=%s'
        params.append(category)
    total = conn.execute('SELECT count(*) AS n FROM shop.products WHERE ' + where, params).fetchone()['n']
    products = conn.execute('SELECT product_id,title,category,unit_price,description FROM shop.products WHERE ' + where + ' ORDER BY product_id LIMIT %s OFFSET %s', params + [limit, offset]).fetchall()
    for product in products:
        product['price'] = money(product.pop('unit_price'))
    categories = [row['category'] for row in conn.execute('SELECT DISTINCT category FROM shop.products WHERE store_id=%s ORDER BY category', (store_id,))]
    return {'products': products, 'total': total, 'categories': categories}


def list_orders(conn, store_id, limit=10):
    require_store(conn, store_id)
    rows = conn.execute('''
        SELECT o.order_id,c.name AS customer_name,o.status,o.created_at,
               sum(i.unit_price*i.quantity) AS total,count(*) AS item_count
        FROM shop.orders o JOIN shop.customers c USING (store_id,customer_id)
        JOIN shop.order_items i USING (store_id,order_id)
        WHERE o.store_id=%s
        GROUP BY o.store_id,o.order_id,c.name
        ORDER BY o.created_at DESC,o.order_id LIMIT %s
    ''', (store_id, limit)).fetchall()
    for row in rows:
        row['total'] = money(row['total'])
    return {'orders': rows}


def get_order(conn, store_id, order_id):
    require_store(conn, store_id)
    order = conn.execute('''SELECT o.store_id,o.order_id,o.customer_id,c.name AS customer_name,
                           o.status,o.created_at FROM shop.orders o
                           JOIN shop.customers c USING(store_id,customer_id)
                           WHERE o.store_id=%s AND o.order_id=%s''', (store_id, order_id)).fetchone()
    if not order:
        raise ShopError('order_not_found', 'Заказ не найден в выбранном магазине.', 404)
    items = conn.execute('''SELECT line_no,product_id,title,quantity,unit_price,
                           quantity*unit_price AS line_total FROM shop.order_items
                           WHERE store_id=%s AND order_id=%s ORDER BY line_no''', (store_id, order_id)).fetchall()
    total = sum((item['line_total'] for item in items), Decimal('0'))
    for item in items:
        item['unit_price'], item['line_total'] = money(item['unit_price']), money(item['line_total'])
    return {**order, 'items': items, 'total': money(total)}


def insert_order_line(conn, values):
    conn.execute('''INSERT INTO shop.order_items
        (store_id,order_id,line_no,product_id,title,quantity,unit_price)
        VALUES (%s,%s,%s,%s,%s,%s,%s)''', values)


def create_order(conn, store_id, customer_id, items):
    """Caller owns one transaction covering validation, header and every line."""
    require_store(conn, store_id)
    if not conn.execute('SELECT 1 FROM shop.customers WHERE store_id=%s AND customer_id=%s', (store_id, customer_id)).fetchone():
        raise ShopError('customer_not_found', 'Покупатель не найден в выбранном магазине.', 404)
    ids = [item['product_id'] for item in items]
    if not items or len(items) > 100 or len(set(ids)) != len(ids):
        raise ShopError('invalid_items', 'Заказ должен содержать от 1 до 100 разных товаров.')
    # All catalog values come from the database; submitted prices are not accepted.
    products = {row['product_id']: row for row in conn.execute(
        'SELECT product_id,title,unit_price FROM shop.products WHERE store_id=%s AND product_id=ANY(%s) ORDER BY product_id FOR SHARE',
        (store_id, ids)).fetchall()}
    if len(products) != len(ids):
        raise ShopError('product_not_found', 'Один из товаров не найден в выбранном магазине.', 404)
    order_id = uuid4()
    conn.execute('''INSERT INTO shop.orders(store_id,order_id,customer_id,status,created_at)
                    VALUES (%s,%s,%s,'new',%s)''', (store_id, order_id, customer_id, datetime.now(timezone.utc)))
    for line_no, item in enumerate(items, 1):
        product = products[item['product_id']]
        insert_order_line(conn, (store_id, order_id, line_no, item['product_id'], product['title'], item['quantity'], product['unit_price']))
    return get_order(conn, store_id, order_id)


def analytics(conn, store_id=None):
    if store_id is not None:
        require_store(conn, store_id)
    condition, params = ('WHERE s.store_id=%s', [store_id]) if store_id is not None else ('', [])
    # Sum each order once in an intermediate aggregate before counting orders.
    rows = conn.execute('''
        SELECT s.store_id,s.name,count(a.order_id) AS order_count,
               coalesce(sum(a.total),0) AS revenue
        FROM shop.stores s LEFT JOIN (
            SELECT o.store_id,o.order_id,sum(i.unit_price*i.quantity) AS total
            FROM shop.orders o JOIN shop.order_items i USING(store_id,order_id)
            GROUP BY o.store_id,o.order_id
        ) a USING(store_id) ''' + condition + '''
        GROUP BY s.store_id,s.name ORDER BY s.store_id''', params).fetchall()
    customer_count = conn.execute('SELECT count(*) AS n FROM shop.customers' + (' WHERE store_id=%s' if store_id is not None else ''), params).fetchone()['n']
    count = sum(row['order_count'] for row in rows)
    revenue = sum((row['revenue'] for row in rows), Decimal('0'))
    for row in rows:
        row['revenue'] = money(row['revenue'])
    return {'scope': 'store' if store_id is not None else 'all', 'store_id': store_id,
            'order_count': count, 'customer_count': customer_count,
            'revenue': money(revenue), 'average_order': money(revenue / count if count else 0), 'stores': rows}


def topology(conn):
    nodes = conn.execute('''SELECT n.nodeid AS node_id,n.nodename AS host,n.nodeport AS port,
        CASE WHEN n.groupid=0 THEN 'coordinator' ELSE 'worker' END AS role,n.isactive AS active,
        (SELECT count(*) FROM pg_dist_placement p JOIN pg_dist_shard s USING(shardid)
         JOIN pg_class c ON c.oid=s.logicalrelid JOIN pg_namespace ns ON ns.oid=c.relnamespace
         WHERE p.groupid=n.groupid AND ns.nspname='shop') AS shard_count
        FROM pg_dist_node n WHERE n.noderole='primary' ORDER BY n.nodeid''').fetchall()
    tables = conn.execute('''SELECT 'shop.'||c.relname AS name,
        CASE WHEN p.partmethod='n' THEN 'reference' ELSE 'distributed' END AS type,
        CASE WHEN p.partmethod='n' THEN NULL ELSE 'store_id' END AS distribution_column,
        p.colocationid AS colocation_id,count(s.shardid) AS shard_count
        FROM pg_dist_partition p JOIN pg_class c ON c.oid=p.logicalrelid
        JOIN pg_namespace ns ON ns.oid=c.relnamespace
        JOIN pg_dist_shard s ON s.logicalrelid=p.logicalrelid
        WHERE ns.nspname='shop' GROUP BY c.relname,p.partmethod,p.colocationid ORDER BY c.relname''').fetchall()
    placements = conn.execute('''SELECT n.nodename AS node,'shop.'||c.relname AS table,count(*) AS shard_count
        FROM pg_dist_placement p JOIN pg_dist_shard s USING(shardid)
        JOIN pg_dist_node n USING(groupid) JOIN pg_class c ON c.oid=s.logicalrelid
        JOIN pg_namespace ns ON ns.oid=c.relnamespace
        WHERE ns.nspname='shop' AND n.noderole='primary'
        GROUP BY n.nodename,c.relname ORDER BY n.nodename,c.relname''').fetchall()
    return {'nodes': nodes, 'tables': tables, 'placements': placements}
