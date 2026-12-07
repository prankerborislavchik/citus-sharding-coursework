from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
from pathlib import Path
from uuid import UUID, uuid5, NAMESPACE_URL

from psycopg import sql
from .db import Database, ROOT

TABLES = {
    'order_statuses': ('code', 'label'),
    'product_categories': ('code', 'label'),
    'stores': ('store_id', 'name'),
    'customers': ('store_id', 'customer_id', 'name'),
    'products': ('store_id', 'product_id', 'title', 'category', 'unit_price', 'description'),
    'orders': ('store_id', 'order_id', 'customer_id', 'status', 'created_at'),
    'order_items': ('store_id', 'order_id', 'line_no', 'product_id', 'title', 'quantity', 'unit_price'),
}
KEYS = {'order_statuses': 'code', 'product_categories': 'code', 'stores': 'store_id',
        'customers': 'store_id,customer_id', 'products': 'store_id,product_id',
        'orders': 'store_id,order_id', 'order_items': 'store_id,order_id,line_no'}
DISTRIBUTED = ('stores', 'customers', 'products', 'orders', 'order_items')
REFERENCES = ('order_statuses', 'product_categories')


def serial(value):
    if isinstance(value, Decimal):
        return format(value, '.2f')
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, UUID):
        return str(value)
    return value


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, ensure_ascii=False, default=serial) + '\n', encoding='utf-8')


def evidence_dir(prefix):
    path = ROOT / 'evidence' / (prefix + '-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ'))
    path.mkdir(parents=True)
    return path


def catalog_rows(path):
    raw = json.loads(Path(path).read_text(encoding='utf-8'), parse_float=Decimal)
    if not isinstance(raw, list) or len(raw) < 3:
        raise ValueError('Каталог должен содержать минимум три товара.')
    result, ids = [], set()
    for item in raw:
        pid = item['id']
        if type(pid) is not int or not 1 <= pid <= 9223372036854775807 or pid in ids:
            raise ValueError('Идентификаторы каталога должны быть уникальными положительными целыми.')
        ids.add(pid)
        price = Decimal(str(item['price'])).quantize(Decimal('0.01'))
        if not price.is_finite() or price <= 0 or price >= Decimal('10000000000'):
            raise ValueError('Цена каталога должна быть положительной и помещаться в numeric(12,2).')
        if not isinstance(item['title'], str) or not item['title'].strip() or not isinstance(item['category'], str) or not item['category'].strip():
            raise ValueError('В каталоге отсутствует название или категория.')
        result.append({'id': pid, 'title': item['title'], 'category': item['category'],
                       'price': price, 'description': str(item.get('description', ''))})
    return sorted(result, key=lambda item: item['id'])


def apply_template(conn, filename, schema):
    if schema not in ('baseline', 'shop'):
        raise ValueError('Preparation is restricted to baseline and shop.')
    template = (ROOT / 'sql' / filename).read_text().replace('__SCHEMA__', schema)
    template = '\n'.join(line for line in template.splitlines() if not line.lstrip().startswith('--'))
    # These explicit DDL files contain no procedural blocks or semicolons in values.
    # Citus forwards each DDL operation separately to workers.
    for statement in template.split(';'):
        if statement.strip():
            conn.execute(statement)


def copy_rows(conn, table, rows):
    columns = sql.SQL(',').join(map(sql.Identifier, TABLES[table]))
    with conn.cursor().copy(sql.SQL('COPY baseline.{} ({}) FROM STDIN').format(sql.Identifier(table), columns)) as stream:
        for row in rows:
            stream.write_row(row)


def seed(conn, catalog, stores, customers, orders):
    stride = 11 if math.gcd(11, len(catalog)) == 1 else 1
    statuses = [('new', 'Новый'), ('processing', 'В обработке'), ('completed', 'Завершён')]
    copy_rows(conn, 'order_statuses', statuses)
    copy_rows(conn, 'product_categories', ((category, category) for category in sorted({p['category'] for p in catalog})))
    copy_rows(conn, 'stores', ((sid, f'Магазин №{sid:02d}') for sid in range(1, stores + 1)))
    copy_rows(conn, 'customers', ((sid, cid, f'Покупатель {cid:02d} · магазин {sid:02d}') for sid in range(1, stores + 1) for cid in range(1, customers + 1)))
    copy_rows(conn, 'products', ((sid, p['id'], p['title'], p['category'], p['price'], p['description']) for sid in range(1, stores + 1) for p in catalog))
    order_rows, item_rows = [], []
    start = datetime(2026, 9, 1, tzinfo=timezone.utc)
    for sid in range(1, stores + 1):
        for number in range(1, orders + 1):
            oid = uuid5(NAMESPACE_URL, f'citus-coursework:store:{sid}:order:{number}')
            order_rows.append((sid, oid, ((number - 1) % customers) + 1, statuses[number % 3][0], start + timedelta(minutes=sid * orders + number)))
            for line in range(1, 2 + number % 3):
                product = catalog[(sid * 17 + number * 3 + line * stride) % len(catalog)]
                item_rows.append((sid, oid, line, product['id'], product['title'], 1 + (number + line) % 4, product['price']))
    copy_rows(conn, 'orders', order_rows)
    copy_rows(conn, 'order_items', item_rows)


def fingerprint(conn, schema):
    result = {}
    for table, columns in TABLES.items():
        statement = sql.SQL('SELECT {} FROM {}.{} ORDER BY ').format(
            sql.SQL(',').join(map(sql.Identifier, columns)), sql.Identifier(schema), sql.Identifier(table)) + sql.SQL(KEYS[table])
        digest, count = hashlib.sha256(), 0
        for row in conn.execute(statement):
            digest.update((json.dumps([serial(row[column]) for column in columns], ensure_ascii=False, separators=(',', ':')) + '\n').encode())
            count += 1
        result[table] = {'rows': count, 'sha256': digest.hexdigest()}
    row = conn.execute(sql.SQL('SELECT coalesce(sum(quantity*unit_price),0) AS revenue FROM {}.order_items').format(sql.Identifier(schema))).fetchone()
    result['revenue'] = serial(row['revenue'])
    return result


def ordinary_baseline(conn):
    rows = conn.execute('''SELECT c.relname FROM pg_dist_partition p JOIN pg_class c ON c.oid=p.logicalrelid
                           JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='baseline' ''').fetchall()
    if rows:
        raise RuntimeError('baseline unexpectedly entered Citus metadata: ' + str(rows))
    return True


def invariant_counts(conn, schema):
    statements = {
        'orders_without_customer': 'SELECT count(*) AS n FROM {s}.orders o LEFT JOIN {s}.customers c USING(store_id,customer_id) WHERE c.customer_id IS NULL',
        'items_without_order': 'SELECT count(*) AS n FROM {s}.order_items i LEFT JOIN {s}.orders o USING(store_id,order_id) WHERE o.order_id IS NULL',
        'items_without_product': 'SELECT count(*) AS n FROM {s}.order_items i LEFT JOIN {s}.products p USING(store_id,product_id) WHERE p.product_id IS NULL',
        'empty_orders': 'SELECT count(*) AS n FROM {s}.orders o WHERE NOT EXISTS (SELECT 1 FROM {s}.order_items i WHERE i.store_id=o.store_id AND i.order_id=o.order_id)',
    }
    counts = {name: conn.execute(query.format(s=schema)).fetchone()['n'] for name, query in statements.items()}
    if any(counts.values()):
        raise RuntimeError('Broken relationships: ' + str(counts))
    return counts


def plans(conn, directory):
    conn.execute('SET LOCAL citus.explain_all_tasks=on')
    queries = {
        'store-orders': '''SELECT o.order_id,sum(i.quantity*i.unit_price) AS total FROM shop.orders o
                           JOIN shop.order_items i USING(store_id,order_id)
                           WHERE o.store_id=1 GROUP BY o.store_id,o.order_id ORDER BY o.order_id LIMIT 10''',
        'all-store-revenue': '''SELECT store_id,count(DISTINCT order_id) AS orders,sum(quantity*unit_price) AS revenue
                               FROM shop.order_items GROUP BY store_id ORDER BY store_id''',
    }
    output = {}
    for name, query in queries.items():
        text = '\n'.join(next(iter(row.values())) for row in conn.execute('EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ' + query))
        (directory / ('explain-' + name + '.txt')).write_text(text + '\n')
        output[name] = {'query': query, 'workers': [worker for worker in ('worker-1', 'worker-2') if worker in text]}
    if output['all-store-revenue']['workers'] != ['worker-1', 'worker-2'] or not output['store-orders']['workers']:
        raise RuntimeError('Execution plans did not demonstrate expected worker execution.')
    return output


def assert_reset_allowed(conn):
    owned = conn.execute("SELECT nspname,obj_description(oid,'pg_namespace') AS marker FROM pg_namespace WHERE nspname IN ('baseline','shop')").fetchall()
    if any(row['marker'] != 'coursework-citus-shop/v1' for row in owned):
        raise RuntimeError('Отказ сброса: baseline/shop не помечены как собственные схемы этого проекта.')
    # Follow DROP CASCADE dependency direction, including columns and types.
    # Schema-less triggers/rules/defaults are resolved through their owning table.
    external = conn.execute("""WITH RECURSIVE deps AS (
        SELECT 'pg_namespace'::regclass::oid AS classid,oid AS objid,0 AS objsubid
        FROM pg_namespace WHERE nspname IN ('baseline','shop')
        UNION
        SELECT d.classid,d.objid,d.objsubid FROM pg_depend d JOIN deps x
        ON d.refclassid=x.classid AND d.refobjid=x.objid
        AND (x.objsubid=0 OR d.refobjsubid=x.objsubid)
    ), identified AS (
        SELECT d.*,o.type,o.identity,coalesce(o.schema,ns.nspname) AS object_schema
        FROM deps d CROSS JOIN LATERAL pg_identify_object(d.classid,d.objid,d.objsubid) o
        LEFT JOIN pg_trigger t ON d.classid='pg_trigger'::regclass AND t.oid=d.objid
        LEFT JOIN pg_rewrite r ON d.classid='pg_rewrite'::regclass AND r.oid=d.objid
        LEFT JOIN pg_attrdef a ON d.classid='pg_attrdef'::regclass AND a.oid=d.objid
        LEFT JOIN pg_class c ON c.oid=coalesce(t.tgrelid,r.ev_class,a.adrelid)
        LEFT JOIN pg_namespace ns ON ns.oid=c.relnamespace
    ) SELECT type,identity,object_schema FROM identified
      WHERE NOT (classid='pg_namespace'::regclass AND identity IN ('baseline','shop'))
      AND (object_schema IS NULL OR object_schema NOT IN ('baseline','shop','pg_toast'))
      LIMIT 10""").fetchall()
    if external:
        raise RuntimeError('Отказ сброса: есть внешние зависимости от baseline/shop: ' + str(external))


def prepare(*, reset=False, stores=32, customers=50, orders=300, catalog_path=None):
    if not 1 <= stores <= 128 or not 1 <= customers <= 1000 or not 1 <= orders <= 3000:
        raise ValueError('Допустимые размеры: 1–128 магазинов, 1–1000 покупателей, 1–3000 заказов на магазин.')
    catalog_path = Path(catalog_path or ROOT / 'data' / 'catalog.json')
    catalog = catalog_rows(catalog_path)
    directory = evidence_dir('migration')
    result = {'success': False, 'parameters': {'stores': stores, 'customers_per_store': customers, 'orders_per_store': orders, 'catalog_products': len(catalog), 'shards': 16},
              'catalog_sha256': hashlib.sha256(catalog_path.read_bytes()).hexdigest(), 'stages': {}}
    try:
        with Database().connect(preparation=True) as conn:
            existing = conn.execute("SELECT nspname FROM pg_namespace WHERE nspname IN ('baseline','shop')").fetchall()
            if existing and not reset:
                raise RuntimeError('Схемы baseline/shop уже существуют. Для замены только демонстрационных данных нужен явный prepare --reset-demo.')
            if reset:
                assert_reset_allowed(conn)
                # Identifiers are fixed; never reset pilot, public or another database.
                conn.execute('DROP SCHEMA IF EXISTS shop CASCADE')
                conn.execute('DROP SCHEMA IF EXISTS baseline CASCADE')
            for schema in ('baseline', 'shop'):
                apply_template(conn, 'schema.sql', schema)
                apply_template(conn, 'foreign_keys.sql', schema)
            seed(conn, catalog, stores, customers, orders)
            for table, columns in TABLES.items():
                conn.execute(sql.SQL('INSERT INTO shop.{} SELECT * FROM baseline.{}').format(sql.Identifier(table), sql.Identifier(table)))
            baseline, before = fingerprint(conn, 'baseline'), fingerprint(conn, 'shop')
            if baseline != before:
                raise RuntimeError('Ordinary shop copy differs from baseline.')
            result['stages']['ordinary_copy'] = {'baseline': baseline, 'shop': before, 'equal': True}
            result['baseline_ordinary_before'] = ordinary_baseline(conn)
            # The coordinator's separate Citus connection must see the source schema
            # when it adds local reference placements. Preserve the checked ordinary
            # source as a committed first stage; distribution is the next transaction.
            conn.commit()
            result['ordinary_stage_committed'] = True
            write_json(directory / 'migration.json', result)
            conn.execute('SET LOCAL citus.enable_local_execution=off')
            conn.execute("SET LOCAL citus.multi_shard_modify_mode='sequential'")
            constraints = conn.execute("SELECT c.relname,co.conname FROM pg_constraint co JOIN pg_class c ON c.oid=co.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='shop' AND co.contype='f'").fetchall()
            for constraint in constraints:
                conn.execute(sql.SQL('ALTER TABLE shop.{} DROP CONSTRAINT {}').format(sql.Identifier(constraint['relname']), sql.Identifier(constraint['conname'])))
            for table in REFERENCES:
                conn.execute('SELECT create_reference_table(%s)', ('shop.' + table,))
            conn.execute('SET LOCAL citus.shard_count=16')
            for table in DISTRIBUTED:
                conn.execute("SELECT create_distributed_table(%s,'store_id',colocate_with => %s)", ('shop.' + table, 'none' if table == 'stores' else 'shop.stores'))
            apply_template(conn, 'foreign_keys.sql', 'shop')
            after = fingerprint(conn, 'shop')
            if baseline != after:
                raise RuntimeError('Distributed shop differs from the preserved ordinary baseline.')
            result['stages']['distributed'] = {'shop': after, 'equal_to_baseline': True}
            result['baseline_ordinary_after'] = ordinary_baseline(conn)
            result['invariants'] = {s: invariant_counts(conn, s) for s in ('baseline', 'shop')}
            for table in TABLES:
                conn.execute(sql.SQL('ANALYZE shop.{}').format(sql.Identifier(table)))
            result['plans'] = plans(conn, directory)
            result['foreign_keys'] = len(constraints)
            result['versions'] = conn.execute("SELECT current_setting('server_version') AS postgres,citus_version() AS citus").fetchone()
        result['success'] = True
        print('Preparation and migration passed. Evidence: ' + str(directory))
        return directory
    except Exception as exc:
        result['error_type'] = type(exc).__name__
        # SQL errors may contain supplied values, but never credential/DSN dumps.
        result['error'] = str(exc)
        raise
    finally:
        write_json(directory / 'migration.json', result)
