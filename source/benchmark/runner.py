"""Closed-loop SQL load; capture every attempt and verify outside the timers."""
from __future__ import annotations
from contextlib import contextmanager
import csv
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from psycopg import sql
from environment import observe
from database import (connect, guard, TABLES, fingerprint, invariant_counts,
                      RECENT, AGGREGATE, write_json)
from process_clients import PROTOCOL, ProcessClients

COLUMNS = ['run_id','client_id','sequence','phase','latency_ms','status','error','order_id']
BENCH_DATE = datetime(2030, 1, 1, tzinfo=timezone.utc)

@dataclass(frozen=True)
class OrderInput:
    sequence: int
    store: int
    customer: int
    order_id: str
    created_at: datetime
    products: tuple[int, int]
    quantities: tuple[int, int] = (1, 2)


def inputs(conn: Any, count: int, namespace: str) -> list[OrderInput]:
    products = [r['product_id'] for r in conn.execute('SELECT product_id FROM shop.products WHERE store_id=1 ORDER BY product_id')]
    return [OrderInput(i, i % 32 + 1, i % 50 + 1,
            str(uuid5(NAMESPACE_URL, f'coursework-benchmark/{namespace}/{i}')),
            BENCH_DATE + timedelta(seconds=i), (products[i % len(products)], products[(i+7) % len(products)])) for i in range(count)]


def execute_order(conn: Any, item: OrderInput) -> None:
    with conn.transaction():
        if not conn.execute('SELECT 1 FROM shop.stores WHERE store_id=%s', (item.store,)).fetchone():
            raise ValueError('store not found')
        if not conn.execute('SELECT 1 FROM shop.customers WHERE store_id=%s AND customer_id=%s', (item.store,item.customer)).fetchone():
            raise ValueError('customer not found')
        rows = conn.execute('SELECT product_id,title,unit_price FROM shop.products WHERE store_id=%s AND product_id=ANY(%s) ORDER BY product_id FOR SHARE', (item.store,list(item.products))).fetchall()
        products = {row['product_id']: row for row in rows}
        if len(products) != 2: raise ValueError('two distinct products required')
        conn.execute("INSERT INTO shop.orders VALUES (%s,%s,%s,'new',%s)", (item.store,item.order_id,item.customer,item.created_at))
        for line, (product_id, quantity) in enumerate(zip(item.products, item.quantities), 1):
            product = products[product_id]
            conn.execute('INSERT INTO shop.order_items VALUES (%s,%s,%s,%s,%s,%s,%s)',
                         (item.store,item.order_id,line,product_id,product['title'],quantity,product['unit_price']))
    # Returning from the transaction means COMMIT has been acknowledged.


def reset(conn: Any, backend: str, orders: int) -> dict:
    guard(conn, backend)
    actual = conn.execute('SELECT count(*) AS n FROM baseline.orders').fetchone()['n']
    if actual != orders: raise RuntimeError(f'Prepare scale {orders} first; baseline has {actual}')
    with conn.transaction():
        if backend == 'citus': conn.execute("SET LOCAL citus.multi_shard_modify_mode='sequential'")
        conn.execute('TRUNCATE shop.order_items,shop.orders')
        for table in ['orders','order_items']:
            conn.execute(sql.SQL('INSERT INTO shop.{} SELECT * FROM baseline.{}').format(sql.Identifier(table),sql.Identifier(table)))
    for table in TABLES:
        conn.execute(sql.SQL('ANALYZE shop.{}').format(sql.Identifier(table)))
    expected = fingerprint(conn, 'baseline')
    if fingerprint(conn, 'shop') != expected: raise RuntimeError('Reset failed complete fingerprint comparison')
    return expected


@dataclass
class SQLClient:
    connection: Any
    backend: str
    workload: str

    @property
    def info(self):
        return self.connection.info


@contextmanager
def open_client(config, client_id):
    backend, workload = config
    with connect(backend) as connection:
        yield SQLClient(connection, backend, workload)


def prepare_client(client: SQLClient) -> None:
    # Preserve the identity check before each phase, outside its barrier/timer.
    guard(client.connection, client.backend)


def execute_input(client: SQLClient, item: OrderInput):
    if client.workload == 'insert':
        execute_order(client.connection, item)
        return None
    if client.workload == 'recent':
        return client.connection.execute(RECENT, (item.store,)).fetchall()
    return client.connection.execute(AGGREGATE).fetchall()


def phase(workload: str, pool: ProcessClients, prepared: list[OrderInput], run_id: str, name: str) -> dict:
    result = pool.phase(prepared)
    rows, responses = [], []
    # Parent aggregation and serialization occur after all clients' local ends.
    for client in result['clients']:
        client_id = client['client_id']
        for item, sample in zip(prepared[client_id::pool.clients], client['samples'], strict=True):
            rows.append({'run_id':run_id,'client_id':client_id,'sequence':item.sequence,'phase':name,
                         'latency_ms':sample['latency_ms'],'status':sample['status'],'error':sample['error'],
                         'order_id':item.order_id if workload == 'insert' else ''})
            if sample['value'] is not None:
                responses.append({'store':item.store,'rows':sample['value']})
    return {key:value for key,value in result.items() if key not in ('clients','ok')} | {
        'samples':sorted(rows,key=lambda row:row['sequence']), 'responses':responses}


def original_fingerprint(conn: Any) -> dict:
    # Temporary views expose exactly the seed rows to the existing full-value verifier.
    # The namespace is dedicated and only lives in this benchmark DB.
    conn.execute('CREATE SCHEMA IF NOT EXISTS benchmark_original')
    for table in TABLES:
        condition = ''
        if table == 'orders': condition = " WHERE created_at < '2030-01-01'"
        elif table == 'order_items': condition = " WHERE EXISTS (SELECT 1 FROM shop.orders o WHERE o.store_id=t.store_id AND o.order_id=t.order_id AND o.created_at < '2030-01-01')"
        conn.execute(sql.SQL('CREATE OR REPLACE VIEW benchmark_original.{} AS SELECT * FROM shop.{} t' + condition).format(sql.Identifier(table),sql.Identifier(table)))
    return fingerprint(conn, 'benchmark_original')


def validate(conn: Any, expected: dict, workload: str, warmup: list[OrderInput], measured: list[OrderInput], samples: list[dict]) -> dict:
    if original_fingerprint(conn) != expected: raise RuntimeError('Original rows changed during workload')
    invariants = invariant_counts(conn,'shop')
    rows = conn.execute('SELECT o.store_id,o.order_id,o.customer_id,o.created_at,o.status,i.line_no,i.product_id,i.quantity,i.title,i.unit_price FROM shop.orders o JOIN shop.order_items i USING(store_id,order_id) WHERE o.created_at >= %s ORDER BY o.store_id,o.order_id,i.line_no', (BENCH_DATE,)).fetchall()
    successful = {row['order_id'] for row in samples if row['status']=='ok'}
    added = warmup + [op for op in measured if op.order_id in successful] if workload=='insert' else []
    catalog = {(r['store_id'],r['product_id']):r for r in conn.execute('SELECT store_id,product_id,title,unit_price FROM shop.products')}
    wanted = []
    for op in added:
        for line, (product,qty) in enumerate(zip(op.products,op.quantities),1):
            p = catalog[(op.store,product)]
            wanted.append({'store_id':op.store,'order_id':op.order_id,'customer_id':op.customer,
                'created_at':op.created_at,'status':'new','line_no':line,'product_id':product,'quantity':qty,
                'title':p['title'],'unit_price':p['unit_price']})
    normalize = lambda items: sorted(json.dumps(item,sort_keys=True,default=str) for item in items)
    if normalize(rows) != normalize(wanted): raise RuntimeError('Committed orders do not match successful operations')
    if workload != 'insert':
        for store in range(1,33):
            if conn.execute(RECENT,(store,)).fetchall() != conn.execute(RECENT.replace('shop.','baseline.'),(store,)).fetchall():
                raise RuntimeError(f'Recent orders differ from baseline for store {store}')
        if conn.execute(AGGREGATE).fetchall() != conn.execute(AGGREGATE.replace('shop.','baseline.')).fetchall():
            raise RuntimeError('Aggregate result differs from baseline')
    counts = conn.execute('SELECT (SELECT count(*) FROM shop.orders) AS orders,(SELECT count(*) FROM shop.order_items) AS items').fetchone()
    return {'ok':True,'invariants':invariants,'original_fingerprint_equal':True,
            'committed_orders_equal':True,'final_orders':counts['orders'],'final_items':counts['items']}


def run(backend: str, orders: int, clients: int, workload: str, operations: int, warmup_count: int, repeat: int, output: Path, controlled: bool=False) -> dict:
    if clients not in (1,8) or workload not in ('insert','recent','aggregate'):
        raise ValueError('Unsupported workload or client count')
    if any(count < clients or count % clients for count in (operations,warmup_count)):
        raise ValueError('Measured and warmup counts must be positive multiples of clients')
    if repeat not in range(1,6): raise ValueError('Repeat must be 1..5')
    run_id = f'{backend}-{orders}-{clients}-{workload}-r{repeat}'
    directory = output/'runs'; directory.mkdir(parents=True,exist_ok=True)
    target = directory/f'{run_id}.json'
    if target.exists(): raise RuntimeError(f'Refusing to overwrite {run_id}')
    result: dict[str,Any] = {'run_id':run_id,'backend':backend,'orders':orders,'clients':clients,
        'workload':workload,'repeat':repeat,'phase':'measured','operations':operations,'warmup_operations':warmup_count,
        'generator_protocol':PROTOCOL,
        'samples_file':f'{run_id}.csv','status':'failed','validation':{'ok':False},
        'started_utc':datetime.now(timezone.utc).isoformat()}
    write_json(target,result)
    try:
        with connect(backend) as conn:
            expected = reset(conn,backend,orders)
            namespace = f'{orders}/{clients}/{workload}/{repeat}'
            warm = inputs(conn,warmup_count,namespace+'/warmup')
            measured = inputs(conn,operations,namespace+'/measured')
            if workload == 'recent':
                oracle={store:conn.execute(RECENT.replace('shop.','baseline.'),(store,)).fetchall() for store in range(1,33)}
            elif workload == 'aggregate':
                oracle={store:conn.execute(AGGREGATE.replace('shop.','baseline.')).fetchall() for store in [1]}
            else: oracle={}
        with ProcessClients(clients, open_client, execute_input, (backend,workload), prepare=prepare_client) as pool:
            warmed = phase(workload,pool,warm,run_id,'warmup')
            write_json(output/'warmups'/f'{run_id}.json',{key:value for key,value in warmed.items() if key!='responses'})
            if any(row['status']!='ok' for row in warmed['samples']):
                raise RuntimeError('Warmup failed; measured run not started')
            with observe(output,controlled) as environment:
                sampled = phase(workload,pool,measured,run_id,'measured')
            result.update(environment)
            # Compare every actual read response after its latency and series timers stop.
            read_ok=all(response['rows']==oracle[response['store'] if workload=='recent' else 1]
                        for response in warmed['responses']+sampled['responses'])
        with (directory/result['samples_file']).open('w',newline='') as stream:
            writer=csv.DictWriter(stream,fieldnames=COLUMNS);writer.writeheader();writer.writerows(sampled['samples'])
        result.update({key:value for key,value in sampled.items() if key not in ('samples','responses')})
        with connect(backend) as conn:
            result['validation'] = validate(conn,expected,workload,warm,measured,sampled['samples'])
        result['validation']['read_responses_equal']=read_ok
        if not read_ok: raise RuntimeError('Measured read result differs from baseline oracle')
        if controlled and not result['environment_ok']:
            raise RuntimeError('Background load or swap disturbed measurement; raw evidence retained')
        if controlled and not result['generator_cpu_ok']:
            raise RuntimeError('SQL generator may be CPU-bound; raw evidence retained')
        if any(row['status']!='ok' for row in sampled['samples']):
            raise RuntimeError('Measured errors recorded; run is not valid')
        result['status']='complete'
        return result
    except Exception as exc:
        result['failure'] = type(exc).__name__+': '+str(exc)
        result['validation']['ok']=False
        raise
    finally:
        write_json(target,result)
