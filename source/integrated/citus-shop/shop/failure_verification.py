"""Independent data evidence for the explicitly invoked A7 experiment."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from typing import Any, Sequence

from .migration import TABLES, KEYS

TABLE_NAMES = {f"{schema}.{table}" for schema in ("shop", "baseline") for table in TABLES} | {"pilot.probe", "pilot.persistence_probe"}
INVARIANTS = {"orders_without_customer", "items_without_order", "items_without_product", "empty_orders"}


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def _hash(values):
    return hashlib.sha256((_json(values) + '\n').encode()).hexdigest()


def _new_rows(orders):
    result: dict[str, dict[str, str]] = {'shop.orders': {}, 'shop.order_items': {}}
    total = Decimal(0)
    for order in orders:
        sid, oid = order['store_id'], order['order_id']
        key = _json([sid, oid])
        if key in result['shop.orders']:
            raise ValueError('Duplicate order in confirmation ledger')
        created = datetime.fromisoformat(order['created_at'].replace('Z', '+00:00'))
        if created.tzinfo is None:
            raise ValueError('Order timestamp requires timezone')
        result['shop.orders'][key] = _hash([sid, oid, order['customer_id'], order['status'], created.astimezone(timezone.utc).isoformat()])
        order_total = Decimal(0)
        if not order['items']:
            raise ValueError('Confirmed order has no items')
        for item in order['items']:
            item_key = _json([sid, oid, item['line_no']])
            if item_key in result['shop.order_items']:
                raise ValueError('Duplicate order line in confirmation ledger')
            price = Decimal(item['unit_price'])
            amount = price * item['quantity']
            if amount != Decimal(item['line_total']):
                raise ValueError('Confirmed line total does not match quantity and price')
            result['shop.order_items'][item_key] = _hash([sid, oid, item['line_no'], item['product_id'], item['title'], item['quantity'], format(price, '.2f')])
            order_total += amount
        if order_total != Decimal(order['total']):
            raise ValueError('Confirmed order total does not match its lines')
        total += order_total
    return result, total


def compare(before, after, expected_orders=()):
    """Reconcile all old rows and exactly the separately confirmed new orders."""
    errors = []
    for label, data in (("before", before), ("after", after)):
        if data.get('format_version') != 1 or set(data.get('tables', {})) != TABLE_NAMES:
            errors.append(f'{label}: incomplete or unsupported snapshot')
        if not data.get('placements'):
            errors.append(f'{label}: missing placement evidence')
        for schema in ('shop', 'baseline'):
            checks = data.get('invariants', {}).get(schema, {})
            if set(checks) != INVARIANTS or any(value != 0 for value in checks.values()):
                errors.append(f'{label}: {schema} relationship checks failed or are incomplete')
        if set(data.get('revenue', {})) != {'shop', 'baseline'}:
            errors.append(f'{label}: missing independent sums')
    if errors:
        return {'success': False, 'errors': errors}
    try:
        additions, total = _new_rows(expected_orders)
    except (KeyError, ValueError, TypeError, ArithmeticError) as exc:
        return {'success': False, 'errors': [str(exc)]}
    for table, evidence in before['tables'].items():
        current = after.get('tables', {}).get(table, {}).get('rows', {})
        for key, digest in evidence['rows'].items():
            if current.get(key) != digest:
                errors.append(f'{table}: changed or missing old row {key}')
        expected = additions.get(table, {})
        actual = {key: digest for key, digest in current.items() if key not in evidence['rows']}
        if actual != expected:
            errors.append(f'{table}: new rows differ from confirmation ledger')
    if before['placements'] != after['placements']:
        errors.append('Citus placement metadata changed during an outage-only experiment')
    try:
        if Decimal(before['revenue']['baseline']) != Decimal(after['revenue']['baseline']):
            errors.append('baseline: independent sum changed')
        if Decimal(after['revenue']['shop']) != Decimal(before['revenue']['shop']) + total:
            errors.append('shop: independent sum does not match confirmed new orders')
    except (ArithmeticError, TypeError):
        errors.append('Invalid independent sum')
    return {'success': not errors, 'errors': errors, 'confirmed_order_count': len(expected_orders), 'confirmed_revenue': format(total, '.2f')}


PROBES = {'coordinator', 'affected_catalog', 'unaffected_catalog', 'affected_order', 'unaffected_order', 'analytics'}


def _all_ok(cycle):
    probes = cycle.get('probes', {})
    return set(probes) == PROBES and all(probe.get('ok') is True for probe in probes.values())


def validate_run(report):
    """Validate observed outcome, independently of orchestration's happy path."""
    errors = list(report.get('errors', []))
    cycles = report.get('cycles', [])
    if not any(c.get('phase') == 'before' and _all_ok(c) for c in cycles):
        errors.append('No successful baseline probe cycle')
    outage_seen = False
    for cycle in cycles:
        if cycle.get('phase') == 'outage':
            probes = cycle.get('probes', {})
            if set(probes) == PROBES and all(probes[n].get('ok') is True for n in ('coordinator', 'unaffected_catalog', 'unaffected_order')) and all(probes[n].get('ok') is False for n in ('affected_catalog', 'affected_order', 'analytics')):
                outage_seen = True
    if not outage_seen:
        errors.append('No observed partial outage with working unaffected-store queries')
    recovery = [c for c in cycles if c.get('phase') == 'recovery']
    if len(recovery) < 3 or not all(_all_ok(c) for c in recovery[-3:]):
        errors.append('Recovery requires three consecutive successful cycles')
    controls = report.get('controls', [])
    stops = [e for e in controls if e.get('action') == 'stop' and e.get('ok')]
    starts = [e for e in controls if e.get('action') == 'start' and e.get('ok')]
    write = report.get('new_order_request', {})
    if not stops or not starts or not write.get('ok') or not report.get('confirmed_orders'):
        errors.append('Missing confirmed stop, start, or new order')
    elif not (stops[0]['finished_monotonic'] <= write['started_monotonic'] <= write['finished_monotonic'] <= starts[0]['started_monotonic']):
        errors.append('New order was not confirmed during the stopped interval')
    if report.get('restored') is not True:
        errors.append('Worker restoration is not verified')
    if report.get('comparison', {}).get('success') is not True:
        errors.append('Independent data reconciliation failed or is missing')
    return {'success': not errors, 'errors': errors}


def snapshot(database=None):
    """Read a complete before/after manifest; never seeds or changes database rows.

    Stop other writers while taking the boundary snapshot. Each row has its
    composite primary key and a SHA256 over every value in a canonical order.
    """
    from psycopg import sql
    from .db import Database
    from .migration import serial

    observed = datetime.now(timezone.utc).isoformat()
    result: dict[str, Any] = {'format_version': 1, 'observed_at': observed, 'tables': {}, 'revenue': {}, 'invariants': {}}
    definitions: dict[str, tuple[Sequence[str], Sequence[str]]] = {f'{schema}.{table}': (columns, KEYS[table].split(','))
                   for schema in ('shop', 'baseline') for table, columns in TABLES.items()}
    definitions['pilot.probe'] = (('store_id', 'sample_id', 'amount_cents', 'payload'), ('store_id', 'sample_id'))
    definitions['pilot.persistence_probe'] = (('store_id', 'probe_name', 'nonce'), ('store_id', 'probe_name'))
    with (database or Database()).connect(preparation=True) as conn:
        conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        for relation, (columns, keys) in definitions.items():
            schema, table = relation.split('.')
            query = sql.SQL('SELECT {} FROM {}.{} ORDER BY {}').format(
                sql.SQL(',').join(map(sql.Identifier, columns)), sql.Identifier(schema), sql.Identifier(table),
                sql.SQL(',').join(map(sql.Identifier, keys)))
            rows, digest = {}, hashlib.sha256()
            for row in conn.execute(query):
                values = [serial(row[column]) for column in columns]
                encoded = (_json(values) + '\n').encode()
                key = _json([serial(row[column]) for column in keys])
                rows[key] = hashlib.sha256(encoded).hexdigest()
                digest.update(encoded)
            result['tables'][relation] = {'rows': rows, 'count': len(rows), 'sha256': digest.hexdigest()}
        for schema in ('shop', 'baseline'):
            result['revenue'][schema] = serial(conn.execute(sql.SQL('SELECT coalesce(sum(quantity*unit_price),0) AS total FROM {}.order_items').format(sql.Identifier(schema))).fetchone()['total'])
            queries = {
                'orders_without_customer': 'SELECT count(*) AS n FROM {s}.orders o LEFT JOIN {s}.customers c USING(store_id,customer_id) WHERE c.customer_id IS NULL',
                'items_without_order': 'SELECT count(*) AS n FROM {s}.order_items i LEFT JOIN {s}.orders o USING(store_id,order_id) WHERE o.order_id IS NULL',
                'items_without_product': 'SELECT count(*) AS n FROM {s}.order_items i LEFT JOIN {s}.products p USING(store_id,product_id) WHERE p.product_id IS NULL',
                'empty_orders': 'SELECT count(*) AS n FROM {s}.orders o WHERE NOT EXISTS (SELECT 1 FROM {s}.order_items i WHERE i.store_id=o.store_id AND i.order_id=o.order_id)',
            }
            result['invariants'][schema] = {name: conn.execute(query.format(s=schema)).fetchone()['n'] for name, query in queries.items()}
        result['placements'] = conn.execute('''
            SELECT ns.nspname AS schema,c.relname AS table,p.placementid,p.shardid,p.groupid,
                   n.nodename AS worker,n.nodeport,n.isactive,n.noderole,part.partmethod,part.colocationid
            FROM pg_dist_placement p JOIN pg_dist_shard s USING(shardid)
            JOIN pg_class c ON c.oid=s.logicalrelid JOIN pg_namespace ns ON ns.oid=c.relnamespace
            JOIN pg_dist_node n USING(groupid) JOIN pg_dist_partition part ON part.logicalrelid=c.oid
            WHERE ns.nspname IN ('shop','baseline','pilot')
            ORDER BY ns.nspname,c.relname,p.shardid,p.placementid,n.nodeid
        ''').fetchall()
        result['stores'] = []
        for store in conn.execute('SELECT store_id FROM shop.stores ORDER BY store_id').fetchall():
            placements = conn.execute('''
                SELECT p.shardid,n.nodename AS worker FROM pg_dist_placement p JOIN pg_dist_node n USING(groupid)
                WHERE p.shardid=get_shard_id_for_distribution_column('shop.stores'::regclass,%s::integer)
                  AND n.noderole='primary' ORDER BY n.nodename
            ''', (store['store_id'],)).fetchall()
            result['stores'].append({'store_id': store['store_id'], 'placements': placements})
        result['versions'] = conn.execute("SELECT current_setting('server_version') AS postgres,citus_version() AS citus").fetchone()
    result['finished_at'] = datetime.now(timezone.utc).isoformat()
    return result


def _save(path, value):
    from pathlib import Path
    path = Path(path)
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    temporary.replace(path)


class _Journal:
    def __init__(self, path):
        import threading
        import time
        self.path, self.lock, self.origin = path, threading.Lock(), time.monotonic()

    def write(self, value):
        with self.lock:
            with self.path.open('a') as stream:
                stream.write(_json(value) + '\n')

    def request(self, client, name, path, *, method='GET', body=None, control=False):
        import time
        event = {'name': name, 'method': method, 'path': path, 'started_at': datetime.now(timezone.utc).isoformat(),
                 'started_monotonic': time.monotonic() - self.origin}
        try:
            kwargs: dict[str, Any] = {'timeout': 60 if control else 15}
            if body is not None:
                kwargs['json'] = body
            if control:
                kwargs['headers'] = {'X-Coursework-Action': 'worker-control'}
            response = client.request(method, path, **kwargs)
            event['http_status'] = response.status_code
            try:
                event['response'] = response.json()
            except ValueError:
                event['response'] = None
            event['ok'] = 200 <= response.status_code < 300 and isinstance(event['response'], dict)
        except Exception as exc:
            event.update(ok=False, error_type=type(exc).__name__)
        event['finished_at'] = datetime.now(timezone.utc).isoformat()
        event['finished_monotonic'] = time.monotonic() - self.origin
        event['duration_ms'] = round(1000 * (event['finished_monotonic'] - event['started_monotonic']), 3)
        self.write(event)
        return event


def _require(event, description):
    if not event['ok']:
        raise RuntimeError(description + ' failed; see probes.jsonl')
    return event['response']


def _cycle(client, journal, endpoints, phase, expected):
    from concurrent.futures import ThreadPoolExecutor
    started = datetime.now(timezone.utc).isoformat()
    with ThreadPoolExecutor(max_workers=len(endpoints)) as pool:
        futures = {name: pool.submit(journal.request, client, name, path) for name, path in endpoints.items()}
        probes = {name: future.result() for name, future in futures.items()}
    for name, event in probes.items():
        if event['ok'] and name in expected and event['response'] != expected[name]:
            event['ok'] = False
            event['validation_error'] = 'Response changed from independently saved baseline'
    cycle = {'phase': phase, 'started_at': started, 'finished_at': datetime.now(timezone.utc).isoformat(), 'probes': probes}
    journal.write({'kind': 'cycle', **cycle})
    return cycle


def _timings(cycles, controls):
    start_events = [e for e in controls if e['action'] == 'start' and e['ok']]
    returned = start_events[0]['started_monotonic'] if start_events else None
    result = {}
    for name in sorted(PROBES):
        events = [c['probes'][name] for c in cycles if name in c['probes']]
        failures = [e for e in events if not e['ok']]
        recovery = [c['probes'][name] for c in cycles if c['phase'] == 'recovery']
        consecutive, stable = 0, None
        for event in recovery:
            consecutive = consecutive + 1 if event['ok'] else 0
            if consecutive == 3:
                stable = event['finished_monotonic']
                break
        first_recovered = next((e for e in events if e['ok'] and failures and e['started_monotonic'] > failures[-1]['started_monotonic']), None)
        result[name] = {'observed_unavailable_s': first_recovered['finished_monotonic'] - failures[0]['finished_monotonic'] if first_recovered and failures else None,
                        'first_recovered_response_s': first_recovered['finished_monotonic'] if first_recovered else None,
                        'failed_attempts': len(failures), 'probe_attempts': len(events),
                        'first_failed_response_s': failures[0]['finished_monotonic'] if failures else None,
                        'last_failed_response_s': failures[-1]['finished_monotonic'] if failures else None,
                        'stable_success_s': stable,
                        'return_to_stable_success_s': stable - returned if stable is not None and returned is not None else None}
    return result


def run(base_url, *, worker='worker-1', hold_seconds=12, output=None, extra_orders=None):
    """Explicit live experiment. Stops one worker and always attempts its return.

    This public operation is never called by the regular integration test suite.
    """
    import time
    from pathlib import Path
    from urllib.parse import urlparse
    import httpx
    from .db import ROOT

    parsed = urlparse(base_url)
    if parsed.scheme != 'http' or parsed.hostname not in {'127.0.0.1', 'localhost', '::1'} or parsed.username or parsed.password or parsed.path not in ('', '/') or parsed.query or parsed.fragment:
        raise ValueError('Use the local HTTP server base URL without credentials or a path')
    if worker not in ('worker-1', 'worker-2', 'worker-3'):
        raise ValueError('Select a prepared worker')
    if not 1 <= hold_seconds <= 120:
        raise ValueError('hold-seconds must be between 1 and 120')
    directory = Path(output) if output else ROOT / 'evidence' / ('failure-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ'))
    directory.mkdir(parents=True, exist_ok=False)
    journal = _Journal(directory / 'probes.jsonl')
    report = {'format_version': 1, 'worker': worker, 'base_url': base_url, 'started_at': datetime.now(timezone.utc).isoformat(),
              'success': False, 'errors': [], 'cycles': [], 'controls': [], 'confirmed_orders': [], 'restored': False,
              'probe_timeout_seconds': 15, 'control_timeout_seconds': 60, 'cycle_gap_seconds': 1, 'hold_seconds': hold_seconds,
              'snapshot_files': {'before': 'before.json', 'after': 'after.json'}, 'ui_verified': False}
    stop_attempted, before, endpoints = False, None, None
    expected: dict[str, Any] = {}
    with httpx.Client(base_url=base_url, follow_redirects=False, trust_env=False) as client:
        def control(action):
            event = journal.request(client, action, f'/api/workers/{worker}/{action}', method='POST', body={}, control=True)
            event['action'] = action
            if event['ok']:
                payload = event['response']
                event['ok'] = payload.get('service') == worker and payload.get('action') == action and payload.get('status') in ('completed', 'unchanged')
            report['controls'].append(event)
            journal.write({'kind': 'control', **event})
            return event

        def collect(phase):
            cycle = _cycle(client, journal, endpoints, phase, expected)
            report['cycles'].append(cycle)
            return cycle

        try:
            workers = _require(journal.request(client, 'workers_before', '/api/workers'), 'Worker preflight')['workers']
            selected = next((w for w in workers if w['service'] == worker), None)
            if not selected or selected.get('sql_ready') is not True:
                raise RuntimeError('Selected worker must be SQL-ready before the experiment')
            before = snapshot()
            _save(directory / 'before.json', before)
            affected = next((s for s in before['stores'] if len(s['placements']) == 1 and s['placements'][0]['worker'] == worker), None)
            unaffected = next((s for s in before['stores'] if len(s['placements']) == 1 and s['placements'][0]['worker'] != worker), None)
            if not affected or not unaffected:
                raise RuntimeError('Need stores with one actual placement on different workers')
            sid, other = affected['store_id'], unaffected['store_id']
            report['stores'] = {'affected': affected, 'unaffected': unaffected}
            order_ids = {}
            for label, store_id in (('affected', sid), ('unaffected', other)):
                orders = _require(journal.request(client, label + '_orders', f'/api/stores/{store_id}/orders'), 'Existing-order selection')['orders']
                if not orders:
                    raise RuntimeError('Control store must have a previously confirmed order')
                order_ids[label] = orders[0]['order_id']
            endpoints = {'coordinator': '/api/health', 'affected_catalog': f'/api/stores/{sid}/products',
                         'unaffected_catalog': f'/api/stores/{other}/products',
                         'affected_order': f'/api/stores/{sid}/orders/{order_ids["affected"]}',
                         'unaffected_order': f'/api/stores/{other}/orders/{order_ids["unaffected"]}', 'analytics': '/api/analytics'}
            first = collect('before')
            if not _all_ok(first):
                raise RuntimeError('Baseline probes failed')
            expected = {name: event['response'] for name, event in first['probes'].items() if name != 'analytics'}
            customers = _require(journal.request(client, 'customers_before', f'/api/stores/{other}/customers'), 'Customer selection')['customers']
            products = expected['unaffected_catalog']['products']
            if not customers or len(products) < 2:
                raise RuntimeError('Need a customer and two products for a real order')
            body = {'customer_id': customers[0]['customer_id'], 'items': [{'product_id': products[0]['product_id'], 'quantity': 2}, {'product_id': products[1]['product_id'], 'quantity': 1}]}
            report['new_order_input'] = body
            stop_attempted = True  # Even a lost control response requires restoration.
            _require(control('stop'), 'Worker stop')
            stopped = _require(journal.request(client, 'workers_stopped', '/api/workers'), 'Stopped worker observation')
            if not any(w['service'] == worker and w.get('sql_ready') is False and w.get('state') != 'running' for w in stopped['workers']):
                raise RuntimeError('Worker stop is not independently observed')
            deadline = time.monotonic() + hold_seconds
            collect('outage')
            created = journal.request(client, 'new_order', f'/api/stores/{other}/orders', method='POST', body=body)
            report['new_order_request'] = created
            order = _require(created, 'New order during outage')
            report['confirmed_orders'].append(order)
            read = _require(journal.request(client, 'new_order_read', f'/api/stores/{other}/orders/{order["order_id"]}'), 'Read confirmed order')
            if read != order:
                raise RuntimeError('Created order differs from public reread')
            while time.monotonic() < deadline:
                time.sleep(min(1, max(0, deadline - time.monotonic())))
                collect('outage')
            _require(control('start'), 'Worker return')
            deadline, stable = time.monotonic() + 90, 0
            while time.monotonic() < deadline and stable < 3:
                stable = stable + 1 if _all_ok(collect('recovery')) else 0
                if stable < 3:
                    time.sleep(1)
            if stable < 3:
                raise RuntimeError('Worker did not reach three successful recovery cycles')
        except BaseException as exc:
            report['errors'].append(f'{type(exc).__name__}: {exc}')
        finally:
            if stop_attempted:
                try:
                    _require(control('start'), 'Finally: worker return')
                    # API control success alone is insufficient: independently observe SQL readiness.
                    deadline = time.monotonic() + 60
                    while time.monotonic() < deadline:
                        observed = journal.request(client, 'workers_final', '/api/workers')
                        if observed['ok'] and any(w['service'] == worker and w.get('sql_ready') is True for w in observed['response'].get('workers', [])):
                            report['restored'] = True
                            break
                        time.sleep(1)
                    if not report['restored']:
                        report['errors'].append('Finally: worker SQL readiness was not restored')
                except BaseException as exc:
                    report['errors'].append(f'Restoration failed ({type(exc).__name__}); use the public worker start operation')
            if before is not None:
                if extra_orders is not None:
                    try:
                        additional = json.loads(Path(extra_orders).read_text())
                        if not isinstance(additional, list):
                            raise ValueError('extra-orders must contain a JSON list of confirmed order objects')
                        report['confirmed_orders'].extend(additional)
                        report['extra_orders_file'] = str(extra_orders)
                    except (OSError, ValueError) as exc:
                        report['errors'].append(f'Extra-order ledger failed ({type(exc).__name__})')
                try:
                    after = snapshot()
                    _save(directory / 'after.json', after)
                    report['comparison'] = compare(before, after, report['confirmed_orders'])
                except BaseException as exc:
                    report['errors'].append(f'Final snapshot failed ({type(exc).__name__})')
            report['timings'] = _timings(report['cycles'], report['controls'])
            report['finished_at'] = datetime.now(timezone.utc).isoformat()
            verdict = validate_run(report)
            report['success'], report['errors'] = verdict['success'], verdict['errors']
            _save(directory / 'orders.json', report['confirmed_orders'])
            _save(directory / 'report.json', report)
    return report, directory


def main(argv=None):
    import argparse
    from pathlib import Path
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--run', action='store_true', help='Explicitly stop and return one worker; writes a real order')
    mode.add_argument('--snapshot', type=Path, help='Read-only SQL snapshot to a new JSON file')
    mode.add_argument('--compare', nargs=2, type=Path, metavar=('BEFORE', 'AFTER'), help='Offline comparison of two snapshots')
    parser.add_argument('--orders', type=Path, help='JSON list of confirmed GET order objects for offline comparison')
    parser.add_argument('--extra-orders', type=Path, help='Additional confirmed UI orders; read at final reconciliation of --run')
    parser.add_argument('--base-url', default='http://127.0.0.1:8000')
    parser.add_argument('--worker', default='worker-1')
    parser.add_argument('--hold-seconds', type=float, default=12)
    parser.add_argument('--output', type=Path, help='New experiment directory, or comparison JSON output')
    args = parser.parse_args(argv)
    if args.snapshot:
        if args.snapshot.exists():
            parser.error('Snapshot destination already exists; choose a new path')
        _save(args.snapshot, snapshot())
        print(args.snapshot)
        return 0
    if args.compare:
        orders = json.loads(args.orders.read_text()) if args.orders else []
        before, after = (json.loads(p.read_text()) for p in args.compare)
        result = compare(before, after, expected_orders=orders)
        if args.output:
            if args.output.exists():
                parser.error('Comparison destination already exists; choose a new path')
            _save(args.output, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result['success'] else 1
    import signal
    def interrupted(signum, frame):
        raise KeyboardInterrupt('Termination requested')
    signal.signal(signal.SIGTERM, interrupted)
    result, directory = run(args.base_url, worker=args.worker, hold_seconds=args.hold_seconds, output=args.output, extra_orders=args.extra_orders)
    print(json.dumps({'success': result['success'], 'evidence': str(directory), 'errors': result['errors']}, ensure_ascii=False, indent=2))
    return 0 if result['success'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
