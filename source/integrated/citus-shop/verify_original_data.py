"""Audit the original A3 dataset separately from every later A4 order."""
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from psycopg import sql
from shop.db import Database,ROOT
from shop.migration import TABLES,KEYS,serial


def main():
    clones=sorted((ROOT.parent/'citus-operations/evidence').glob('clone-*/clone.json'))
    if not clones: raise RuntimeError('The original clone manifest is required.')
    expected=json.loads(clones[-1].read_text())['before']
    # This acceptance fixture is precisely A3: baseline plus its recorded web order.
    if expected['shop']['orders']['rows']!=9601: raise RuntimeError('This audit expects the preserved A3 fixture of 9601 orders.')
    pilot_expected=json.loads((ROOT/'evidence/order-queue-integration/checks.json').read_text())['before']['pilot']
    report={'checks':{},'original_data':{},'pilot':{}}
    with Database().connect(preparation=True) as conn:
        assert conn.info.port==59432,'Only the isolated A4 lab may be audited.'
        original={(r['store_id'],r['order_id']) for r in conn.execute('SELECT store_id,order_id FROM baseline.orders')}
        from uuid import UUID
        original.add((1,UUID('ef931510-4247-43e0-9d41-020a0ca3ac87')))
        all_orders=set(); headers={}; lines={}
        for schema in ('baseline','shop'):
            result={}
            for table,columns in TABLES.items():
                query=sql.SQL('SELECT {} FROM {}.{} ORDER BY ').format(sql.SQL(',').join(map(sql.Identifier,columns)),sql.Identifier(schema),sql.Identifier(table))+sql.SQL(KEYS[table])
                rows=conn.execute(query).fetchall()
                if schema=='shop' and table=='orders':
                    headers={(r['store_id'],r['order_id']):r for r in rows}; all_orders=set(headers)
                if schema=='shop' and table=='order_items':
                    for r in rows: lines.setdefault((r['store_id'],r['order_id']),[]).append(r)
                if schema=='shop' and table in ('orders','order_items'): rows=[r for r in rows if (r['store_id'],r['order_id']) in original]
                digest=hashlib.sha256()
                for row in rows: digest.update((json.dumps([serial(row[column]) for column in columns],ensure_ascii=False,separators=(',',':'))+'\n').encode())
                result[table]={'rows':len(rows),'sha256':digest.hexdigest()}
                if table=='order_items': result['revenue']=serial(sum((r['quantity']*r['unit_price'] for r in rows),Decimal('0')))
            report['original_data'][schema]=result
            report['checks'][schema+'_matches_initial_clone']=result==expected[schema]
        for table in pilot_expected:
            rows=[r['row'] for r in conn.execute(sql.SQL('SELECT to_jsonb(t) AS row FROM pilot.{} t ORDER BY to_jsonb(t)::text').format(sql.Identifier(table)))]
            report['pilot'][table]={'rows':len(rows),'sha256':hashlib.sha256(json.dumps(rows,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()}
        report['checks']['pilot_matches_original']=report['pilot']==pilot_expected
        receipts=conn.execute('SELECT * FROM shop_queue.requests').fetchall()
        guards={(r['store_id'],r['request_id']):r for r in conn.execute('SELECT * FROM shop.request_outcomes')}
        completed={(r['store_id'],r['request_id']) for r in receipts if r['status']=='completed'}
        report['checks']['every_new_order_has_one_completed_receipt']=all_orders-original==completed
        report['checks']['all_receipts_terminal']=all(r['status'] in ('completed','cancelled','expired','rejected') for r in receipts)
        receipt_ids={(r['store_id'],r['request_id']) for r in receipts}
        report['checks']['guards_match_all_receipts']=set(guards)==receipt_ids and all(
            (g:=guards.get((r['store_id'],r['request_id']))) and g['state']==r['status'] and g['fingerprint']==r['fingerprint'] and g['order_id']==r['order_id'] for r in receipts)
        mismatches=[]
        for r in receipts:
            key=(r['store_id'],r['request_id']); actual=lines.get(key,[])
            if r['status']!='completed':
                if key in headers or actual: mismatches.append(str(r['request_id']))
                continue
            expected_lines=[(i,item['product_id'],item['title'],item['quantity'],Decimal(item['unit_price'])) for i,item in enumerate(r['items'],1)]
            actual_lines=[(x['line_no'],x['product_id'],x['title'],x['quantity'],x['unit_price']) for x in actual]
            total=sum((x['quantity']*x['unit_price'] for x in actual),Decimal('0'))
            if key not in headers or headers[key]['customer_id']!=r['customer_id'] or headers[key]['status']!='new' or actual_lines!=expected_lines or total!=r['total']:
                mismatches.append(str(r['request_id']))
        report['new_content_mismatches']=mismatches
        report['checks']['new_order_contents_match_accepted_snapshots']=not mismatches
        known=set()
        for ledger in (ROOT/'evidence').glob('operations-*/verification.json'):
            for r in json.loads(ledger.read_text()).get('requests',[]):
                if 'request_id' in r: known.add((r['store_id'],UUID(r['request_id'])))
        report['checks']['externally_recorded_receipts_not_lost']=known<=receipt_ids
        report['counts']={'original_orders':len(original),'new_orders':len(all_orders-original),'all_orders':len(all_orders),'receipts':len(receipts),'receipt_states':{s:sum(r['status']==s for r in receipts) for s in ('completed','cancelled','expired','rejected')}}
    report['success']=all(report['checks'].values())
    path=ROOT/'evidence/original-data-audit.json';path.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'success':report['success'],'checks':report['checks'],'counts':report['counts'],'evidence':str(path)},ensure_ascii=False,indent=2))
    if not report['success']: raise AssertionError('Original dataset audit failed')


if __name__=='__main__': main()
