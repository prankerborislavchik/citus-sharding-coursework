"""Read-only final ledger reconciliation, including one witnessed browser order."""
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import json,sys,time,httpx,os
from shop.db import Database,ROOT
from shop.failure_verification import snapshot,compare
from shop.order_queue import _canonical
from psycopg.conninfo import make_conninfo
OBS=ROOT.parent/'citus-observability';sys.path.insert(0,str(OBS))
from observer.config import Settings
from observer.store import Store
from observer.domain import QUEUE_COLUMNS
LAB=ROOT.parent/'citus-integrated';E=LAB/'evidence'
first=json.loads((E/'integrated-20261023T114557Z/report.json').read_text())
main=json.loads((E/'integrated-20261023T115636Z/report.json').read_text())
ui=json.loads((E/'ui-order.json').read_text())
report={'started_at':datetime.now(timezone.utc).isoformat(),'checks':[]}
def save():(E/'final-ledger.json').write_text(json.dumps(report,ensure_ascii=False,default=str,indent=2)+'\n')
def check(name,result,detail=None):
 report['checks'].append({'name':name,'passed':bool(result),'detail':detail});save();print(('PASS ' if result else 'FAIL ')+name,flush=True)
 if not result:raise AssertionError(name)
try:
 orders=first['orders']+main['orders']+[ui['order']]
 check('all confirmed order IDs are unique',len({o['order_id'] for o in orders})==len(orders))
 receipt=ui['receipt'];order=ui['order'];key=receipt['request_id']
 check('browser witnessed intent matches immutable receipt',receipt['store_id']==1 and receipt['customer_id']==1 and receipt['total']=='9.99' and len(receipt['items'])==1 and receipt['items'][0]['product_id']==1 and receipt['items'][0]['quantity']==1 and receipt['items'][0]['unit_price']=='9.99' and receipt['status']=='completed')
 expected=[{k:i[k] for k in ('product_id','quantity','title','unit_price','line_total')} for i in receipt['items']]
 actual=[{k:i[k] for k in ('product_id','quantity','title','unit_price','line_total')} for i in order['items']]
 check('browser receipt equals actual final order',order['order_id']==key and order['store_id']==receipt['store_id'] and order['customer_id']==receipt['customer_id'] and order['total']==receipt['total'] and actual==expected)
 db=Database()
 with db.connect(preparation=True) as c:
  source={str(r['request_id']):r for r in c.execute('SELECT * FROM shop_queue.requests').fetchall()}
  outcomes={str(r['request_id']):r for r in c.execute('SELECT * FROM shop.request_outcomes').fetchall()}
 body={'customer_id':1,'items':[{'product_id':1,'quantity':1}],'expected_total':'9.99'}
 fingerprint=_canonical(1,body['customer_id'],body['items'],body['expected_total'])[0]
 check('browser durable outcome and fingerprint',source[key]['fingerprint']==outcomes[key]['fingerprint']==fingerprint and source[key]['status']==outcomes[key]['state']=='completed' and str(outcomes[key]['order_id'])==key)
 all_receipts=first['receipts']+main['receipts']+[{'id':key}]
 check('every source receipt belongs to a retained acceptance attempt or browser witness',set(source)=={r['id'] for r in all_receipts},len(source))
 check('all source final outcomes match local receipt projection',set(source)==set(outcomes) and all(source[k]['status']==outcomes[k]['state'] and source[k]['order_id']==outcomes[k]['order_id'] for k in source))
 before=json.loads((E/'integrated-20261023T114557Z/before.json').read_text());after=snapshot(db)
 (E/'final-after.json').write_text(json.dumps(after,default=str))
 # Topology intentionally changed 2->3->2. Compare every business row and sum
 # against the initial pre-acceptance snapshot, while retaining both placements.
 report['initial_placements']=before['placements'];report['final_placements']=after['placements']
 before['placements']=after['placements']
 verdict=compare(before,after,orders)
 check('all original business rows plus exactly all accepted final orders',verdict['success'],verdict)
 source_before=json.loads((E/'source-before.json').read_text())
 env=Path(os.environ['CITUS_SOURCE_ENV'])
 values=dict(l.split('=',1) for l in env.read_text().splitlines() if '=' in l and not l.startswith('#'))
 original=Database(make_conninfo(host='127.0.0.1',port=56432,dbname='citus_pilot',user='postgres',password=values['POSTGRES_PASSWORD'],connect_timeout=10))
 original_after=snapshot(original)
 (E/'source-final-after.json').write_text(json.dumps(original_after,default=str))
 result=compare(source_before,original_after,[])
 check('original A3 rows and placements remain unchanged',result['success'],result)
 store=Store(Settings.load());deadline=time.monotonic()+60
 while True:
  with store.connect() as c:history={str(r['request_id']):r for r in c.execute('SELECT '+','.join(QUEUE_COLUMNS)+' FROM observation.queue_requests').fetchall()}
  matched=all(k in history and all(history[k][f]==r[f] for f in QUEUE_COLUMNS) for k,r in source.items())
  if matched or time.monotonic()>deadline:break
  time.sleep(2)
 check('final current source projections agree with independent retained history',matched,{'source':len(source),'history':len(history),'retained_extra':len(set(history)-set(source))})
 accepted=receipt['accepted_at'];candidate=[]
 for line in (OBS/'state/requests.jsonl').read_text().splitlines():
  r=json.loads(line)
  if r.get('method')=='POST' and r.get('path')=='/api/stores/1/requests' and r.get('status')==202 and datetime.fromisoformat(r['started_at'])<=datetime.fromisoformat(accepted)<=datetime.fromisoformat(r['finished_at']):candidate.append(r)
 check('browser single HTTP202 spans receipt acceptance',len(candidate)==1)
 with store.connect() as c:r=c.execute('SELECT observation_id,route,status FROM observation.requests WHERE observation_id=%s',(candidate[0]['observation_id'],)).fetchone()
 check('browser HTTP202 recorded independently',r is not None and r['status']==202 and r['route']=='/api/stores/{sid}/requests')
 report.update(success=True,finished_at=datetime.now(timezone.utc).isoformat(),orders=orders,receipt_status_counts={s:sum(r['status']==s for r in source.values()) for s in sorted({r['status'] for r in source.values()})},browser_http_observation_id=candidate[0]['observation_id'])
 save()
except BaseException as exc:
 report.update(success=False,error_type=type(exc).__name__,error=str(exc));save();raise
