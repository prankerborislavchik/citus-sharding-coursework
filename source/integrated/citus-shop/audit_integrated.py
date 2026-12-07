"""Verify accepted snapshots, durable decisions, history and source independence."""
from datetime import datetime,timezone
from decimal import Decimal
import hashlib,json,os,subprocess,sys,time
from pathlib import Path
from uuid import uuid4
import httpx
from shop.db import Database,ROOT
from shop import order_queue
from shop.failure_verification import snapshot,compare
OBS=ROOT.parent/'citus-observability'
sys.path.insert(0,str(OBS))
from observer.config import Settings
from observer.store import Store
from observer.domain import QUEUE_COLUMNS,operation_events
from observer.ingest import RequestRecord

path=Path(sys.argv[1]).resolve();run=json.loads(path.read_text());out=path.parent
report={'started_at':datetime.now(timezone.utc).isoformat(),'checks':[],'correlations':[]}
if '--resume-correlation' in sys.argv:
 report=json.loads((out/'integration-audit.json').read_text())
 report['checks']=[c for c in report['checks'] if c['passed']]
 for field in ('success','error_type','error','finished_at'):report.pop(field,None)
 report['resumed_at']=datetime.now(timezone.utc).isoformat()
 details=next(c['detail'] for c in report['checks'] if c['name']=='durable queue and node history matches exact source rows/events')
db=Database();store=Store(Settings.load())
def connect_source():
 deadline=time.monotonic()+60
 while True:
  try:return db.connect(preparation=True)
  except Exception as exc:
   report.setdefault("connection_retries",[]).append({"at":datetime.now(timezone.utc).isoformat(),"error_type":type(exc).__name__});save()
   if time.monotonic()>=deadline:raise
   time.sleep(1)
def save(): (out/'integration-audit.json').write_text(json.dumps(report,ensure_ascii=False,indent=2,default=str)+'\n')
def check(name,valid,detail=None):
 report['checks'].append({'name':name,'passed':bool(valid),'detail':detail});save();print(('PASS ' if valid else 'FAIL ')+name,flush=True)
 if not valid:raise AssertionError(name)
def lines(items):return sorted((i['product_id'],i['quantity'],i['title'],str(Decimal(i['unit_price']))) for i in items)
def current_history_matches():
 with connect_source() as c:
  source={str(r['request_id']):r for r in c.execute('SELECT '+','.join(QUEUE_COLUMNS)+' FROM shop_queue.requests').fetchall()}
  ops=c.execute('SELECT id,action,node,created_at,events FROM control.cluster_operations').fetchall()
 with store.connect() as c:
  history={str(r['request_id']):r for r in c.execute('SELECT '+','.join(QUEUE_COLUMNS)+' FROM observation.queue_requests').fetchall()}
  events={str(r['event_id']):r for r in c.execute("SELECT * FROM observation.events WHERE source='node-control'").fetchall()}
  worker_events=c.execute("SELECT * FROM observation.events WHERE source='worker-control'").fetchall()
 expected=operation_events(ops)
 matching=all(k in history and all(history[k][field]==row[field] for field in QUEUE_COLUMNS) for k,row in source.items())
 matching=matching and all(str(e['event_id']) in events and all(events[str(e['event_id'])][key]==e[key] for key in ('occurred_at','source','event_type','message','operation_id','metadata')) for e in expected)
 return matching,{'source_receipts':len(source),'history_receipts':len(history),'source_node_events':len(expected),'history_node_events':len(events),'worker_events':len(worker_events)}

try:
 if '--resume-correlation' not in sys.argv:
  check('functional stage completed',run.get('success') is True)
  with connect_source() as c:
   check('isolated coordinator',c.info.port==61432)
   allrows={str(r['request_id']):r for r in c.execute('SELECT * FROM shop_queue.requests').fetchall()}
   outcomes={str(r['request_id']):r for r in c.execute('SELECT * FROM shop.request_outcomes').fetchall()}
  orders={o['order_id']:o for o in run['orders']};completed=[]
  for item in run['receipts']:
   accepted=item['accepted'];body=item['body'];key=item['id'];row=allrows[key];outcome=outcomes[key]
   check('accepted intent '+key,accepted['store_id']==item['store_id'] and accepted['customer_id']==body['customer_id'] and Decimal(accepted['total'])==Decimal(body['expected_total']) and sorted((i['product_id'],i['quantity']) for i in accepted['items'])==sorted((i['product_id'],i['quantity']) for i in body['items']))
   fingerprint=order_queue._canonical(item['store_id'],body['customer_id'],body['items'],body['expected_total'])[0]
   check('durable fingerprint and outcome '+key,row['fingerprint']==outcome['fingerprint']==fingerprint and row['status']==outcome['state'] and row['order_id']==outcome['order_id'])
   if row['status']=='completed':
    completed.append(key);order=orders[key]
    check('accepted snapshot equals final order '+key,order['order_id']==accepted['request_id'] and order['store_id']==accepted['store_id'] and order['customer_id']==accepted['customer_id'] and lines(order['items'])==lines(accepted['items']) and Decimal(order['total'])==Decimal(accepted['total']) and sum(Decimal(i['line_total']) for i in order['items'])==Decimal(accepted['total']))
    check('queue timestamps preserve their meanings '+key,row['accepted_at']<=row['first_attempt_at']<=row['decided_at']<=row['resolved_at'])
   else:
    check('negative final outcome cannot create order '+key,row['status'] in ('cancelled','expired','rejected') and row['order_id'] is None and key not in orders)
  check('all new confirmed orders derive from accepted receipts',set(orders)==set(completed))
  deadline=time.monotonic()+90
  while True:
   match,details=current_history_matches()
   if match or time.monotonic()>deadline:break
   time.sleep(2)
  check('durable queue and node history matches exact source rows/events',match,details)
  with store.connect() as c:
   events=c.execute("SELECT operation_id,event_type,metadata FROM observation.events WHERE source='worker-control'").fetchall()
  for control in run['worker_controls']:
   linked=[e for e in events if e['operation_id']==control['operation_id']]
   check('worker control exact event '+control['operation_id'],len(linked)==1 and linked[0]['event_type']=='worker_'+control['action'] and linked[0]['metadata']=={'worker':control['service'],'status':control['status']})
  # Completed run IDs are immutable now; audit every HTTP record, including 503s.
  run_ids={run['run']}
  if run.get('prior_attempt'):run_ids.add(json.loads(Path(run['prior_attempt']).read_text())['run'])
  source_records={};source_raw={}
  for line in (OBS/'state/requests.jsonl').read_text().splitlines():
   raw=json.loads(line)
   if raw.get('run_id') in run_ids and raw.get('kind') in ('request','probe'):
    safe=RequestRecord.model_validate(raw).model_dump(mode='json');source_records[safe['observation_id']]=safe;source_raw[safe['observation_id']]=raw
  deadline=time.monotonic()+60
  while True:
   with store.connect() as c:
    histories={str(r['observation_id']):r['raw'] for r in c.execute('SELECT observation_id,raw FROM observation.requests WHERE run_id=ANY(%s)',(list(run_ids),)).fetchall()}
   if histories==source_records or time.monotonic()>deadline:break
   time.sleep(2)
  check('all run HTTP records including failures exactly reach independent history',bool(source_records) and histories==source_records,{'run_ids':sorted(run_ids),'source_records':len(source_records),'history_records':len(histories),'http_5xx':sum(r['status']>=500 for r in source_records.values())})
  report['negative_probe_correlations']=[]
  for probe in run['probes']:
   start=datetime.fromisoformat(probe['started_at']).timestamp()
   found=[r for r in source_raw.values() if r.get('path')==probe['path'] and r['status']==probe['status'] and start-.1<=datetime.fromisoformat(r['started_at'].replace('Z','+00:00')).timestamp()<=start+probe['duration_seconds']+.1]
   check('unretried probe links source path/time to persisted contract '+probe['path'],len(found)==1 and histories.get(found[0]['observation_id'])==source_records[found[0]['observation_id']])
   report['negative_probe_correlations'].append({'path':probe['path'],'status':probe['status'],'observation_id':found[0]['observation_id']})
  (out/'run-http-records.json').write_text(json.dumps(source_records,ensure_ascii=False,indent=2))
 
  with httpx.Client(base_url='http://127.0.0.1:8080',timeout=15,trust_env=False) as client:
   for endpoint in ('/api/health',f"/api/stores/{run['receipts'][0]['store_id']}/orders/{run['orders'][0]['order_id']}"):
    result=client.get(endpoint,headers={'X-Observation-Run':'integration-audit'})
    check('HTTP exposes correlation ID '+endpoint,result.status_code==200 and bool(result.headers.get('x-observation-id')))
    report['correlations'].append({'id':result.headers['x-observation-id'],'path':endpoint,'status':result.status_code})
 deadline=time.monotonic()+60
 while True:
  with store.connect() as c:
   correlated=c.execute('SELECT observation_id,status,route,run_id,raw FROM observation.requests WHERE observation_id=ANY(%s::uuid[])',([x['id'] for x in report['correlations']],)).fetchall()
  if len(correlated)==len(report['correlations']) or time.monotonic()>deadline:break
  time.sleep(2)
 check('response IDs correlate with exact persisted HTTP records',len(correlated)==len(report['correlations']) and all(r['run_id']=='integration-audit' and r['status']==200 and r['route']==('/api/health' if next(x['path'] for x in report['correlations'] if x['id']==str(r['observation_id']))=='/api/health' else '/api/stores/{sid}/orders/{oid}') for r in correlated),[{'id':str(r['observation_id']),'route':r['route']} for r in correlated])
 # No writes remain: show that retained history does not need the Citus coordinator.
 before=snapshot(db)
 inspect=json.loads(subprocess.check_output(['docker','inspect','coursework-citus-integrated-coordinator-1'],text=True))[0]
 check('coordinator failure target identity',inspect['Config']['Labels']['com.docker.compose.project']=='coursework-citus-integrated' and any(m.get('Name')=='coursework-citus-integrated-coordinator-data' for m in inspect['Mounts']))
 target=inspect['Id'];report['coordinator_container']=target
 try:
  subprocess.run(['docker','kill','--signal','SIGKILL',target],check=True,capture_output=True)
  time.sleep(12)
  unavailable=httpx.get('http://127.0.0.1:8080/api/health',timeout=15)
  history=httpx.get('http://127.0.0.1:8018/api/status',timeout=15)
  grafana=httpx.get('http://127.0.0.1:3008/api/health',timeout=15)
  check('independent history and Grafana remain available without Citus coordinator',unavailable.status_code==503 and history.status_code==200 and grafana.status_code==200,{'shop':unavailable.status_code,'history':history.status_code,'grafana':grafana.status_code})
  with store.connect() as c:
   retained=c.execute('SELECT count(*) AS n FROM observation.queue_requests').fetchone()['n']
  check('source outage does not erase retained queue history',retained>=details['source_receipts'],retained)
 finally:
  subprocess.run(['docker','start',target],check=True,capture_output=True)
 deadline=time.monotonic()+60
 while time.monotonic()<deadline:
  try:
   if httpx.get('http://127.0.0.1:8080/api/health',timeout=3).status_code==200:break
  except httpx.TransportError:pass
  time.sleep(1)
 after=snapshot(db);verdict=compare(before,after,[])
 check('coordinator restoration preserves exact rows and placements',verdict['success'],verdict)
 restored=json.loads(subprocess.check_output(['docker','inspect',target],text=True))[0]
 check('same coordinator container and volume restored',restored['State']['Running'] and restored['Id']==target and restored['Mounts']==inspect['Mounts'])
 time.sleep(8)
 match,details=current_history_matches();check('source projection resumes after coordinator recovery',match,details)
 report.update(success=True,finished_at=datetime.now(timezone.utc).isoformat());save()
except BaseException as exc:
 report.update(success=False,error_type=type(exc).__name__,error=str(exc),finished_at=datetime.now(timezone.utc).isoformat());save();raise
