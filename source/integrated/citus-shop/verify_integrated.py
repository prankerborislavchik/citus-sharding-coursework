"""Small live acceptance of the isolated integration lab; never seeds or resets data."""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from threading import Lock
from uuid import uuid4
import httpx
from psycopg.conninfo import make_conninfo
from shop.db import Database, ROOT
from shop.failure_verification import snapshot, compare
from shop import cluster, order_queue

LAB=ROOT.parent/'citus-integrated'
OBS=ROOT.parent/'citus-observability'
URL='http://127.0.0.1:8080'
RUN='integrated-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
OUT=LAB/'evidence'/RUN
OUT.mkdir(parents=True,exist_ok=False)
DB=Database()
REPORT={'run':RUN,'started_at':datetime.now(timezone.utc).isoformat(),'checks':[],'receipts':[],'operations':[],'orders':[],'probes':[]}
SERVER=None
SAVE_LOCK=Lock()
CLIENT=httpx.Client(base_url=URL,timeout=45,trust_env=False,headers={'X-Observation-Run':RUN})

def save():
    with SAVE_LOCK:
        temporary=OUT/'report.tmp'
        temporary.write_text(json.dumps(REPORT,ensure_ascii=False,indent=2,default=str)+'\n')
        temporary.replace(OUT/'report.json')
def check(name,value,detail=None):
    REPORT['checks'].append({'name':name,'passed':bool(value),'detail':detail});save()
    print(('PASS ' if value else 'FAIL ')+name,flush=True)
    if not value: raise AssertionError(name)
def call(method,path,body=None,*,expected=200):
    deadline=time.monotonic()+50
    while True:
        try:
            response=CLIENT.request(method,path,json=body)
        except httpx.TransportError as exc:
            if method!='GET' or time.monotonic()>=deadline:raise
            REPORT.setdefault('transient_reads',[]).append({'path':path,'error':type(exc).__name__,'at':datetime.now(timezone.utc).isoformat()});save();time.sleep(.5);continue
        REPORT.setdefault('http_correlations',[]).append({'id':response.headers.get('x-observation-id'),'method':method,'path':path,'status':response.status_code})
        if response.status_code==expected:return response.json()
        if method=='GET' and response.status_code in (502,503,504) and time.monotonic()<deadline:
            REPORT.setdefault('transient_reads',[]).append({'path':path,'status':response.status_code,'at':datetime.now(timezone.utc).isoformat()});save();time.sleep(.5);continue
        raise RuntimeError(f'{method} {path}: HTTP {response.status_code} {response.text[:300]}')
def start_server():
    global SERVER
    env={**os.environ,'CITUS_OBSERVATION_LOG':str(OBS/'state/requests.jsonl')}
    with (OUT/'shop.log').open('a') as log:
        SERVER=subprocess.Popen([sys.executable,'-m','uvicorn','shop.api:app','--host','127.0.0.1','--port','8080'],cwd=ROOT,env=env,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
    (LAB/'evidence/server.json').write_text(json.dumps({'pid':SERVER.pid,'cwd':str(ROOT),'port':8080,'log':str(OUT/'shop.log')}))
    end=time.monotonic()+40
    while time.monotonic()<end:
        if SERVER.poll() is not None: raise RuntimeError('Own shop exited; inspect log')
        try:
            if CLIENT.get('/api/health',timeout=2).status_code==200:return
        except httpx.TransportError:pass
        time.sleep(.3)
    raise TimeoutError('Own shop startup')
def operation(action,node=None):
    body={'action':action,'node':node,'idempotency_key':str(uuid4())}
    result=call('POST','/api/cluster/operations',body,expected=202)
    repeated=call('POST','/api/cluster/operations',body,expected=202)
    check('operation idempotency '+action,result['id']==repeated['id'])
    return result
def wait_operation(op):
    end=time.monotonic()+300
    while time.monotonic()<end:
        row=call('GET','/api/cluster/operations/'+op['id'])
        if row['status'] in ('succeeded','failed'):
            REPORT['operations'].append(row);check('operation '+row['action']+' '+str(row['node']),row['status']=='succeeded',row.get('error'));return row
        time.sleep(.5)
    raise TimeoutError('Operation '+op['id'])
def accept(sid):
    customer=call('GET',f'/api/stores/{sid}/customers')['customers'][0]['customer_id']
    item=call('GET',f'/api/stores/{sid}/products?limit=1')['products'][0]
    body={'idempotency_key':str(uuid4()),'customer_id':customer,'items':[{'product_id':item['product_id'],'quantity':1}],'expected_total':item['price']}
    intent={'store_id':sid,'body':body,'attempts':[]}
    REPORT.setdefault('intake_attempts',[]).append(intent);save()
    deadline=time.monotonic()+90
    while True:
        try:
            response=CLIENT.post(f'/api/stores/{sid}/requests',json=body)
            intent['attempts'].append({'at':datetime.now(timezone.utc).isoformat(),'status':response.status_code,'observation_id':response.headers.get('x-observation-id')});save()
            if response.status_code==202:receipt=response.json();break
            if response.status_code<500:raise RuntimeError('Intake rejected '+response.text[:200])
        except httpx.TransportError as exc:
            intent['attempts'].append({'at':datetime.now(timezone.utc).isoformat(),'error':type(exc).__name__});save()
        if time.monotonic()>=deadline:raise TimeoutError('Intake outcome unknown; original body retained')
        time.sleep(.5)
    REPORT['receipts'].append({'store_id':sid,'id':receipt['request_id'],'body':body,'accepted':receipt})
    return receipt

def wait_receipt(receipt,timeout=160):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        result=call('GET',f"/api/stores/{receipt['store_id']}/requests/{receipt['request_id']}")
        if result['terminal']:
            if result['order_id'] and not any(o['order_id']==result['order_id'] for o in REPORT['orders']):
                REPORT['orders'].append(call('GET',f"/api/stores/{receipt['store_id']}/orders/{result['order_id']}"))
            save();return result
        time.sleep(.4)
    raise TimeoutError('Receipt '+receipt['request_id'])
def worker(action,node):
    response=CLIENT.post(f'/api/workers/{node}/{action}',json={},headers={'X-Coursework-Action':'worker-control'})
    response.raise_for_status();result=response.json();REPORT.setdefault('worker_controls',[]).append(result);save();return result

def source_database():
    path=Path(os.environ['CITUS_SOURCE_ENV'])
    values=dict(l.split('=',1) for l in path.read_text().splitlines() if '=' in l and not l.startswith('#'))
    return Database(make_conninfo(host='127.0.0.1',port=56432,dbname='citus_pilot',user='postgres',password=values['POSTGRES_PASSWORD'],connect_timeout=3))

def main():
    source_database()  # Validate the explicitly chosen read-only source before any live step.
    with DB.connect() as conn:check('isolated port',conn.info.port==61432)
    cluster.install(DB);order_queue.install(DB)
    before=snapshot(DB);(OUT/'before.json').write_text(json.dumps(before,ensure_ascii=False,default=str))
    start_server()
    check('coordinator health contract',call('GET','/api/health')=={'status':'ok','scope':'coordinator'})
    first=accept(1);done=wait_receipt(first);check('queue completes normal order',done['status']=='completed')
    repeated=call('POST','/api/stores/1/requests',REPORT['receipts'][0]['body'],expected=202)
    check('receipt replay preserves one order',repeated['request_id']==first['request_id'])
    changed={**REPORT['receipts'][0]['body'],'expected_total':'9999.00'}
    error=call('POST','/api/stores/1/requests',changed,expected=409)
    check('different intent cannot reuse key',error['error']['code']=='idempotency_conflict')
    wait_operation(operation('start','worker-3'));wait_operation(operation('add','worker-3'))
    move=operation('rebalance')
    with ThreadPoolExecutor(max_workers=3) as pool:traffic=list(pool.map(accept,[1,2,3,4,5,6]))
    guard=CLIENT.post('/api/workers/worker-1/stop',json={},headers={'X-Coursework-Action':'worker-control'})
    check('fault refused during topology job',guard.status_code==409,guard.json())
    row=call('GET','/api/cluster/operations/'+move['id'])
    check('real move started before API restart',row['status']=='running' and row['job_id'] is not None,{'stage':row['stage'],'job':row['job_id']})
    assert SERVER is not None
    SERVER.kill();SERVER.wait(timeout=10)
    time.sleep(7)
    check('history survives shop process loss',httpx.get('http://127.0.0.1:8018/api/status',timeout=5).status_code==200)
    check('Grafana survives shop process loss',httpx.get('http://127.0.0.1:3008/api/health',timeout=5).status_code==200)
    start_server();wait_operation(move)
    for receipt in traffic:check('move traffic '+receipt['request_id'],wait_receipt(receipt)['status']=='completed')
    wait_operation(operation('drain','worker-1'));wait_operation(operation('remove','worker-1'));wait_operation(operation('stop','worker-1'))
    topology=call('GET','/api/cluster');REPORT['topology_after_move']=topology
    check('two surviving workers after original node removal',{n['host'] for n in topology['nodes'] if n['registered']}=={'worker-2','worker-3'})
    fault_before=snapshot(DB);(OUT/'fault-before.json').write_text(json.dumps(fault_before,ensure_ascii=False,default=str))
    affected=next(s['store_id'] for s in fault_before['stores'] if s['placements'][0]['worker']=='worker-2')
    healthy=next(s['store_id'] for s in fault_before['stores'] if s['placements'][0]['worker']=='worker-3')
    REPORT['fault_stores']={'affected':affected,'healthy':healthy}
    fault_orders_start=len(REPORT['orders'])
    # A small concurrent intake leaves real receipts behind the one queue processor.
    with ThreadPoolExecutor(max_workers=6) as pool:waiting=list(pool.map(accept,[affected]*6))
    try:
        stopped=worker('stop','worker-2')
        pending=[r for r in call('GET',f'/api/stores/{affected}/requests')['requests'] if r['request_id'] in {x['request_id'] for x in waiting} and not r['terminal']]
        check('accepted receipt remains unresolved during real worker fault',len(pending)>=2,len(pending))
        def probe(path):
            start=datetime.now(timezone.utc).isoformat();t=time.monotonic();response=CLIENT.get(path)
            result={'path':path,'status':response.status_code,'started_at':start,'duration_seconds':time.monotonic()-t};REPORT['probes'].append(result);return result
        paths=['/api/health',f'/api/stores/{affected}/products',f'/api/stores/{healthy}/products','/api/analytics']
        with ThreadPoolExecutor(max_workers=4) as pool:results=list(pool.map(probe,paths))
        check('partial outage boundaries',[r['status'] for r in results]==[200,503,200,503],results)
        blocked=CLIENT.post('/api/cluster/operations',json={'action':'rebalance','node':None,'idempotency_key':str(uuid4())})
        check('new topology job refused during worker fault',blocked.status_code==409)
        cancel=call('POST',f"/api/stores/{affected}/requests/{pending[0]['request_id']}/cancel",{},expected=202)
        check('unavailable outcome never claims cancellation',not cancel['terminal'] and cancel['cancel_requested'],cancel['status'])
        start=time.monotonic();healthy_receipt=accept(healthy);healthy_result=wait_receipt(healthy_receipt,timeout=90)
        check('healthy queue completes while other worker is stopped',healthy_result['status']=='completed',{'seconds':time.monotonic()-start})
        REPORT['held_cancel_request']=pending[0]['request_id']
        expiry=max(datetime.fromisoformat(r['expires_at']).timestamp() for r in waiting)+2
        while time.time()<expiry:time.sleep(min(2,expiry-time.time()))
        history=httpx.get('http://127.0.0.1:8018/api/status',timeout=5)
        check('independent history available throughout worker outage',history.status_code==200)
    finally:
        worker('start','worker-2')
    end=time.monotonic()+40
    while time.monotonic()<end:
        state=call('GET','/api/workers');restored=next(w for w in state['workers'] if w['service']=='worker-2')
        if restored['sql_ready']:break
        time.sleep(.5)
    check('same worker container restored SQL',restored['sql_ready'] and restored['container_id']==stopped['container_id'])
    for receipt in waiting:
        result=wait_receipt(receipt);REPORT.setdefault('fault_receipts',[]).append(result)
    check('requested cancellation is terminal and creates no order',next(r for r in REPORT['fault_receipts'] if r['request_id']==REPORT['held_cancel_request'])['status']=='cancelled')
    check('at least one deadline expires without late order',any(r['status']=='expired' and not r['order_id'] for r in REPORT['fault_receipts']))
    for cycle in range(3):
        check('recovery cycle '+str(cycle+1),all(CLIENT.get(path).status_code==200 for path in paths));time.sleep(.5)
    after=snapshot(DB);(OUT/'after.json').write_text(json.dumps(after,ensure_ascii=False,default=str))
    # Placement transition is intentional and checked above; compare all values/invariants independently.
    data_verdict=compare(before,{**after,'placements':before['placements']},REPORT['orders'])
    check('all original rows and exact new orders preserved',data_verdict['success'],data_verdict)
    outage_verdict=compare(fault_before,after,REPORT['orders'][fault_orders_start:])
    check('outage preserves topology and exact rows',outage_verdict['success'],outage_verdict)
    with DB.connect() as conn:
        mismatch=conn.execute('''SELECT count(*) AS n FROM shop_queue.requests r LEFT JOIN shop.request_outcomes o USING(store_id,request_id) WHERE r.status IN ('completed','cancelled','expired','rejected') AND (o.state IS DISTINCT FROM r.status OR o.order_id IS DISTINCT FROM r.order_id)''').fetchone()['n']
    check('local receipts agree with colocated final fences',mismatch==0,mismatch)
    source_after=snapshot(source_database());(OUT/'source-after.json').write_text(json.dumps(source_after,ensure_ascii=False,default=str))
    source_before=json.loads((LAB/'evidence/source-before.json').read_text())
    source_verdict=compare(source_before,source_after,[]);check('original A3 source unchanged',source_verdict['success'],source_verdict)
    REPORT['finished_at']=datetime.now(timezone.utc).isoformat();REPORT['success']=True;save()
    print('RESULT '+str(OUT),flush=True)

if __name__=='__main__':
    try:main()
    except BaseException as exc:
        REPORT.update(success=False,error_type=type(exc).__name__,error=str(exc),finished_at=datetime.now(timezone.utc).isoformat());save();raise
