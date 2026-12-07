"""Real end-to-end A4 acceptance. Run only against the isolated 59432 lab."""
from __future__ import annotations
from datetime import datetime,timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from threading import Event,Thread
import time
from uuid import uuid4
import httpx
from psycopg import sql
from shop.db import Database,ROOT
from shop.migration import TABLES,KEYS,fingerprint,invariant_counts,serial,ordinary_baseline

PORT=8040
URL=f'http://127.0.0.1:{PORT}'
DB=Database()
OUT=ROOT/'evidence'/('operations-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ'))
OUT.mkdir(parents=True)
REPORT={'checks':[],'operations':[],'requests':[]}
SERVER=None


def save(): (OUT/'verification.json').write_text(json.dumps(REPORT,ensure_ascii=False,indent=2,default=serial)+'\n')


def check(name,value,detail=None):
    REPORT['checks'].append({'name':name,'passed':bool(value),'detail':detail}); save()
    if not value: raise AssertionError(name+': '+str(detail))
    print('PASS',name,flush=True)


def start_server():
    global SERVER
    logfile=(OUT/'server.log').open('a')
    SERVER=subprocess.Popen([sys.executable,'-m','uvicorn','shop.api:app','--host','127.0.0.1','--port',str(PORT)],cwd=ROOT,stdout=logfile,stderr=subprocess.STDOUT,start_new_session=True)
    logfile.close()
    end=time.monotonic()+40
    while time.monotonic()<end:
        if SERVER.poll() is not None: raise RuntimeError('Server exited; see server.log')
        try:
            if httpx.get(URL+'/api/health',timeout=2).status_code==200: return
        except httpx.TransportError: pass
        time.sleep(.25)
    raise TimeoutError('Server did not start')


def request(method,path,body=None):
    end=time.monotonic()+60
    while True:
        try:
            response=httpx.request(method,URL+path,json=body,timeout=20)
            if response.status_code not in (502,503,504):
                response.raise_for_status(); return response.json()
            symptom='HTTP '+str(response.status_code)
        except httpx.TransportError as exc: symptom=type(exc).__name__
        REPORT.setdefault('transient_http',[]).append({'path':path,'symptom':symptom})
        if time.monotonic()>=end: raise TimeoutError('HTTP recovery timed out: '+path)
        time.sleep(.5)


def submit(action,node=None,key=None):
    return request('POST','/api/cluster/operations',{'action':action,'node':node,'idempotency_key':str(key or uuid4())})


def wait_operation(op,expected='succeeded',timeout=600):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        row=request('GET','/api/cluster/operations/'+op['id'])
        if row['status'] in ('succeeded','failed'):
            REPORT['operations'].append(row); save()
            check(action_label(row),row['status']==expected,row.get('error'))
            return row
        time.sleep(.5)
    raise TimeoutError('Operation timed out '+str(op))


def action_label(op): return op['action']+' '+str(op.get('node'))+' '+op['id'][:8]


def run_op(action,node=None,expected='succeeded'): return wait_operation(submit(action,node),expected)


def capture():
    with DB.connect(preparation=True) as conn:
        records={}
        for schema in ('baseline','shop'):
            for table,cols in TABLES.items():
                records[schema+'.'+table]=conn.execute(sql.SQL('SELECT {} FROM {}.{} ORDER BY ').format(sql.SQL(',').join(map(sql.Identifier,cols)),sql.Identifier(schema),sql.Identifier(table))+sql.SQL(KEYS[table])).fetchall()
        for table,key in [('probe','sample_id'),('persistence_probe','probe_name')]:
            records['pilot.'+table]=conn.execute(sql.SQL('SELECT * FROM pilot.{} ORDER BY store_id,{}').format(sql.Identifier(table),sql.Identifier(key))).fetchall()
        return records


def checksum(rows): return hashlib.sha256(json.dumps(rows,ensure_ascii=False,sort_keys=True,default=serial).encode()).hexdigest()


def traffic(stop,log):
    number=0
    while not stop.is_set():
        body={'idempotency_key':str(uuid4()),'customer_id':1,'items':[{'product_id':1,'quantity':1}],'expected_total':'9.99'}
        sid=1+(number%32); number+=1
        # Retries preserve exactly the same intent even across server termination.
        until=time.monotonic()+50
        while time.monotonic()<until:
            try:
                result=request('POST',f'/api/stores/{sid}/requests',body)
                log.append(result); break
            except (httpx.TransportError,httpx.HTTPStatusError,TimeoutError): time.sleep(.3)
        else: log.append({'error':'intake_unconfirmed','body':body,'store_id':sid})
        stop.wait(.3)


def observe_commits(stop,accepted):
    # A row visible to this separate session has already committed. Read the
    # actual background job state afterwards, not a timestamp set before COMMIT.
    while not stop.wait(.5):
        ids=[r['request_id'] for r in accepted if 'request_id' in r]
        if not ids: continue
        try:
            with DB.connect() as conn:
                done=conn.execute("SELECT request_id,decided_at FROM shop.request_outcomes WHERE state='completed' AND request_id=ANY(%s::uuid[]) ORDER BY decided_at DESC LIMIT 1",(ids,)).fetchone()
                jobs=conn.execute("SELECT job_id,state,started_at FROM pg_dist_background_job WHERE state='running'").fetchall() if done else []
                jobs=[job for job in jobs if job['started_at']<=done['decided_at']] if done else []
                if done and jobs:
                    REPORT['visible_commit_during_running_job']={'request_id':str(done['request_id']),'decided_at':done['decided_at'],'observed_at':datetime.now(timezone.utc).isoformat(),'jobs':jobs}
                    save(); return
        except Exception as exc:
            REPORT.setdefault('observer_retries',[]).append(type(exc).__name__)


def original_volumes():
    result={}
    for host in ('coordinator','worker-1','worker-2'):
        raw=subprocess.check_output(['docker','inspect','--format','{{json .Mounts}}',f'coursework-citus-operations-{host}-1'],text=True)
        result[host]=json.loads(raw)
    return result


def main():
    with DB.connect() as conn: assert conn.info.port==59432,'Refuse original database'
    REPORT['original_volumes_before']=original_volumes()
    before=capture(); REPORT['before']={k:{'rows':len(v),'sha256':checksum(v)} for k,v in before.items()}; save()
    start_server()
    initial=request('GET','/api/cluster')['nodes']
    check('initial_two_workers', {n['host'] for n in initial if n['registered']}=={'worker-1','worker-2'} and not initial[2]['running'])
    # Invalid order and minimum size are persisted as clear failures, no side effects.
    run_op('rebalance')  # No moves: NULL job ID must finish as a no-op.
    run_op('stop','worker-1','failed'); run_op('remove','worker-2','failed'); run_op('drain','worker-1','failed')
    key=uuid4(); op=submit('start','worker-3',key)
    check('same_intent_same_operation',submit('start','worker-3',key)['id']==op['id'])
    r=httpx.post(URL+'/api/cluster/operations',json={'action':'start','node':'worker-2','idempotency_key':str(uuid4())})
    check('concurrent_operation_refused',r.status_code==409)
    wait_operation(op); run_op('add','worker-3')
    check('three_registered',sum(n['registered'] for n in request('GET','/api/cluster')['nodes'])==3)
    stop=Event(); accepted=[]; writer=Thread(target=traffic,args=(stop,accepted),daemon=True); writer.start()
    observer=Thread(target=observe_commits,args=(stop,accepted),daemon=True); observer.start()
    try:
        op=submit('rebalance')
        end=time.monotonic()+25
        while time.monotonic()<end:
            row=request('GET','/api/cluster/operations/'+op['id'])
            if row['job_id'] is not None: break
            if row['status']=='failed': raise AssertionError(row)
            time.sleep(.2)
        check('job_persisted_before_restart',row['job_id'] is not None)
        old_job_id=row['job_id']
        oldpid=SERVER.pid; SERVER.kill(); SERVER.wait(timeout=10)
        start_server()
        check('application_actually_restarted',SERVER.pid!=oldpid)
        row=wait_operation(op)
        check('job_id_survives_restart',row['job_id']==old_job_id)
        live=request('GET','/api/cluster')
        check('third_worker_received_distributed_data',next(n for n in live['nodes'] if n['host']=='worker-3')['distributed_shards']>0)
        run_op('drain','worker-3'); run_op('drain','worker-3'); run_op('remove','worker-3'); run_op('stop','worker-3')
        live=request('GET','/api/cluster')
        check('cycle_2_3_2',sum(n['registered'] for n in live['nodes'])==2 and not live['nodes'][2]['running'])
        # Ordinary startup must not silently re-register or restart excluded nodes.
        subprocess.run([sys.executable,str(ROOT.parent/'citus-operations/lab.py'),'up'],check=True,capture_output=True,text=True)
        live=request('GET','/api/cluster')
        check('ordinary_startup_preserves_exclusion',not live['nodes'][2]['registered'] and not live['nodes'][2]['running'])
        run_op('start','worker-3'); run_op('add','worker-3'); run_op('rebalance')
        run_op('drain','worker-1'); run_op('remove','worker-1'); run_op('stop','worker-1')
        live=request('GET','/api/cluster')
        check('original_worker_can_be_removed',not live['nodes'][0]['registered'] and not live['nodes'][0]['running'])
        check('queries_after_original_worker_stop',request('GET','/api/analytics')['order_count']>=9601)
        run_op('start','worker-1'); run_op('add','worker-1')
        check('original_worker_returns_on_preserved_volume',request('GET','/api/cluster')['nodes'][0]['registered'])
        # Explicit registration does not imply rebalance. This returned node is
        # empty and can be excluded again; leave two healthy workers (2 and 3).
        run_op('remove','worker-1'); run_op('stop','worker-1')
    finally:
        stop.set(); writer.join(timeout=100); observer.join(timeout=25); REPORT['requests']=accepted; save()
    check('traffic_thread_stopped',not writer.is_alive())
    check('traffic_intakes_confirmed',bool(accepted) and not any('error' in x for x in accepted),len(accepted))
    outcomes=[]
    for receipt in accepted:
        end=time.monotonic()+150
        while time.monotonic()<end:
            row=request('GET',f"/api/stores/{receipt['store_id']}/requests/{receipt['request_id']}")
            if row['terminal']: outcomes.append(row); break
            time.sleep(.2)
        else: raise TimeoutError('Request did not reach terminal state')
    REPORT['outcomes']=outcomes
    check('orders_completed_during_transfer',any(r['status']=='completed' for r in outcomes),{s:sum(r['status']==s for r in outcomes) for s in ('completed','expired','cancelled','rejected')})
    after=capture()
    old_ids={(r['store_id'],r['order_id']) for r in before['shop.orders']}
    for table,rows in before.items():
        actual=after[table]
        if table in ('shop.orders','shop.order_items'):
            actual=[r for r in actual if (r['store_id'],r['order_id']) in old_ids]
        check('preserved '+table,actual==rows)
    with DB.connect(preparation=True) as conn:
        check('no_detached_cleanup_records',not conn.execute('SELECT 1 FROM pg_dist_cleanup d WHERE NOT EXISTS(SELECT 1 FROM pg_dist_node n WHERE n.groupid=d.node_group_id)').fetchone())
        check('foreign_key_invariants',not any(invariant_counts(conn,'shop').values()))
        check('baseline_remains_ordinary',ordinary_baseline(conn))
        check('original_demo_order_preserved',bool(conn.execute("SELECT 1 FROM shop.orders WHERE store_id=1 AND order_id='ef931510-4247-43e0-9d41-020a0ca3ac87'").fetchone()))
        new=conn.execute('SELECT * FROM shop_queue.requests ORDER BY accepted_at').fetchall()
        count=conn.execute('SELECT count(*) AS n FROM shop.orders').fetchone()['n']
        check('new_orders_exactly_accounted',count==len(before['shop.orders'])+sum(x['status']=='completed' for x in outcomes))
        for r in outcomes:
            n=conn.execute('SELECT count(*) AS n FROM shop.orders WHERE store_id=%s AND order_id=%s',(r['store_id'],r['request_id'])).fetchone()['n']
            assert n==(1 if r['status']=='completed' else 0)
        check('one_order_per_completed_receipt',True)
        REPORT['queue_rows']=len(new)
        jobs=[o['job_id'] for o in REPORT['operations'] if o['job_id'] is not None]
        windows=conn.execute('SELECT job_id,started_at,finished_at FROM pg_dist_background_job WHERE job_id=ANY(%s)',(jobs,)).fetchall()
        decisions=conn.execute("SELECT decided_at FROM shop.request_outcomes WHERE state='completed'").fetchall()
        overlap=sum(any(w['started_at']<=d['decided_at']<=w['finished_at'] for w in windows if w['started_at'] and w['finished_at']) for d in decisions)
        check('visible_commit_while_citus_job_running',bool(REPORT.get('visible_commit_during_running_job')),REPORT.get('visible_commit_during_running_job'))
        REPORT['decisions_within_job_windows']=overlap
        REPORT['job_windows']=windows
    REPORT['original_volumes_after']=original_volumes()
    check('original_volumes_preserved',REPORT['original_volumes_before']==REPORT['original_volumes_after'])
    REPORT['after']={k:{'rows':len(v),'sha256':checksum(v)} for k,v in after.items()}
    REPORT['success']=True; REPORT['server_pid']=SERVER.pid; save()
    print('EVIDENCE',OUT,flush=True)
    print('SERVER LEFT RUNNING',SERVER.pid,URL,flush=True)

if __name__=='__main__':
    try: main()
    except BaseException as exc:
        REPORT['success']=False; REPORT['failure']=type(exc).__name__+': '+str(exc); save()
        raise
