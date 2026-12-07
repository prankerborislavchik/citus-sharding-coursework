"""Continue recorded integration acceptance without resetting data or prior evidence."""
from verify_integrated import *
import verify_integrated as v
import shutil

def resume():
    previous_path=Path(sys.argv[1]).resolve()
    previous=json.loads(previous_path.read_text())
    before=json.loads(previous_path.with_name('before.json').read_text())
    REPORT.update(previous)
    REPORT.update(run=RUN,continuation_started_at=datetime.now(timezone.utc).isoformat(),prior_attempt=str(previous_path),prior_error=previous.get('error'),success=False)
    REPORT.pop('error',None);REPORT.pop('error_type',None);REPORT.pop('finished_at',None)
    (OUT/'before.json').write_text(json.dumps(before,ensure_ascii=False,default=str))
    for receipt in REPORT['receipts']:
        terminal=wait_receipt(receipt['accepted']);check('preserved intake '+receipt['id'],terminal['status']=='completed')
    topology=call('GET','/api/cluster')
    move=next(op for op in topology['operations'] if op['action']=='rebalance')
    check('prior real rebalance completed',move['status']=='succeeded');REPORT['operations'].append(move)
    root=Path(os.environ.get('CITUS_ROOT_WITNESSES',str(LAB/'evidence/root-witnesses')))
    for name in ('root-commit-window.json','root-http-commit-window.json'):
        if (root/name).exists():shutil.copy2(root/name,OUT/name)
    drain=operation('drain','worker-1')
    end=time.monotonic()+30
    while time.monotonic()<end:
        active=call('GET','/api/cluster/operations/'+drain['id'])
        if active['job_id'] is not None:break
        time.sleep(.3)
    check('real drain running before API restart',active['status']=='running' and active['job_id'] is not None,{'job_id':active['job_id'],'stage':active['stage']})
    response=CLIENT.post('/api/workers/worker-2/stop',json={},headers={'X-Coursework-Action':'worker-control'})
    check('fault refused while drain runs',response.status_code==409,response.json())
    record=json.loads((LAB/'evidence/server.json').read_text());pid=record['pid']
    cwd=subprocess.check_output(['lsof','-a','-p',str(pid),'-d','cwd','-Fn'],text=True)
    assert 'n'+str(ROOT) in cwd
    os.kill(pid,signal.SIGKILL)
    time.sleep(7)
    check('history survives shop process loss',httpx.get('http://127.0.0.1:8018/api/status',timeout=10).status_code==200)
    check('Grafana survives shop process loss',httpx.get('http://127.0.0.1:3008/api/health',timeout=10).status_code==200)
    start_server();wait_operation(drain)
    wait_operation(operation('remove','worker-1'));wait_operation(operation('stop','worker-1'))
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
    try:resume()
    except BaseException as exc:
        REPORT.update(success=False,error_type=type(exc).__name__,error=str(exc),finished_at=datetime.now(timezone.utc).isoformat());save();raise
