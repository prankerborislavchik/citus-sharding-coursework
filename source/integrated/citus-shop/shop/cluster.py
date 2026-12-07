"""Durable, serialized operations for the isolated Citus laboratory."""
from __future__ import annotations
from datetime import datetime, timezone
import json
import subprocess
from uuid import uuid4
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from .db import ROOT
from .service import ShopError

LAB=ROOT.parent/'citus-integrated'
HOSTS=('worker-1','worker-2','worker-3')
ACTIONS=('start','add','rebalance','drain','remove','stop')
LOCK=44022026


def install(db):
    with db.connect(preparation=True) as conn:
        conn.execute('CREATE SCHEMA IF NOT EXISTS control')
        conn.execute('''CREATE TABLE IF NOT EXISTS control.cluster_operations(
            id uuid PRIMARY KEY,idempotency_key uuid UNIQUE NOT NULL,action text NOT NULL,node text,
            status text NOT NULL DEFAULT 'queued',stage text NOT NULL DEFAULT 'queued',job_id bigint,error text,
            created_at timestamptz NOT NULL DEFAULT clock_timestamp(),updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            events jsonb NOT NULL DEFAULT '[]',before_state jsonb,after_state jsonb,
            CHECK(status IN ('queued','running','succeeded','failed')))''')
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_cluster_operation ON control.cluster_operations((1)) WHERE status IN ('queued','running')")


def docker(*args,timeout=90):
    r=subprocess.run(['docker','compose','--project-directory',str(LAB),'-f',str(LAB/'compose.yaml'),*args],capture_output=True,text=True,timeout=timeout)
    if r.returncode: raise ShopError('container_action_failed','Docker не выполнил действие. Проверьте состояние контейнера.',503)
    return r.stdout


def containers():
    output=docker('ps','--all','--format','json',timeout=10)
    rows=json.loads(output) if output.lstrip().startswith('[') else [json.loads(x) for x in output.splitlines() if x.strip()]
    return {r['Service']:r for r in rows}


def topology(conn):
    nodes=conn.execute("SELECT nodeid,nodename AS host,isactive AS active,shouldhaveshards AS should_have_shards,groupid FROM pg_dist_node WHERE groupid>0 AND noderole='primary' ORDER BY nodename").fetchall()
    placements=conn.execute('''SELECT n.nodename AS node,s.logicalrelid::regclass::text AS table,
        CASE WHEN d.partmethod='n' THEN 'reference' ELSE 'distributed' END AS kind,count(*) AS shard_count
        FROM pg_dist_placement p JOIN pg_dist_shard s USING(shardid) JOIN pg_dist_partition d USING(logicalrelid)
        JOIN pg_dist_node n USING(groupid) WHERE n.groupid>0 AND n.noderole='primary' AND p.shardstate=1
        GROUP BY n.nodename,s.logicalrelid,d.partmethod ORDER BY n.nodename,s.logicalrelid::regclass::text''').fetchall()
    return {'nodes':nodes,'placements':placements}


def state(db):
    runtime=containers()
    with db.connect() as conn:
        data=topology(conn)
        ops=conn.execute('SELECT * FROM control.cluster_operations ORDER BY created_at DESC LIMIT 30').fetchall()
    registered={r['host']:r for r in data['nodes']}
    nodes=[]
    for host in HOSTS:
        n=registered.get(host,{})
        nodes.append({'host':host,'registered':bool(n),'active':n.get('active',False),
            'should_have_shards':n.get('should_have_shards',False),'running':runtime.get(host,{}).get('State')=='running',
            'healthy':runtime.get(host,{}).get('Health')=='healthy',
            'distributed_shards':sum(r['shard_count'] for r in data['placements'] if r['node']==host and r['kind']=='distributed'),
            'reference_shards':sum(r['shard_count'] for r in data['placements'] if r['node']==host and r['kind']=='reference')})
    return {'nodes':nodes,'placements':data['placements'],'operations':ops}


def get(db,oid):
    with db.connect() as conn: row=conn.execute('SELECT * FROM control.cluster_operations WHERE id=%s',(oid,)).fetchone()
    if not row: raise ShopError('operation_not_found','Операция не найдена.',404)
    return row


def submit(db,action,node,key):
    from .control_guard import control_lock
    with control_lock():
        # Existing intent remains readable even while a worker is down.
        with db.connect() as conn:
            old=conn.execute('SELECT * FROM control.cluster_operations WHERE idempotency_key=%s',(key,)).fetchone()
            registered={r['host'] for r in topology(conn)['nodes']}
        if not old:
            runtime=containers()
            if any(runtime.get(host,{}).get('State')!='running' for host in registered):
                raise ShopError('worker_unavailable', 'Сначала верните остановленный зарегистрированный узел в разделе обзора.',409)
        return _submit(db,action,node,key)


def _submit(db,action,node,key):
    if action not in ACTIONS or (action!='rebalance' and node not in HOSTS) or (action=='rebalance' and node is not None):
        raise ShopError('invalid_action','Выберите действие и подготовленный узел.',422)
    with db.connect() as conn:
        conn.execute('SELECT pg_advisory_xact_lock(%s)',(LOCK+1,))
        old=conn.execute('SELECT * FROM control.cluster_operations WHERE idempotency_key=%s',(key,)).fetchone()
        if old:
            if old['action']!=action or old['node']!=node: raise ShopError('idempotency_conflict','Ключ уже относится к другому действию.',409)
            return old
        if conn.execute("SELECT 1 FROM control.cluster_operations WHERE status IN ('queued','running')").fetchone():
            raise ShopError('operation_in_progress','Дождитесь завершения текущей операции.',409)
        return conn.execute('INSERT INTO control.cluster_operations(id,idempotency_key,action,node) VALUES(%s,%s,%s,%s) RETURNING *',(uuid4(),key,action,node)).fetchone()


def update(conn,op,stage,message,**fields):
    fields.update(stage=stage,updated_at=datetime.now(timezone.utc))
    events=op['events']+[{'time':fields['updated_at'].isoformat(),'message':message}]
    fields['events']=Jsonb(events)
    conn.execute(sql.SQL('UPDATE control.cluster_operations SET {} WHERE id=%s').format(
        sql.SQL(',').join(sql.SQL('{}=%s').format(sql.Identifier(k)) for k in fields)),[*fields.values(),op['id']])
    conn.commit(); op.update({**fields,'events':events})


def preflight(conn,op):
    data=topology(conn); node=next((r for r in data['nodes'] if r['host']==op['node']),None); action=op['action']
    if action=='stop' and node: raise ShopError('node_still_registered','Сначала освободите и исключите узел из Citus.',409)
    if action=='drain' and not node: raise ShopError('node_not_registered','Сначала подключите узел к Citus.',409)
    if action=='drain' and len([n for n in data['nodes'] if n['host']!=op['node'] and n['active'] and n['should_have_shards']])<2:
        raise ShopError('minimum_workers','После освобождения должны оставаться минимум два рабочих узла.',409)
    if action=='remove' and node:
        if len(data['nodes'])<=2: raise ShopError('minimum_workers','Нельзя исключить один из двух оставшихся узлов.',409)
        if any(p['node']==op['node'] and p['kind']=='distributed' and p['shard_count'] for p in data['placements']):
            raise ShopError('node_not_empty','Сначала освободите все распределённые данные, включая pilot.',409)
    if action=='add' and containers().get(op['node'],{}).get('Health')!='healthy':
        raise ShopError('node_not_running','Сначала запустите узел и дождитесь его готовности.',409)
    if action=='rebalance' and len([n for n in data['nodes'] if n['active'] and n['should_have_shards']])<2:
        raise ShopError('minimum_workers','Для балансировки нужны минимум два рабочих узла.',409)
    return data,node


def advance(conn,op):
    action,node=op['action'],op['node']
    if op['status']=='queued':
        before,_=preflight(conn,op)
        update(conn,op,'preflight','Начальное размещение сохранено; порядок действий проверен.',status='running',before_state=Jsonb(before))
    if action in ('rebalance','drain'):
        if op['job_id'] is None:
            preflight(conn,op)
            if action=='drain': conn.execute("SELECT citus_set_node_property(%s,5432,'shouldhaveshards',false)",(node,))
            job=conn.execute("SELECT citus_rebalance_start(rebalance_strategy=>'by_shard_count',drain_only=>%s,shard_transfer_mode=>'force_logical') AS id",(action=='drain',)).fetchone()['id']
            if job is None:
                after=topology(conn)
                if action=='drain' and any(p['node']==node and p['kind']=='distributed' and p['shard_count'] for p in after['placements']):
                    raise ShopError('node_not_empty','Citus не запланировал перенос оставшихся данных.',409)
                update(conn,op,'finished','Перенос не требуется; целевое размещение уже достигнуто.',status='succeeded',after_state=Jsonb(after))
                return
            update(conn,op,'moving','Запущен онлайн-перенос Citus; заказы продолжают оформляться.',job_id=job)
            return
        job=conn.execute('SELECT * FROM pg_dist_background_job WHERE job_id=%s',(op['job_id'],)).fetchone()
        if not job: raise ShopError('job_missing','Запись переноса не найдена; проверьте журнал Citus.',500)
        if job['state'] in ('scheduled','running','cancelling','failing'): return
        if job['state']!='finished': raise ShopError('rebalance_failed','Citus завершил перенос с ошибкой. Проверьте узлы и повторите действие.',409)
        if action=='drain' and any(p['node']==node and p['kind']=='distributed' and p['shard_count'] for p in topology(conn)['placements']):
            raise ShopError('node_not_empty','На узле остались распределённые данные.',409)
    elif action=='start':
        update(conn,op,'starting','Запускаем контейнер с прежним томом. Подключение к Citus выполняется отдельно.')
        docker('up','-d','--wait',node)
    elif action=='add':
        _,existing=preflight(conn,op)
        if not existing: conn.execute('SELECT citus_add_node(%s,5432)',(node,))
        else: conn.execute("SELECT citus_set_node_property(%s,5432,'shouldhaveshards',true)",(node,))
        conn.commit()
    elif action=='remove':
        _,existing=preflight(conn,op)
        if existing:
            # A logical move defers dropping its old physical shards. Removing
            # their node first leaves unresolvable cleanup records (Citus #7333)
            # and breaks a later rebalance. Complete cleanup while it is known.
            if op['stage']!='cleaning':
                update(conn,op,'cleaning','Ждём завершения очистки прежних копий шардов перед исключением узла.')
            else:
                conn.commit()
            conn.autocommit=True
            try: conn.execute('CALL citus_cleanup_orphaned_resources()')
            finally: conn.autocommit=False
            if conn.execute('SELECT 1 FROM pg_dist_cleanup WHERE node_group_id=%s LIMIT 1',(existing['groupid'],)).fetchone():
                started=op['updated_at']
                if (datetime.now(timezone.utc)-started).total_seconds()>120:
                    raise ShopError('cleanup_pending','За 120 секунд Citus не завершил очистку прежних копий. Узел сохранён в кластере; проверьте длительные запросы и повторите исключение.',409)
                return
            conn.execute('SELECT citus_remove_node(%s,5432)',(node,))
        conn.commit()
    elif action=='stop':
        preflight(conn,op); update(conn,op,'stopping','Останавливаем исключённый контейнер; его том сохраняется.')
        docker('stop',node)
    update(conn,op,'finished','Операция завершена; итоговое размещение сохранено.',status='succeeded',after_state=Jsonb(topology(conn)))


def process_once(db):
    with db.connect(preparation=True) as conn:
        if not conn.execute('SELECT pg_try_advisory_lock(%s) AS ok',(LOCK,)).fetchone()['ok']: return False
        conn.commit()
        try:
            op=conn.execute("SELECT * FROM control.cluster_operations WHERE status IN ('queued','running') ORDER BY created_at LIMIT 1").fetchone(); conn.commit()
            if not op: return False
            try: advance(conn,op)
            except ShopError as exc:
                conn.rollback(); update(conn,op,'failed',exc.message,status='failed',error=exc.message)
            except psycopg.Error as exc:
                conn.rollback()
                if isinstance(exc,(psycopg.OperationalError,psycopg.InterfaceError)): raise
                message='Citus отклонил действие ('+(exc.sqlstate or 'SQL')+'). Проверьте состояние узлов.'
                update(conn,op,'failed',message,status='failed',error=message)
            except (subprocess.TimeoutExpired,OSError):
                conn.rollback(); update(conn,op,'failed','Контейнер не ответил; проверьте состояние и повторите действие.',status='failed',error='Docker unavailable')
            return True
        finally:
            if not conn.closed:
                conn.rollback(); conn.execute('SELECT pg_advisory_unlock(%s)',(LOCK,)); conn.commit()
