"""Ordered experiment and resource evidence. Never controls unrelated containers."""
from __future__ import annotations
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
from typing import Any

from database import ROOT, SHOP, activate, prepare, compose, write_json
from runner import run
from environment import await_quiet, command_output


def schedule() -> list[dict[str, Any]]:
    jobs=[]
    for orders in [9600,96000]:
        for clients in [1,8]:
            for workload in ['insert','recent','aggregate']:
                for repeat in range(1,6):
                    backends=['postgres','citus'] if repeat % 2 else ['citus','postgres']
                    for backend in backends:
                        jobs.append(dict(backend=backend,orders=orders,clients=clients,workload=workload,repeat=repeat))
    return jobs


def config_evidence() -> dict[str,Any]:
    result: dict[str,Any]={'generator_protocol':'spawn-per-client/v1','host':command_output(['sysctl','-n','hw.model','hw.memsize','hw.ncpu']),
            'docker':command_output(['docker','info','--format','{{json .}}']),
            'source_files':{}}
    # Docker info has no registry passwords. Restrict persisted fields nevertheless.
    try:
        info=json.loads(result['docker'])
        result['docker']={key:info.get(key) for key in ['ServerVersion','NCPU','MemTotal','Architecture','OperatingSystem','Driver']}
    except json.JSONDecodeError: result['docker']='unavailable'
    for file in [ROOT/'compose.yaml',ROOT/'bench.py',ROOT/'database.py',ROOT/'runner.py',ROOT/'process_clients.py',ROOT/'experiment.py',ROOT/'environment.py',ROOT/'requirements.lock.txt',ROOT/'sql/placements.sql',ROOT/'sql/worker-settings.sql',SHOP/'shop/migration.py',SHOP/'sql/schema.sql',SHOP/'sql/foreign_keys.sql',SHOP/'data/catalog.json']:
        result['source_files'][str(file.relative_to(ROOT.parent))]=hashlib.sha256(file.read_bytes()).hexdigest()
    ids=compose('ps','--all','-q').split()
    if ids:
        inspected=json.loads(command_output(['docker','inspect',*ids]))
        result['containers']=[{'name':r['Name'],'image':r['Image'],'cpus':r['HostConfig']['NanoCpus']/1e9,
            'memory_bytes':r['HostConfig']['Memory'],'shm_bytes':r['HostConfig']['ShmSize'],
            'mounts':[{'type':m['Type'],'name':m.get('Name'),'destination':m['Destination']} for m in r['Mounts']]} for r in inspected]
    return result


def verify_preparations(proofs: list[dict]) -> None:
    # JSON normalization handles Decimal/UUID/timestamp values returned by drivers.
    fields=['fingerprint','query_results','catalog_sha256']
    for field in fields:
        a=json.dumps(proofs[0][field],sort_keys=True,default=str)
        b=json.dumps(proofs[1][field],sort_keys=True,default=str)
        if a != b: raise RuntimeError('Backend preparation differs: '+field)
    if proofs[0]['settings']['server_version'] != proofs[1]['settings']['server_version']:
        raise RuntimeError('Different PostgreSQL versions')


def matrix(output: Path, target_seconds: float=5.0) -> None:
    if not math.isfinite(target_seconds) or target_seconds <= 0:
        raise ValueError('Target duration must be positive and finite')
    if output.exists(): raise RuntimeError('Use a fresh output directory; never overwrite measurement evidence')
    output.mkdir(parents=True)
    configuration=config_evidence()
    write_json(output/'configuration.json',configuration)
    configuration_id=hashlib.sha256(json.dumps(configuration,sort_keys=True,separators=(',', ':'),ensure_ascii=False).encode('utf-8')).hexdigest()
    write_json(output/'schedule.json',schedule())
    calibration: dict[str,Any]={}
    await_quiet(output)
    for orders in [9600,96000]:
        print(f'Preparing scale {orders}',flush=True)
        proofs=[]
        for backend in ['postgres','citus']:
            activate(backend)
            proofs.append(prepare(backend,orders,output/'preparation'))
        verify_preparations(proofs)
        await_quiet(output)
        for workload in ['insert','recent','aggregate']:
            elapsed=[]
            for backend in ['postgres','citus']:
                activate(backend)
                await_quiet(output, confirmations=1)
                probe=run(backend,orders,1,workload,64,32,1,output/'calibration',controlled=True)
                elapsed.append(probe['elapsed_seconds'])
            # Same total operation count for both systems and both client counts.
            # Keep growth bounded and disclose if the count cap limits duration.
            cap=8192 if workload!='aggregate' else 1024
            count=min(cap,max(64,math.ceil(target_seconds/min(elapsed)*64/32)*32))
            calibration[f'{orders}/{workload}']={'operations':count,'probe_operations':64,'probe_seconds':elapsed,
                'target_seconds_faster_single_client':target_seconds,'cap':cap,'warmup_operations':32}
            write_json(output/'calibration.json',calibration)
            print(f'Calibrated {orders}/{workload}: {count} operations',flush=True)
        for job in [j for j in schedule() if j['orders']==orders]:
            activate(job['backend'])
            await_quiet(output, confirmations=1)
            key=f"{orders}/{job['workload']}"
            result=run(**job,operations=calibration[key]['operations'],warmup_count=32,output=output,controlled=True)
            result['configuration_id']=configuration_id
            write_json(output/'runs'/f"{result['run_id']}.json",result)
            print(f"{result['run_id']}: {result['elapsed_seconds']:.2f}s, validated",flush=True)
    write_json(output/'complete.json',{'complete':True,'series':120,'finished_utc':datetime.now(timezone.utc).isoformat()})
