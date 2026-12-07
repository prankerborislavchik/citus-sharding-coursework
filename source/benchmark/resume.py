#!/usr/bin/env python3
"""Continue the first incomplete slot, retaining every attempt and fixed calibration."""
from __future__ import annotations
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shlex
import subprocess
from typing import Iterator

from database import activate, prepare, write_json
from environment import await_quiet
from experiment import config_evidence, verify_preparations
from runner import run
from resume_evidence import (POLICY, accepted_paths, calibration_value, classify,
    configuration_id, digest, files_for, read, safe_path, steps)


def utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def save(output: Path, manifest: dict) -> None:
    target = output/'resume-manifest.json'
    temp = target.with_suffix('.tmp')
    write_json(temp, manifest)
    temp.replace(target)


@contextmanager
def exclusive(output: Path) -> Iterator[None]:
    with (output/'.resume.lock').open('a+') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('Another continuation owns this experiment') from exc
        # The original CLI predates the lock; refuse any live matrix process.
        listing = subprocess.check_output(['ps', '-axo', 'pid=,command='], text=True)
        for line in listing.splitlines():
            fields = line.strip().split(None, 1)
            if len(fields)!=2 or int(fields[0])==os.getpid():
                continue
            try:
                argv = shlex.split(fields[1])
            except ValueError:
                continue
            if argv and Path(argv[0]).name.lower().startswith('python'):
                if any(Path(a).name=='bench.py' for a in argv) and 'matrix' in argv:
                    raise ValueError('Original matrix is still running; do not start a second writer')
        lock.seek(0); lock.truncate(); lock.write(str(os.getpid())); lock.flush()
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def current_sources_match(output: Path) -> None:
    def normalized(config: dict) -> dict:
        value=json.loads(json.dumps(config))
        for row in value.get('containers', []):
            row['mounts']=sorted(row['mounts'],key=lambda m:m['destination'])
        value['containers']=sorted(value.get('containers', []),key=lambda r:r['name'])
        return value
    if normalized(config_evidence()) != normalized(read(output/'configuration.json')):
        raise ValueError('Source files, host, image or container configuration changed')


def make_record(output: Path, step: dict, path: Path, number: int, operations: int) -> dict:
    output, path = output.resolve(), path.resolve()
    state, reason = classify(output, path, step['job'], operations)
    return {**step, 'attempt':number, 'path':str(path.relative_to(output)),
        'state':state, 'reason':reason, 'files':files_for(output,path)}


def import_existing(output: Path) -> dict:
    if (output/'complete.json').exists():
        raise ValueError('Experiment is already complete')
    calibration = read(output/'calibration.json') if (output/'calibration.json').exists() else {}
    manifest: dict = {'version':1, 'policy':POLICY, 'created_utc':utc(),
        'configuration_id':configuration_id(output),
        'fixed_files':{name:digest(output/name) for name in ('configuration.json','schedule.json')},
        'calibration':calibration, 'attempts':[], 'executions':[]}
    # Import only the existing sequential prefix; no silent selection or file moves.
    gap = False
    for step in steps(output):
        parent = output/'calibration' if step['kind']=='calibration' else output
        path = parent/'runs'/(step['slot']+'.json')
        if not path.exists():
            gap = True
            continue
        if gap:
            raise ValueError('Existing attempts are not a sequential prefix')
        operations = 64 if step['kind']=='calibration' else calibration[f"{step['job']['orders']}/{step['job']['workload']}"]['operations']
        record = make_record(output,step,path,1,operations)
        manifest['attempts'].append(record)
        if record['state']!='accepted':
            gap = True
    for path in (output/'preparation').glob('*'):
        if path.is_file():
            manifest['fixed_files'][str(path.relative_to(output))]=digest(path)
    save(output,manifest)
    accepted_paths(output,require_complete=False)
    return manifest


def reconcile(output: Path, manifest: dict) -> None:
    if not manifest['attempts'] or manifest['attempts'][-1]['state']!='started':
        return
    record=manifest['attempts'][-1]
    path=safe_path(output,record['path'])
    operations = 64 if record['kind']=='calibration' else manifest['calibration'][f"{record['job']['orders']}/{record['job']['workload']}"]['operations']
    # Only a fully saved runner result can be reconciled. A partial phase is a
    # hard stop for diagnosis, never an invented environmental rejection.
    state,_=classify(output,path,record['job'],operations)
    if state=='accepted' and record['kind']=='measured':
        meta=read(path)
        if meta.get('configuration_id') not in (None,manifest['configuration_id']):
            raise ValueError('Interrupted result has a different configuration')
        if meta.get('configuration_id') is None:
            meta['configuration_id']=manifest['configuration_id'];write_json(path,meta)
    completed=make_record(output,{k:record[k] for k in ('kind','slot','job')},path,record['attempt'],operations)
    completed['intent_utc']=record['intent_utc']
    completed['recorded_utc']=utc()
    manifest['attempts'][-1]=completed
    save(output,manifest)


def ensure_prepared(output: Path, manifest: dict, orders: int) -> None:
    proofs=[]
    for backend in ('postgres','citus'):
        target=output/'preparation'/f'prepare-{backend}-{orders}.json'
        if not target.exists():
            activate(backend)
            prepare(backend,orders,output/'preparation')
        proofs.append(read(target))
    verify_preparations(proofs)
    for path in (output/'preparation').glob('*'):
        if path.is_file():
            relative=str(path.relative_to(output));actual=digest(path)
            if relative in manifest['fixed_files'] and manifest['fixed_files'][relative]!=actual:
                raise ValueError('Preparation changed')
            manifest['fixed_files'][relative]=actual
    save(output,manifest)


def finish_calibrations(output: Path, manifest: dict) -> None:
    probes={r['slot']:read(safe_path(output,r['path'])) for r in manifest['attempts']
        if r['kind']=='calibration' and r['state']=='accepted'}
    changed=False
    for orders in (9600,96000):
        for workload in ('insert','recent','aggregate'):
            pair=[probes.get(f'{backend}-{orders}-1-{workload}-r1') for backend in ('postgres','citus')]
            a,b=pair
            if a is None or b is None:
                continue
            value=calibration_value(a,b,workload)
            key=f'{orders}/{workload}'
            if key in manifest['calibration'] and manifest['calibration'][key]!=value:
                raise ValueError('Existing calibration cannot be changed')
            if key not in manifest['calibration']:
                manifest['calibration'][key]=value;changed=True
                print(f"Calibrated {key}: {value['operations']} operations",flush=True)
    if changed:
        # Save the ledger first; a crash between these writes is reconciled only
        # when the existing calibration is a strict, identical subset.
        save(output,manifest)
        write_json(output/'calibration.json',manifest['calibration'])


def continue_matrix(output: Path, max_environment_retries: int=10) -> None:
    output=output.resolve()
    with exclusive(output):
        current_sources_match(output)
        manifest=read(output/'resume-manifest.json') if (output/'resume-manifest.json').exists() else import_existing(output)
        # Reconcile the single atomic-checkpoint gap without overwriting values.
        on_disk=read(output/'calibration.json') if (output/'calibration.json').exists() else {}
        if on_disk!=manifest['calibration']:
            if any(manifest['calibration'].get(k)!=v for k,v in on_disk.items()):
                raise ValueError('Calibration file differs from ledger')
            write_json(output/'calibration.json',manifest['calibration'])
        reconcile(output,manifest)
        accepted_paths(output,require_complete=False)
        if manifest.get('completion'):
            accepted_paths(output,require_complete=True)
            print('Already complete; no attempts or completion record changed',flush=True)
            return
        manifest['executions'].append({'utc':utc(),'pid':os.getpid(),'policy':POLICY,
            'source_sha256':{name:digest(Path(__file__).parent/name) for name in ('resume.py','resume_evidence.py','generator_evidence.py')},
            'max_environment_retries_per_slot':max_environment_retries})
        save(output,manifest)
        plan=steps(output)
        cursor=sum(r['state']=='accepted' for r in manifest['attempts'])
        prepared=set()
        while cursor < len(plan):
            step=plan[cursor];job=step['job'];orders=job['orders']
            if orders not in prepared:
                ensure_prepared(output,manifest,orders);prepared.add(orders)
            finish_calibrations(output,manifest)
            previous=[r for r in manifest['attempts'] if r['kind']==step['kind'] and r['slot']==step['slot']]
            rejected=sum(r['state']=='rejected_environment' for r in previous)
            if rejected>=max_environment_retries:
                raise ValueError('Environmental retry limit reached; retain evidence and diagnose host')
            operations=64 if step['kind']=='calibration' else manifest['calibration'][f"{orders}/{job['workload']}"]['operations']
            number=len(previous)+1
            destination=output/'attempts'/step['kind']/step['slot']/f'{number:04d}'
            if destination.exists():
                raise ValueError('Attempt directory already exists; refusing overwrite')
            activate(job['backend'])
            await_quiet(output,confirmations=1)
            destination.mkdir(parents=True)
            path=destination/'runs'/(step['slot']+'.json')
            record={**step,'attempt':number,'path':str(path.relative_to(output)),
                    'state':'started','intent_utc':utc()}
            manifest['attempts'].append(record);save(output,manifest)
            try:
                result=run(**job,operations=operations,warmup_count=32,output=destination,controlled=True)
                if step['kind']=='measured':
                    result['configuration_id']=manifest['configuration_id'];write_json(path,result)
            except Exception:
                # Classification below permits only the specific, fully saved
                # environmental rejection. All other failures remain hard stops.
                if not path.exists():
                    raise
            reconcile(output,manifest)
            last=manifest['attempts'][-1]
            if last['state']=='accepted':
                cursor+=1
                count=sum(r['kind']=='measured' and r['state']=='accepted' for r in manifest['attempts'])
                print(f"Accepted {step['kind']} {step['slot']} attempt {number}; measured {count}/120",flush=True)
            else:
                print(f"Rejected environment {step['kind']} {step['slot']} attempt {number}; retained",flush=True)
        finish_calibrations(output,manifest)
        manifest['completion']={'complete':True,'series':120,'finished_utc':utc(),
            'continuation_policy':POLICY,'rejected_attempts':sum(r['state']=='rejected_environment' for r in manifest['attempts'])}
        save(output,manifest)
        write_json(output/'complete.json',manifest['completion'])
        accepted_paths(output,require_complete=True)
        print('Complete: 120 accepted measured series; all rejected attempts retained',flush=True)


def main() -> None:
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output',type=Path)
    parser.add_argument('--verify-only',action='store_true')
    args=parser.parse_args()
    if args.verify_only:
        accepted,rejected=accepted_paths(args.output,require_complete=False)
        print(json.dumps({'accepted_measured':len(accepted),'rejected_attempts':len(rejected)}))
    else:
        continue_matrix(args.output)

if __name__=='__main__':
    main()
