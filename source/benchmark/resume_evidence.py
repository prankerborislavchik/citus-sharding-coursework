"""Immutable attempt ledger for controlled continuation; no database operations."""
from __future__ import annotations
import csv
import hashlib
import json
import math
from pathlib import Path
from typing import Any

POLICY = 'first-valid-environment-only/v1'
ENV_FAILURE = 'RuntimeError: Background load or swap disturbed measurement; raw evidence retained'


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path: Path) -> dict:
    value = json.loads(path.read_text())
    if not isinstance(value, dict):
        raise ValueError(f'{path}: expected object')
    return value


def safe_path(output: Path, name: str) -> Path:
    if not isinstance(name, str) or Path(name).is_absolute() or '..' in Path(name).parts:
        raise ValueError('Invalid evidence path')
    path = (output / name).resolve()
    if not path.is_relative_to(output.resolve()):
        raise ValueError('Evidence path escapes experiment')
    return path


def configuration_id(output: Path) -> str:
    return hashlib.sha256(json.dumps(read(output/'configuration.json'), sort_keys=True,
        separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()


def steps(output: Path) -> list[dict]:
    from experiment import schedule
    jobs = json.loads((output/'schedule.json').read_text())
    if jobs != schedule():
        raise ValueError('Schedule differs from the agreed 120-series protocol')
    result = []
    for orders in (9600, 96000):
        for workload in ('insert', 'recent', 'aggregate'):
            for backend in ('postgres', 'citus'):
                job = dict(backend=backend, orders=orders, clients=1, workload=workload, repeat=1)
                result.append(dict(kind='calibration', slot=run_id(job), job=job))
        result.extend(dict(kind='measured', slot=run_id(j), job=j) for j in jobs if j['orders']==orders)
    return result


def run_id(job: dict) -> str:
    return '{backend}-{orders}-{clients}-{workload}-r{repeat}'.format(**job)


def files_for(output: Path, metadata: Path) -> dict[str, str]:
    output, metadata = output.resolve(), metadata.resolve()
    meta = read(metadata)
    if meta.get('samples_file') != metadata.stem+'.csv':
        raise ValueError('Unexpected samples filename')
    files = [metadata, metadata.with_suffix('.csv'), metadata.parent.parent/'warmups'/metadata.name]
    return {str(p.relative_to(output)): digest(p) for p in files}


def check_samples(rows: list[dict], job: dict, count: int, phase: str) -> None:
    if len(rows) != count:
        raise ValueError('Incomplete sample sequence')
    sequences = []
    for row in rows:
        if None in row:
            raise ValueError('Malformed CSV row')
        try:
            seq, client, latency = int(row['sequence']), int(row['client_id']), float(row['latency_ms'])
        except (TypeError, ValueError, KeyError) as exc:
            raise ValueError('Malformed sample') from exc
        if (row.get('run_id') != run_id(job) or row.get('phase') != phase or
            row.get('status') != 'ok' or row.get('error') or
            not 0 <= client < job['clients'] or not math.isfinite(latency) or latency < 0):
            raise ValueError('Failed or inconsistent sample')
        sequences.append(seq)
    if sorted(sequences) != list(range(count)):
        raise ValueError('Duplicate/missing sample sequence')


def classify(output: Path, path: Path, job: dict, operations: int) -> tuple[str, str]:
    meta = read(path)
    if any(meta.get(k) != v for k, v in job.items()) or meta.get('run_id') != run_id(job):
        raise ValueError('Attempt scenario differs from schedule')
    if (meta.get('phase') != 'measured' or meta.get('operations') != operations or
        meta.get('warmup_operations') != 32 or meta.get('controlled') is not True):
        raise ValueError('Attempt protocol differs')
    elapsed = meta.get('elapsed_seconds', 0)
    ratio = meta.get('generator_cpu_ratio', float('inf'))
    if (not isinstance(elapsed, (int, float)) or not math.isfinite(elapsed) or elapsed <= 0 or
        not isinstance(ratio, (int, float)) or not math.isfinite(ratio) or ratio >= .8 or ratio < 0 or
        meta.get('generator_cpu_ok') is not True):
        raise ValueError('Missing result or generator limitation; diagnose before continuation')
    if meta.get('samples_file') != path.stem+'.csv':
        raise ValueError('Unexpected samples filename')
    with path.with_suffix('.csv').open(newline='') as stream:
        check_samples(list(csv.DictReader(stream)), job, operations, 'measured')
    warm = read(path.parent.parent/'warmups'/path.name)
    from generator_evidence import validate_generator_pair
    validate_generator_pair(meta, warm, read(output/'configuration.json').get('generator_protocol'))
    check_samples(warm.get('samples', []), job, 32, 'warmup')
    validation = meta.get('validation', {})
    if any(validation.get(k) is not True for k in (
        'original_fingerprint_equal', 'committed_orders_equal', 'read_responses_equal')):
        raise ValueError('Data/read correctness is unproven')
    invariants = validation.get('invariants', {})
    if (set(invariants) != {'orders_without_customer', 'items_without_order', 'items_without_product', 'empty_orders'}
        or any(type(v) is not int or v != 0 for v in invariants.values())):
        raise ValueError('Data invariants are unproven')
    final_orders = job['orders'] + (operations+32 if job['workload']=='insert' else 0)
    if validation.get('final_orders') != final_orders or validation.get('final_items') != final_orders*2:
        raise ValueError('Final row counts differ')
    observations = meta.get('resources', [])
    if len(observations) < 2 or any(r.get('docker_stats_available') is not True for r in observations):
        raise ValueError('Incomplete environment observations')
    swap = meta.get('swap_pages_per_second')
    if not isinstance(swap, (int, float)) or not math.isfinite(swap) or swap < 0:
        raise ValueError('Missing swap observation')
    try:
        exceeded = swap > 64 or any(r['load'][0] > r['cpu_count']*.8 or r['background_cpu_percent'] >= 100 for r in observations)
    except (KeyError, TypeError, IndexError) as exc:
        raise ValueError('Malformed environment evidence') from exc
    if meta.get('status') == 'complete' and validation.get('ok') is True and meta.get('environment_ok') is True and not exceeded and 'failure' not in meta:
        return 'accepted', 'first admissible attempt; no performance-based selection'
    if (meta.get('status') == 'failed' and meta.get('failure') == ENV_FAILURE and
        validation.get('ok') is False and meta.get('environment_ok') is False and exceeded):
        return 'rejected_environment', 'observed swap/load/background CPU exceeded unchanged thresholds'
    raise ValueError('Attempt failure is not eligible for automatic environment retry')


def calibration_value(postgres: dict, citus: dict, workload: str) -> dict:
    elapsed = [postgres['elapsed_seconds'], citus['elapsed_seconds']]
    cap = 1024 if workload=='aggregate' else 8192
    count = min(cap, max(64, math.ceil(5/min(elapsed)*64/32)*32))
    return dict(operations=count, probe_operations=64, probe_seconds=elapsed,
        target_seconds_faster_single_client=5.0, cap=cap, warmup_operations=32)


def accepted_paths(output: Path, require_complete: bool=True) -> tuple[list[Path], list[dict]]:
    output = output.resolve()
    manifest = read(output/'resume-manifest.json')
    if manifest.get('version') != 1 or manifest.get('policy') != POLICY:
        raise ValueError('Unknown continuation policy')
    if manifest.get('configuration_id') != configuration_id(output):
        raise ValueError('Configuration changed')
    fixed = manifest.get('fixed_files', {})
    if not {'configuration.json', 'schedule.json'}.issubset(fixed):
        raise ValueError('Missing frozen configuration/schedule')
    for name, expected in fixed.items():
        if digest(safe_path(output, name)) != expected:
            raise ValueError('Frozen evidence changed: '+name)
    plan = steps(output)
    cursor = 0
    numbers: dict[tuple[str,str], int] = {}
    accepted, rejected, probes = [], [], {}
    registered = set()
    calibration = read(output/'calibration.json') if (output/'calibration.json').exists() else {}
    if calibration != manifest.get('calibration', {}):
        raise ValueError('Calibration changed outside the continuation ledger')
    for record in manifest.get('attempts', []):
        if cursor >= len(plan):
            raise ValueError('Attempt after complete schedule')
        step = plan[cursor]
        if record.get('kind') != step['kind'] or record.get('slot') != step['slot'] or record.get('job') != step['job']:
            raise ValueError('Attempt is out of schedule order')
        key = (step['kind'], step['slot'])
        numbers[key] = numbers.get(key, 0)+1
        if record.get('attempt') != numbers[key]:
            raise ValueError('Missing/duplicate attempt number')
        path = safe_path(output, record['path'])
        if record['path'] in registered:
            raise ValueError('Duplicate attempt path')
        registered.add(record['path'])
        operations = 64 if step['kind']=='calibration' else calibration.get(f"{step['job']['orders']}/{step['job']['workload']}",{}).get('operations')
        if not isinstance(operations, int) or operations <= 0:
            raise ValueError('Missing calibration before measured attempt')
        if record.get('state') == 'started':
            raise ValueError('Interrupted attempt needs reconciliation before verification')
        actual_files = files_for(output, path)
        if actual_files != record.get('files'):
            raise ValueError('Attempt evidence changed')
        state, _ = classify(output, path, step['job'], operations)
        if record.get('state') != state:
            raise ValueError('Attempt state disagrees with evidence')
        if state == 'accepted':
            if step['kind']=='measured':
                if read(path).get('configuration_id') != manifest['configuration_id']:
                    raise ValueError('Measured configuration identity differs')
                accepted.append(path)
            else:
                probes[step['slot']] = read(path)
            cursor += 1
        else:
            rejected.append(record)
    disk = {str(p.relative_to(output)) for p in (output/'runs').glob('*.json')}
    disk |= {str(p.relative_to(output)) for p in (output/'calibration'/'runs').glob('*.json')}
    disk |= {str(p.relative_to(output)) for p in (output/'attempts').glob('**/runs/*.json')}
    if disk != registered:
        raise ValueError('Unregistered or missing attempt files')
    for key, value in calibration.items():
        orders, workload = key.split('/')
        pair = [probes.get(f'{backend}-{orders}-1-{workload}-r1') for backend in ('postgres','citus')]
        a,b=pair
        if a is None or b is None or value != calibration_value(a,b,workload):
            raise ValueError('Calibration is not based on the first accepted probes')
    if require_complete:
        if cursor != len(plan) or len(accepted)!=120 or len(calibration)!=6:
            raise ValueError('Incomplete continuation matrix')
        if read(output/'complete.json') != manifest.get('completion'):
            raise ValueError('Completion evidence differs')
        expected_preps = {f'preparation/prepare-{backend}-{orders}.json' for orders in (9600,96000) for backend in ('postgres','citus')}
        if not expected_preps.issubset(fixed):
            raise ValueError('Missing frozen preparations')
    return accepted, rejected
