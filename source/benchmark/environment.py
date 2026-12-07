"""Read-only host observation; unrelated services are never controlled."""
from __future__ import annotations
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time
from typing import Any, Iterator


def is_quiet(state: dict) -> bool:
    return bool(state['docker_stats_available'] and state['load'][0] <= (os.cpu_count() or 1)*0.8
                and state['background_cpu_percent'] < 100)


def command_output(args: list[str]) -> str:
    try:
        result=subprocess.run(args,capture_output=True,text=True,timeout=30)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return 'unavailable: '+type(exc).__name__
    return result.stdout.strip() if result.returncode==0 else 'unavailable: '+result.stderr.strip()


def parse_container_stats(output: str) -> tuple[list[dict], bool]:
    if output.startswith('unavailable:'): return [],False
    try:
        containers=[json.loads(line) for line in output.splitlines() if line.strip()]
        for row in containers:
            if not isinstance(row.get('Name'),str): return [],False
            float(row['CPUPerc'].removesuffix('%'))
    except (json.JSONDecodeError,ValueError,KeyError,TypeError,AttributeError):
        return [],False
    # A successful empty Docker snapshot means zero running containers.
    return containers,True


def resource_snapshot() -> dict[str, Any]:
    stats=command_output(['docker','stats','--no-stream','--format','{{json .}}'])
    containers,available=parse_container_stats(stats)
    background=sum(float(row['CPUPerc'].removesuffix('%')) for row in containers
                   if not row['Name'].startswith('coursework-citus-benchmark-'))
    return {'utc':datetime.now(timezone.utc).isoformat(),'load':list(os.getloadavg()),'cpu_count':os.cpu_count(),
            'swap':command_output(['sysctl','vm.swapusage']),'vm_stat':command_output(['vm_stat']),
            'containers':containers,'background_cpu_percent':background,'docker_stats_available':available}


def swap_rate(first: dict, last: dict) -> float | None:
    before,after=swapped_pages(first),swapped_pages(last)
    elapsed=(datetime.fromisoformat(last['utc'])-datetime.fromisoformat(first['utc'])).total_seconds()
    if before is None or after is None or after < before or elapsed <= 0: return None
    return (after-before)/elapsed


def quiet_pair(first: dict, last: dict) -> bool:
    rate=swap_rate(first,last)
    return bool(is_quiet(first) and is_quiet(last) and rate is not None and rate <= 64)


def await_quiet(output: Path, confirmations: int=2) -> None:
    """Require quiet CPU and swap intervals before attempting any timed phase."""
    previous=resource_snapshot()
    consecutive=0
    required=confirmations
    while consecutive < required:
        state=resource_snapshot()
        quiet=quiet_pair(previous,state)
        consecutive=consecutive+1 if quiet else 0
        if not quiet: required=2
        output.mkdir(parents=True,exist_ok=True)
        rate=swap_rate(previous,state)
        with (output/'quiet-window.jsonl').open('a') as stream:
            stream.write(json.dumps({**state,'quiet':quiet,'swap_pages_per_second_since_previous':rate},ensure_ascii=False)+'\n')
        previous=state
        if consecutive < required:
            print(f"Waiting for quiet window: load={state['load'][0]:.1f}, background CPU={state['background_cpu_percent']:.0f}%, swap pages/s={rate}",flush=True)
            time.sleep(30)


def swapped_pages(state: dict) -> int | None:
    values = re.findall(r'^Swap(?:ins|outs):\s+(\d+)\.',state['vm_stat'],re.MULTILINE)
    return sum(map(int,values)) if len(values)==2 else None


@contextmanager
def observe(output: Path, controlled: bool) -> Iterator[dict]:
    if controlled: await_quiet(output,confirmations=1)
    snapshots=[resource_snapshot()]
    finished=threading.Event()
    def monitor() -> None:
        while not finished.wait(5): snapshots.append(resource_snapshot())
    thread=threading.Thread(target=monitor,daemon=True)
    thread.start()
    evidence: dict[str,Any]={}
    started=time.monotonic()
    try:
        yield evidence
    finally:
        finished.set()
        thread.join(timeout=65)
        snapshots.append(resource_snapshot())
        first,last=swapped_pages(snapshots[0]),swapped_pages(snapshots[-1])
        pages_per_second=(last-first)/max(time.monotonic()-started,0.001) if first is not None and last is not None else None
        evidence.update(resources=snapshots,swap_pages_per_second=pages_per_second,
            environment_ok=bool(not thread.is_alive() and all(is_quiet(row) for row in snapshots)
                                and pages_per_second is not None and 0 <= pages_per_second <= 64),
            controlled=controlled)
