"""Independent checks of process-client measurements; no SQL or process execution."""
from __future__ import annotations
import math
from typing import Any

PROTOCOL = "spawn-per-client/v1"


def number(value: Any, label: str, *, positive: bool = False) -> float:
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0 or (positive and value == 0):
        raise ValueError("generator evidence: invalid " + label)
    return float(value)


def equal(actual: Any, expected: float, label: str) -> None:
    if not math.isclose(number(actual,label),expected,rel_tol=1e-8,abs_tol=1e-8):
        raise ValueError("generator evidence: inconsistent " + label)


def phase(record: dict, clients: int, *, measured: bool) -> list[tuple[int,int,int]]:
    if record.get("generator_protocol") != PROTOCOL:
        raise ValueError("generator evidence: protocol differs")
    start=number(record.get("started_perf"),"started_perf")
    elapsed=number(record.get("elapsed_seconds"),"elapsed_seconds",positive=True)
    rows=record.get("client_cpu_metrics")
    if not isinstance(rows,list) or len(rows)!=clients:
        raise ValueError("generator evidence: missing client metrics")
    identities=[]
    ratios=[]
    finishes=[]
    cpu=[]
    for client,row in enumerate(rows):
        if not isinstance(row,dict) or type(row.get("client_id")) is not int or row["client_id"]!=client:
            raise ValueError("generator evidence: client order differs")
        if any(type(row.get(key)) is not int or row[key]<=0 for key in ("pid","backend_pid")):
            raise ValueError("generator evidence: invalid process/session identity")
        local_start=number(row.get("started_perf"),"client start")
        finish=number(row.get("finished_perf"),"client finish")
        duration=number(row.get("elapsed_seconds"),"client elapsed",positive=True)
        if local_start < start-1e-8 or finish<=local_start:
            raise ValueError("generator evidence: client clock outside phase")
        equal(duration,finish-local_start,"client elapsed")
        seconds=number(row.get("cpu_seconds"),"client CPU")
        equal(row.get("cpu_ratio"),seconds/duration,"client CPU ratio")
        cpu.append(seconds);ratios.append(seconds/duration);finishes.append(finish)
        identities.append((client,row["pid"],row["backend_pid"]))
    if len({r[1] for r in identities})!=clients or len({r[2] for r in identities})!=clients:
        raise ValueError("generator evidence: clients share a process/session")
    if record.get("connection_backend_pids") != [r[2] for r in identities]:
        raise ValueError("generator evidence: backend PID list differs")
    equal(elapsed,max(finishes)-start,"global elapsed")
    equal(record.get("client_cpu_seconds"),sum(cpu),"summed CPU")
    maximum=max(ratios)
    equal(record.get("generator_cpu_ratio"),maximum,"maximum client ratio")
    parent=number(record.get("parent_cpu_seconds"),"parent CPU")/elapsed
    equal(record.get("parent_cpu_ratio"),parent,"parent CPU ratio")
    parent_ok=parent<.8
    okay=maximum<.8 and parent_ok
    if record.get("parent_cpu_ok") is not parent_ok or record.get("generator_cpu_ok") is not okay:
        raise ValueError("generator evidence: CPU acceptance flags differ from counters")
    if measured and not okay:
        raise ValueError("generator evidence: insufficient generator headroom")
    return identities


def validate_generator_pair(metadata: dict, warmup: dict, expected_protocol: str | None) -> None:
    if expected_protocol is None and not metadata.get("generator_protocol") and not warmup.get("generator_protocol"):
        return  # Historical thread-based files are kept under their original protocol.
    if expected_protocol != PROTOCOL:
        raise ValueError("generator evidence: configuration protocol missing or unknown")
    clients=metadata.get("clients")
    if type(clients) is not int or clients not in (1,8):
        raise ValueError("generator evidence: invalid client count")
    measured_ids=phase(metadata,clients,measured=True)
    warm_ids=phase(warmup,clients,measured=False)
    if measured_ids != warm_ids:
        raise ValueError("generator evidence: warm/measured processes or SQL sessions changed")
    warm_end=warmup["started_perf"]+warmup["elapsed_seconds"]
    if metadata["started_perf"] < warm_end:
        raise ValueError("generator evidence: measured phase overlaps warmup")
