"""Reproducible PostgreSQL/Citus experiment; see README for measurement boundaries."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from typing import Any


def experiment_plan() -> dict[str, Any]:
    from experiment import schedule
    return {'orders': [9600, 96000], 'clients': [1, 8],
            'workloads': ['insert', 'recent', 'aggregate'], 'repeats': 5,
            'stores': 32, 'measured_series': 120, 'schedule': schedule()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['plan', 'up', 'prepare', 'stop', 'run', 'matrix', 'environment'])
    parser.add_argument('--backend', choices=['postgres', 'citus'], default='postgres')
    parser.add_argument('--orders', choices=[9600, 96000], type=int, default=9600)
    parser.add_argument('--output', type=Path, default=Path('results'))
    parser.add_argument('--clients', type=int, choices=[1,8], default=1)
    parser.add_argument('--workload', choices=['insert','recent','aggregate'], default='insert')
    parser.add_argument('--operations', type=int, default=512)
    parser.add_argument('--warmup', type=int, default=32)
    parser.add_argument('--repeat', type=int, default=1)
    parser.add_argument('--target-seconds', type=float, default=5.0)
    args = parser.parse_args()
    if args.command == 'plan':
        print(json.dumps(experiment_plan(), indent=2))
    else:
        from database import up, prepare, compose
        if args.command == 'up': up()
        elif args.command == 'stop': compose('stop')
        elif args.command == 'prepare': prepare(args.backend, args.orders, args.output)
        elif args.command in ['matrix','environment']:
            from experiment import matrix
            from environment import resource_snapshot
            if args.command == 'matrix': matrix(args.output,args.target_seconds)
            else: print(json.dumps(resource_snapshot(),indent=2))
        else:
            from runner import run
            result=run(args.backend,args.orders,args.clients,args.workload,args.operations,args.warmup,args.repeat,args.output)
            print(json.dumps({k:result[k] for k in ['run_id','status','elapsed_seconds','validation']},default=str))

if __name__ == '__main__': main()
