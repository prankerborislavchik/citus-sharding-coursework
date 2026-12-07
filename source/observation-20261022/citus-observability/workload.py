#!/usr/bin/env python3
"""Small real HTTP acceptance workload. Creates real orders; no performance claims."""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from uuid import uuid4
import httpx


def main() -> None:
    parser = argparse.ArgumentParser(description='Контрольная HTTP-нагрузка с исходными ID наблюдений (создаёт заказы)')
    parser.add_argument('--url', default='http://127.0.0.1:8005')
    parser.add_argument('--cycles', type=int, default=8)
    parser.add_argument('--pause', type=float, default=0.5)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.cycles <= 100 or not 0 <= args.pause <= 60:
        parser.error('cycles: 1–100; pause: 0–60 s')
    run_id = 'check-' + uuid4().hex
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as output, httpx.Client(base_url=args.url, timeout=15, trust_env=False, headers={'X-Observation-Run':run_id}) as client:
        def request(method: str, path: str, body=None):
            started = datetime.now(timezone.utc).isoformat()
            clock = time.perf_counter()
            response = client.request(method, path, json=body)
            record = {'run_id': run_id, 'method': method, 'path': path, 'started_at': started,
                      'finished_at': datetime.now(timezone.utc).isoformat(), 'client_duration_ms': (time.perf_counter()-clock)*1000,
                      'status': response.status_code, 'observation_id': response.headers.get('X-Observation-ID')}
            output.write(json.dumps(record)+'\n'); output.flush()
            return response
        stores = request('GET', '/api/stores'); stores.raise_for_status()
        sid = stores.json()['stores'][0]['store_id']
        customers = request('GET', f'/api/stores/{sid}/customers'); customers.raise_for_status()
        products = request('GET', f'/api/stores/{sid}/products'); products.raise_for_status()
        body = {'customer_id': customers.json()['customers'][0]['customer_id'], 'items':[{'product_id':products.json()['products'][0]['product_id'],'quantity':1}]}
        for _ in range(args.cycles):
            for method, path, payload in [('GET',f'/api/stores/{sid}/products',None),('GET','/api/analytics',None),('POST',f'/api/stores/{sid}/orders',body),('GET',f'/api/stores/{sid}/orders',None),('POST',f'/api/stores/{sid}/orders',{'customer_id':body['customer_id'],'items':[]})]:
                request(method,path,payload)
                time.sleep(args.pause)
    print(json.dumps({'run_id':run_id,'requests':3+args.cycles*5,'control_log':str(args.output)}, ensure_ascii=False))


if __name__ == '__main__':
    main()
