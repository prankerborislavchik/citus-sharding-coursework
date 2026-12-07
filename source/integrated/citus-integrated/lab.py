#!/usr/bin/env python3
"""Isolated integrated lab. Init copies the existing logical dataset; never resets it."""
from __future__ import annotations
import argparse
import json
import os
import secrets
from pathlib import Path
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parent
SHOP = ROOT.parent / 'citus-shop'
sys.path.insert(0, str(SHOP))
from psycopg import sql
import psycopg
from psycopg.rows import dict_row
from shop.db import Database
from shop.migration import TABLES, DISTRIBUTED, REFERENCES, apply_template, fingerprint, serial, invariant_counts


def compose(*args):
    return subprocess.run(['docker','compose','--project-directory',str(ROOT),'-f',str(ROOT/'compose.yaml'),*args], check=True)


def connect_source(env, port):
    values = dict(line.split('=',1) for line in env.read_text().splitlines() if '=' in line and not line.startswith('#'))
    return psycopg.connect(host='127.0.0.1',port=port,dbname='citus_pilot',user='postgres',password=values['POSTGRES_PASSWORD'],row_factory=dict_row)


def initialize(source_env, source_port):
    if source_port == 61432:
        raise ValueError('Source must be distinct from isolated integration destination.')
    compose('up','-d','--wait','coordinator','worker-1','worker-2')
    db=Database()
    with db.connect(preparation=True) as dest:
        if dest.info.port != 61432:
            raise RuntimeError('Init requires isolated destination port 61432.')
        if dest.execute("SELECT 1 FROM pg_namespace WHERE nspname IN ('shop','baseline','pilot')").fetchone():
            raise RuntimeError('Integrated lab already has data. Init refuses replacement; use up/status.')
        dest.execute("SELECT citus_set_coordinator_host('coordinator',5432)")
        for host in ('worker-1','worker-2'):
            dest.execute('SELECT citus_add_node(%s,5432)',(host,))
    now=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    out=ROOT/'evidence'/('clone-'+now); out.mkdir(parents=True)
    with connect_source(source_env,source_port) as src, db.connect(preparation=True) as dest:
        src.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        before={s:fingerprint(src,s) for s in ('baseline','shop')}
        pilot={t:src.execute(sql.SQL('SELECT * FROM pilot.{} ORDER BY store_id,{}').format(sql.Identifier(t),sql.Identifier('sample_id' if t=='probe' else 'probe_name'))).fetchall() for t in ('probe','persistence_probe')}
        for schema in ('baseline','shop'):
            apply_template(dest,'schema.sql',schema)
            for table,columns in TABLES.items():
                query=sql.SQL('SELECT {} FROM {}.{}').format(sql.SQL(',').join(map(sql.Identifier,columns)),sql.Identifier(schema),sql.Identifier(table))
                with dest.cursor().copy(sql.SQL('COPY {}.{} ({}) FROM STDIN').format(sql.Identifier(schema),sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,columns)))) as cp:
                    for row in src.execute(query): cp.write_row(tuple(row[c] for c in columns))
            apply_template(dest,'foreign_keys.sql',schema)
        dest.execute('CREATE SCHEMA pilot')
        dest.execute('CREATE TABLE pilot.probe(store_id integer NOT NULL,sample_id bigint NOT NULL,amount_cents integer NOT NULL,payload text NOT NULL,PRIMARY KEY(store_id,sample_id))')
        dest.execute('CREATE TABLE pilot.persistence_probe(store_id integer NOT NULL,probe_name text NOT NULL,nonce text NOT NULL,PRIMARY KEY(store_id,probe_name))')
        for table,rows in pilot.items():
            with dest.cursor().copy(sql.SQL('COPY pilot.{} FROM STDIN').format(sql.Identifier(table))) as cp:
                for row in rows: cp.write_row(tuple(row.values()))
        dest.commit()
        dest.execute('SET LOCAL citus.enable_local_execution=off')
        dest.execute("SET LOCAL citus.multi_shard_modify_mode='sequential'")
        constraints=dest.execute("SELECT c.relname,co.conname FROM pg_constraint co JOIN pg_class c ON c.oid=co.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='shop' AND co.contype='f'").fetchall()
        for c in constraints: dest.execute(sql.SQL('ALTER TABLE shop.{} DROP CONSTRAINT {}').format(sql.Identifier(c['relname']),sql.Identifier(c['conname'])))
        for t in REFERENCES: dest.execute('SELECT create_reference_table(%s)',('shop.'+t,))
        dest.execute('SET LOCAL citus.shard_count=16')
        for t in DISTRIBUTED: dest.execute("SELECT create_distributed_table(%s,'store_id',colocate_with=>%s)",('shop.'+t,'none' if t=='stores' else 'shop.stores'))
        apply_template(dest,'foreign_keys.sql','shop')
        for t in pilot: dest.execute("SELECT create_distributed_table(%s,'store_id',colocate_with=>%s)",('pilot.'+t,'none' if t=='probe' else 'pilot.probe'))
        after={s:fingerprint(dest,s) for s in ('baseline','shop')}
        assert before==after, 'Clone differs from existing data'
        for table,rows in pilot.items():
            copied=dest.execute(sql.SQL('SELECT * FROM pilot.{} ORDER BY store_id,{}').format(sql.Identifier(table),sql.Identifier('sample_id' if table=='probe' else 'probe_name'))).fetchall()
            assert rows==copied, 'Pilot clone differs'
        checks={s:invariant_counts(dest,s) for s in ('baseline','shop')}
    report={'success':True,'source_port':source_port,'destination_port':61432,'source_read_only':True,'before':before,'after':after,'pilot_rows':{t:len(v) for t,v in pilot.items()},'invariants':checks}
    (out/'clone.json').write_text(json.dumps(report,ensure_ascii=False,indent=2,default=serial)+'\n')
    print('Existing data cloned without reset:',out)


def up():
    # Starting the app never registers a worker. A stopped/excluded worker stays stopped.
    compose('up','-d','--wait','coordinator')
    with Database().connect() as conn:
        if conn.info.port != 61432:
            raise RuntimeError('Up requires isolated destination port 61432.')
        hosts=[r['nodename'] for r in conn.execute("SELECT nodename FROM pg_dist_node WHERE groupid>0 AND isactive AND noderole='primary'")]
    if hosts: compose('up','-d','--wait',*[h for h in hosts if h in ('worker-1','worker-2','worker-3')])


def setup_secrets():
    paths=[ROOT/'.env',SHOP/'.env']
    if all(path.exists() for path in paths):
        for path in paths:
            if path.stat().st_mode & 0o077: raise RuntimeError('Existing secrets require mode 0600.')
        print('Existing private credentials preserved.');return
    if any(path.exists() for path in paths):
        raise RuntimeError('Only one credential file exists; reconcile the saved passwords explicitly.')
    secret=secrets.token_urlsafe(32)
    for path in paths:
        with os.fdopen(os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'w') as stream:
            stream.write('POSTGRES_PASSWORD='+secret+'\nPOSTGRES_PORT=61432\n')
    print('Private integration credentials created; values are not displayed.')


def main():
    p=argparse.ArgumentParser(description=__doc__); sub=p.add_subparsers(dest='command',required=True)
    init=sub.add_parser('init'); init.add_argument('--source-env',type=Path,required=True); init.add_argument('--source-port',type=int,default=56432)
    sub.add_parser('up'); sub.add_parser('status');sub.add_parser('setup')
    args=p.parse_args()
    if args.command=='setup': setup_secrets()
    elif args.command=='init': initialize(args.source_env,args.source_port)
    elif args.command=='up': up()
    else: compose('ps','--all')

if __name__=='__main__': main()
