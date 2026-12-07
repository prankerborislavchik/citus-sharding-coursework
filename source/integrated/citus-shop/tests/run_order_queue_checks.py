"""Run queue tests on port 59432 and save a machine-readable real-DB report."""
from datetime import datetime, timezone
import hashlib
import io
import json
import unittest

from psycopg import sql

from shop.db import ROOT
from shop.migration import fingerprint
from tests.test_order_queue import isolated_database, QueueIntegrationTests


def baseline(db):
    with db.connect() as conn:
        result={name:fingerprint(conn,name) for name in ('baseline','shop')}
        pilot={}
        tables=conn.execute("SELECT tablename FROM pg_tables WHERE schemaname='pilot' ORDER BY tablename").fetchall()
        for table in tables:
            query=sql.SQL('SELECT to_jsonb(t) AS row FROM pilot.{} t ORDER BY to_jsonb(t)::text').format(sql.Identifier(table['tablename']))
            rows=[row['row'] for row in conn.execute(query)]
            pilot[table['tablename']]={'rows':len(rows),'sha256':hashlib.sha256(json.dumps(rows,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()}
        result['pilot']=pilot
        return result


class Result(unittest.TextTestResult):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.passed=[]

    def addSuccess(self,test):
        super().addSuccess(test)
        self.passed.append(test.id())


def main():
    db=isolated_database()
    before=baseline(db)
    stream=io.StringIO()
    runner=unittest.TextTestRunner(stream=stream,verbosity=2,resultclass=Result)
    result=runner.run(unittest.defaultTestLoader.loadTestsFromTestCase(QueueIntegrationTests))
    after=baseline(db)
    with db.connect() as conn:
        versions=conn.execute("SELECT current_setting('server_version') AS postgres,citus_version() AS citus").fetchone()
        remaining=conn.execute('SELECT count(*) AS n FROM shop_queue.requests').fetchone()['n']
        outcomes=conn.execute('SELECT count(*) AS n FROM shop.request_outcomes').fetchone()['n']
    report={'checked_at':datetime.now(timezone.utc).isoformat(),'target':'localhost:59432 isolated A4 clone',
            'versions':versions,'tests_run':result.testsRun,'passed':result.passed,
            'failures':[(test.id(),message) for test,message in result.failures],
            'errors':[(test.id(),message) for test,message in result.errors],
            'success':result.wasSuccessful() and before==after,'original_data_unchanged':before==after,
            'before':before,'after':after,'queue_rows_remaining':remaining,'outcome_rows_remaining':outcomes,
            'fault_injection':'Real SQL transactions and commits; Python raises after real COMMIT to model a lost acknowledgement. Concurrent guard insertions and row locks run against actual Citus shards.',
            'log':stream.getvalue()}
    directory=ROOT/'evidence'/'order-queue-integration'
    directory.mkdir(parents=True,exist_ok=True)
    path=directory/'checks.json'
    path.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(stream.getvalue())
    print('Evidence: '+str(path))
    print('Original baseline/shop/pilot preserved: '+str(before==after))
    raise SystemExit(0 if report['success'] else 1)


if __name__=='__main__':
    main()
