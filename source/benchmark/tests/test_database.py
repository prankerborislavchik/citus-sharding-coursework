"""Opt-in real SQL/CLI boundary tests use isolated benchmark containers only."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]

@unittest.skipUnless(os.environ.get('BENCH_INTEGRATION') == '1', 'set BENCH_INTEGRATION=1 for isolated databases')
class DatabaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture=tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.fixture.cleanup)
        for backend in ['postgres','citus']:
            subprocess.run([sys.executable,str(ROOT/'bench.py'),'prepare','--backend',backend,'--orders','9600','--output',cls.fixture.name],check=True,capture_output=True,text=True)

    def test_failed_second_line_rolls_back_whole_order_and_guard_refuses_bad_identity(self):
        sys.path.insert(0,str(ROOT))
        from dataclasses import replace
        import psycopg
        from database import connect, guard
        from runner import inputs, execute_order, reset
        for backend in ['postgres','citus']:
            with connect(backend) as conn:
                guard(conn,backend)
                item=replace(inputs(conn,1,'rollback-proof')[0],quantities=(1,0))
                with self.assertRaises(psycopg.errors.CheckViolation): execute_order(conn,item)
                self.assertEqual(conn.execute('SELECT count(*) AS n FROM shop.orders WHERE order_id=%s',(item.order_id,)).fetchone()['n'],0)
                self.assertEqual(conn.execute('SELECT count(*) AS n FROM shop.order_items WHERE order_id=%s',(item.order_id,)).fetchone()['n'],0)
                count=conn.execute('SELECT count(*) AS n FROM shop.orders').fetchone()['n']
                with conn.transaction(force_rollback=True):
                    conn.execute("UPDATE benchmark_control.identity SET identity='wrong'")
                    with self.assertRaisesRegex(RuntimeError,'identity mismatch'): reset(conn,backend,9600)
                    self.assertEqual(conn.execute('SELECT count(*) AS n FROM shop.orders').fetchone()['n'],count)

    def test_read_responses_and_warmed_sessions_are_preserved(self):
        for backend,workload in [('postgres','recent'),('citus','aggregate')]:
            with tempfile.TemporaryDirectory() as output:
                result=subprocess.run([sys.executable,str(ROOT/'bench.py'),'run','--backend',backend,'--orders','9600','--clients','8','--workload',workload,'--operations','8','--warmup','8','--output',output],capture_output=True,text=True)
                self.assertEqual(result.returncode,0,result.stderr)
                run_id=f'{backend}-9600-8-{workload}-r1'
                measured=json.loads((Path(output)/'runs'/f'{run_id}.json').read_text())
                warmed=json.loads((Path(output)/'warmups'/f'{run_id}.json').read_text())
                self.assertTrue(measured['validation']['read_responses_equal'])
                self.assertEqual(measured['validation']['final_orders'],9600)
                self.assertEqual(measured['connection_backend_pids'],warmed['connection_backend_pids'])
                self.assertEqual(len(set(measured['connection_backend_pids'])),8)

    def test_same_seed_and_results_on_two_backends(self):
        proofs = []
        with tempfile.TemporaryDirectory() as output:
            for backend in ['postgres', 'citus']:
                result = subprocess.run([sys.executable, str(ROOT/'bench.py'), 'prepare', '--backend', backend, '--orders', '9600', '--output', output], capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                proof = json.loads((Path(output)/f'prepare-{backend}-9600.json').read_text())
                self.assertTrue(proof['validation']['ok'])
                self.assertEqual(proof['fingerprint']['tables']['orders']['rows'], 9600)
                proofs.append(proof)
        self.assertEqual(proofs[0]['fingerprint'], proofs[1]['fingerprint'])
        self.assertEqual(proofs[0]['query_results'], proofs[1]['query_results'])
        self.assertFalse(proofs[0]['settings']['citus_installed'])
        self.assertTrue(proofs[1]['settings']['citus_installed'])

    def test_insert_series_commits_every_attempt_once_and_exports_raw_samples(self):
        import csv
        with tempfile.TemporaryDirectory() as output:
            result = subprocess.run([sys.executable, str(ROOT/'bench.py'), 'run', '--backend', 'citus', '--orders', '9600', '--clients', '8', '--workload', 'insert', '--operations', '16', '--warmup', '8', '--repeat', '1', '--output', output], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            proofs = list((Path(output)/'runs').glob('*.json'))
            self.assertEqual(len(proofs), 1)
            proof = json.loads(proofs[0].read_text())
            self.assertTrue(proof['validation']['ok'])
            self.assertEqual(proof['validation']['final_orders'], 9624)
            self.assertEqual(proof['validation']['final_items'], 19248)
            with (proofs[0].parent/proof['samples_file']).open() as stream:
                samples = list(csv.DictReader(stream))
            self.assertEqual(len(samples), 16)
            self.assertEqual({row['status'] for row in samples}, {'ok'})
            self.assertEqual(len({row['order_id'] for row in samples}), 16)
            self.assertEqual({int(row['client_id']) for row in samples}, set(range(8)))

if __name__ == '__main__': unittest.main()
